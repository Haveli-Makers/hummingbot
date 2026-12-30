"""
Account monitoring: one exchange account's balances, orders, fills and market data, written to InfluxDB 3 for the
dashboard's Account Monitoring page, which reads them back through the api-server's /metrics endpoints.

It runs inside a bot that never trades (scripts/account_monitor.py) and holds the account's API keys, so it sees the
account whatever acts on it: other bots on the same account, or people. Every account row carries an `account` tag
(a name from the script's config) and an `exchange` tag.

How it reads the account:
- From the account's private stream, when the connector passes it on (add_account_stream_listener; CoinDCX and
  WazirX do): every order, trade and balance message is written as it arrives. Where the connector's trade history is
  complete (get_account_fills: WazirX), a trade message instead has REST read at once, which writes the fill with what
  the stream leaves out (WazirX's TDS). REST is read in full at the start, after the stream reconnects (messages sent
  while it was down are lost) and every REST check interval (default 60 s).
- Otherwise from REST alone, every update interval (default 5 s); order changes are found by comparing reads.

What it needs from the connector: _update_balances() (raising when the read fails), get_open_orders() (every open
order of the account, whoever placed it), and the account's trade history: get_account_fills(since_ms) when the
connector has it (every fill since then, complete, in the words below: WazirX), otherwise get_all_account_trades()
read a page at a time (CoinDCX).

Tables:
    account_balance   per asset: total and available, on every balance message, and for every asset at each REST
                      read (which also keeps charts continuous). An asset that drops to zero gets one zero row.
    account_order     a row each time an order of a monitored pair is seen to change: first seen, filled in part,
                      price changed, closed. Fields order_id, client_order_id, status, price, amount, filled,
                      avg_price, created_ms and source (stream, rest or refresh); tagged pair and side. A closed
                      order's status is the exchange's (filled, cancelled, ...), or "closed" when a REST read no longer
                      lists it. An order still open after OPEN_ORDER_REFRESH_S gets a refresh row, so that a short
                      window always finds every open order.
    account_fill      each trade, at the trade's own time: order_id, price, amount, quote_amount and fee, and where
                      the exchange gives them fee_asset, and tds and tds_asset (the tax WazirX withholds on sells);
                      tagged pair, side and trade_id. Writing a trade again overwrites it: nothing is counted twice.
    account_update    one row per REST read: which reads worked (balances_ok, orders_ok, fills_ok), counts, errors,
                      the mode (stream or rest), and the stream messages and reconnects since the previous read.
    market            per pair, when its order book changes, and every MARKET_HEARTBEAT_S while it doesn't: best bid
                      and ask, mid, spread %, quote depth within 1% of mid, and book_age_s (seconds since the book last
                      changed), tagged source=account_monitor.
"""
import asyncio
import logging
import time
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.remote_iface.influxdb import number, to_line

logger = logging.getLogger(__name__)

TRADE_PAGES_PER_UPDATE = 10
TIME_KEYS = ("timestamp", "time", "created_at")  # a trade's time, in epoch ms or s, by exchange
FEE_ASSET_KEYS = ("fee_asset", "feeCurrency", "fee_ccy", "commissionAsset")  # the asset of a trade's fee, by exchange
# get_account_fills is asked for this much before the newest fill written: the pairs are read one after another, so a
# fill can land in a second that another pair's newer fill already moved the cursor past.
FILL_OVERLAP_MS = 60_000
OPEN_STATUSES = {"init", "open", "partially_filled", "untriggered"}
CLOSED_STATUS = "closed"  # a REST read no longer lists the order, and no stream message said how it ended
OPEN_ORDER_REFRESH_S = 30 * 60
# A REST read can be older than a stream message: an order closed on the stream this recently isn't reopened by it.
CLOSED_MEMORY_S = 5 * 60
MARKET_HEARTBEAT_S = 10.0
REMEMBERED = 20_000  # order sides, closed orders and written trades kept in memory
STREAM_ERRORS_LOGGED = 5


def as_float(value: Any) -> Optional[float]:
    """A finite float from a number or a numeric string, or None."""
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            return None
    return number(value)


def rounded(value: Optional[float]) -> Optional[float]:
    """Rounded to 12 decimals, so that the same amount from the stream and from REST compares equal."""
    return None if value is None else round(value, 12)


def first(raw: Dict[str, Any], *keys: str) -> Any:
    """The first of `keys` that `raw` has a value for: exchanges name the same fields differently."""
    for key in keys:
        if raw.get(key) not in (None, ""):
            return raw[key]
    return None


def epoch_ms(value: Any) -> Optional[float]:
    """Epoch milliseconds from milliseconds, seconds (below 1e11), numeric text or ISO text; None if unreadable."""
    number_value = as_float(value)
    if number_value is not None:
        return number_value if number_value > 1e11 else number_value * 1000
    if isinstance(value, str):
        try:
            moment = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        return (moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)).timestamp() * 1000
    return None


class Remembered(OrderedDict):
    """A dict that keeps only its REMEMBERED newest entries."""

    def put(self, key: Any, value: Any):
        self[key] = value
        self.move_to_end(key)
        while len(self) > REMEMBERED:
            self.popitem(last=False)


class AccountMonitor:
    """Reads one account through a connector and writes what it finds to an InfluxDBWriter. Never raises."""

    def __init__(self, connector: Any, account: str, writer: Any, trading_pairs: List[str],
                 fills_lookback_s: float = 24 * 3600, trades_page_size: int = 100):
        self._connector = connector
        self._writer = writer
        self._pairs = list(trading_pairs)
        self._tags = {"account": account, "exchange": connector.name}
        self._page_size = trades_page_size
        self._fills_since_ms = int((time.time() - fills_lookback_s) * 1000)
        self._fills_at_since: Set[str] = set()  # trade ids at exactly _fills_since_ms, already read from REST
        self._assets: Set[str] = set()
        self._orders: Dict[str, Dict[str, Any]] = {}  # open orders of the monitored pairs, by exchange order id
        self._closed = Remembered()  # order id -> when it closed
        self._sides = Remembered()  # order id -> BUY or SELL: stream trades don't say
        self._written_trades = Remembered()  # trade ids written already
        self._books: Dict[str, Tuple[Any, float, Optional[float]]] = {}  # pair -> (signature, changed at, written at)
        self._warned: Set[str] = set()
        self._last_ns = 0
        self._queue: Optional[asyncio.Queue] = None
        self._stream_task: Optional[asyncio.Task] = None
        self._stream_errors = 0
        self.uses_stream = False
        self.update_due = False  # the stream reconnected: read the account over REST now
        self.stream_messages = 0  # since the last REST read
        self.stream_gaps = 0
        self.last_update: Dict[str, Any] = {}

    # ------------------------------------------------------------------------------------------- stream

    def start(self) -> bool:
        """Listens to the account's private stream if the connector passes it on. Returns whether it does."""
        listen = getattr(self._connector, "add_account_stream_listener", None)
        if listen is None or self.uses_stream:
            return self.uses_stream
        self._queue = asyncio.Queue()
        listen(self._on_stream_message)
        self._stream_task = safe_ensure_future(self._process_stream())
        self.uses_stream = True
        return True

    def stop(self):
        if not self.uses_stream:
            return
        remove = getattr(self._connector, "remove_account_stream_listener", None)
        if remove is not None:
            remove(self._on_stream_message)
        if self._stream_task is not None:
            self._stream_task.cancel()
        self.uses_stream = False

    def _on_stream_message(self, kind: str, message: Dict[str, Any]):
        """Called by the connector for each message. Only queued, so that the connector's stream never waits."""
        self._queue.put_nowait((kind, message, time.time()))

    async def _process_stream(self):
        while True:
            kind, message, received = await self._queue.get()
            try:
                await self.handle_stream_message(kind, message, received)
            except asyncio.CancelledError:
                raise
            except Exception:
                self._stream_errors += 1
                if self._stream_errors <= STREAM_ERRORS_LOGGED:
                    logger.exception(f"Account monitoring: could not handle a {kind} message from the stream: "
                                     f"{message}")

    async def handle_stream_message(self, kind: str, message: Dict[str, Any], received: Optional[float] = None):
        """One message of the account stream: "order", "trade", "balance", or "reconnected" after a gap."""
        received = time.time() if received is None else received
        if kind == "reconnected":
            self.stream_gaps += 1
            self.update_due = True
            return
        self.stream_messages += 1
        if kind == "order":
            await self._on_order_message(message, received)
        elif kind == "trade":
            await self._on_trade_message(message)
        elif kind == "balance":
            self._on_balance_message(message)

    async def _on_order_message(self, message: Dict[str, Any], received: float):
        base, quote = first(message, "target_currency_short_name"), first(message, "base_currency_short_name")
        pair = f"{base}-{quote}".upper() if base and quote else await self._trading_pair(
            first(message, "market", "symbol"))
        if pair not in self._pairs:
            return
        amount = as_float(first(message, "total_quantity", "quantity", "amount"))
        remaining = as_float(first(message, "remaining_quantity"))
        if amount is not None and remaining is not None:
            filled = max(amount - remaining - (as_float(first(message, "cancelled_quantity")) or 0.0), 0.0)
        else:
            filled = as_float(first(message, "filled", "executed_amount"))
        order_id = str(first(message, "id", "order_id") or "")
        status = str(first(message, "status") or "").lower()
        created_ms = int(epoch_ms(first(message, "created_at")) or 0)
        if (not created_ms and status in OPEN_STATUSES and not filled
                and order_id not in self._orders and order_id not in self._closed):
            # The first message of an open, unfilled order the monitor didn't know: it was just placed, so its update
            # time is its creation time. (WazirX's order messages don't say when the order was created.)
            created_ms = int(epoch_ms(first(message, "updated_at")) or 0)
        self._observe_order({
            "order_id": order_id,
            "client_order_id": str(first(message, "client_order_id") or ""),
            "pair": pair,
            "side": str(first(message, "side") or "").upper(),
            "status": status,
            "price": rounded(as_float(first(message, "price_per_unit", "price"))),
            "amount": rounded(amount),
            "filled": rounded(filled),
            "avg_price": rounded(as_float(first(message, "avg_price"))),
            "created_ms": created_ms,
        }, "stream", received)

    async def _on_trade_message(self, message: Dict[str, Any]):
        if getattr(self._connector, "get_account_fills", None) is not None:
            # The connector's trade history is complete and has what the stream leaves out (WazirX's TDS): the REST
            # read due now writes this fill. Writing it from here too would count it twice if the stream's trade ids
            # weren't the history's.
            self.update_due = True
            return
        trade_id, order_id = first(message, "t", "id", "trade_id"), first(message, "o", "order_id")
        side = self._sides.get(str(order_id)) if order_id is not None else None
        fee = as_float(first(message, "f", "fee_amount", "fee"))
        price, amount = as_float(first(message, "p", "price")), as_float(first(message, "q", "quantity"))
        at_ms = epoch_ms(first(message, "T", "timestamp"))
        if None in (trade_id, side, fee, price, amount, at_ms):
            return  # the next REST read writes it, with its side and fee
        if str(trade_id) in self._written_trades:
            return
        pair = await self._trading_pair(first(message, "s", "symbol", "market"))
        self._write_fill_row(str(trade_id), pair, side, str(order_id), price, amount, fee, at_ms)

    def _on_balance_message(self, message: Dict[str, Any]):
        asset = first(message, "currency_short_name", "currency", "asset")
        available = as_float(first(message, "balance", "available"))
        if not asset or available is None:
            return
        total = available + (as_float(first(message, "locked_balance", "locked")) or 0.0)
        self._write_balance(str(asset), total, available)
        if total or available:
            self._assets.add(str(asset))
        else:
            self._assets.discard(str(asset))

    # ------------------------------------------------------------------------------------------ REST

    async def update(self) -> Dict[str, Any]:
        """Reads balances, open orders and new fills over REST, and writes them with one account_update row."""
        self.update_due = False
        errors: List[str] = []
        balances_ok, assets = await self._write_balances(errors)
        orders_ok, open_orders = await self._reconcile_orders(errors)
        fills_ok, new_fills = await self._write_fills(errors)
        result = {"balances_ok": balances_ok, "orders_ok": orders_ok, "fills_ok": fills_ok, "assets": assets,
                  "open_orders": open_orders, "new_fills": new_fills, "error": "; ".join(errors),
                  "mode": "stream" if self.uses_stream else "rest", "stream_messages": self.stream_messages,
                  "stream_gaps": self.stream_gaps}
        self.stream_messages = self.stream_gaps = 0
        self._writer.add(to_line("account_update", self._tags, result, self._next_ns()))
        self.last_update = {**result, "time": time.time()}
        return result

    async def _write_balances(self, errors: List[str]) -> Tuple[bool, Optional[int]]:
        try:
            # Fresh from the exchange: with its user stream up, the connector refreshes only every minute or two.
            await self._connector._update_balances()
        except Exception as e:
            errors.append(f"balances: {e}")
            return False, None
        totals = self._connector.get_all_balances()
        available = self._connector.available_balances
        held = {asset for asset, total in totals.items() if number(total) or number(available.get(asset))}
        for asset in sorted(held | self._assets):
            gone = asset not in held
            self._write_balance(asset, 0.0 if gone else number(totals.get(asset)) or 0.0,
                                0.0 if gone else number(available.get(asset)) or 0.0)
        self._assets = held
        return True, len(held)

    async def _reconcile_orders(self, errors: List[str]) -> Tuple[bool, Optional[int]]:
        """
        Compares the exchange's open orders with what the monitor knows: a new or changed order gets a row, and an
        order the exchange no longer lists gets a "closed" row, unless the stream told of it after the read began.
        """
        get_open_orders = getattr(self._connector, "get_open_orders", None)
        if get_open_orders is None:
            self._warn_once("orders", f"{self._connector.name} can't list the account's open orders yet, so the "
                                      "Open orders tab stays empty for this account.")
            return False, None
        started = time.time()
        try:
            orders = await get_open_orders()
        except Exception as e:
            errors.append(f"open orders: {e}")
            return False, None
        now = time.time()
        listed = set()
        for order in orders:
            if order.trading_pair not in self._pairs:
                continue
            filled = rounded(number(order.executed_amount))
            status = str(order.status or "").lower()
            if status not in OPEN_STATUSES:  # listed, so open, whatever the exchange calls it
                status = "partially_filled" if filled else "open"
            state = {"order_id": str(order.exchange_order_id or ""),
                     "client_order_id": str(order.client_order_id or ""),
                     "pair": order.trading_pair, "side": "BUY" if order.is_buy else "SELL",
                     "status": status, "price": rounded(number(order.price)),
                     "amount": rounded(number(order.amount)), "filled": filled,
                     "avg_price": None, "created_ms": int(order.time or 0)}
            listed.add(state["order_id"])
            self._observe_order(state, "rest", now)
        for order_id, known in list(self._orders.items()):
            if order_id not in listed and known["seen_at"] < started:
                self._observe_order({**known, "status": CLOSED_STATUS}, "rest", now)
        for known in self._orders.values():
            if now - known["written_at"] >= OPEN_ORDER_REFRESH_S:
                self._write_order(known, "refresh")
                known["written_at"] = now
        return True, len(self._orders)

    async def _write_fills(self, errors: List[str]) -> Tuple[bool, Optional[int]]:
        get_fills = getattr(self._connector, "get_account_fills", None)
        if get_fills is not None:
            return await self._write_account_fills(get_fills, errors)
        get_trades = getattr(self._connector, "get_all_account_trades", None)
        if get_trades is None:
            self._warn_once("fills", f"{self._connector.name} can't read the account's trade history yet, so the "
                                     "Fills tab stays empty for this account.")
            return False, None
        written = 0
        try:
            # Oldest first from _fills_since_ms, a page at a time. A full page means there may be more.
            for _ in range(TRADE_PAGES_PER_UPDATE):
                trades = await get_trades(start_time=self._fills_since_ms, limit=self._page_size) or []
                since_before = self._fills_since_ms
                # Oldest first within the page too, whatever order the exchange sends: the cursor only moves forward.
                for raw in sorted(trades, key=lambda trade: as_float(first(trade, *TIME_KEYS)) or 0):
                    written += await self._write_fill(raw)
                if len(trades) < self._page_size or self._fills_since_ms == since_before:
                    break
        except Exception as e:
            errors.append(f"fills: {e}")
            return False, written
        return True, written

    async def _write_account_fills(self, get_fills: Any, errors: List[str]) -> Tuple[bool, Optional[int]]:
        """
        Fills from a connector that reads its trade history completely (get_account_fills): one call returns every
        fill since FILL_OVERLAP_MS before the newest one written. Fills written already are skipped by trade id.
        """
        written = 0
        try:
            fills = await get_fills(since_ms=max(self._fills_since_ms - FILL_OVERLAP_MS, 0)) or []
            for fill in sorted(fills, key=lambda item: epoch_ms(first(item, *TIME_KEYS)) or 0):
                written += await self._write_fill(fill, complete=True)
        except Exception as e:
            errors.append(f"fills: {e}")
            return False, written
        return True, written

    async def _write_fill(self, raw: Dict[str, Any], complete: bool = False) -> int:
        """
        Writes one trade from the REST trade history unless it was written already; returns 1 when written. From
        get_account_fills (complete) only the trade id tells what was written; a page of get_all_account_trades is
        also placed by its time.
        """
        trade_id = first(raw, "id", "trade_id", "tradeId")
        at_ms = as_float(first(raw, *TIME_KEYS))
        price, amount = as_float(first(raw, "price")), as_float(first(raw, "quantity", "qty", "amount"))
        if trade_id is None or at_ms is None or price is None or amount is None:
            return 0
        at_ms = at_ms if at_ms > 1e11 else at_ms * 1000
        trade_id, ms = str(trade_id), int(at_ms)
        if complete:
            self._fills_since_ms = max(self._fills_since_ms, ms)
        else:
            if ms < self._fills_since_ms or (ms == self._fills_since_ms and trade_id in self._fills_at_since):
                return 0
            if ms > self._fills_since_ms:
                self._fills_since_ms, self._fills_at_since = ms, set()
            self._fills_at_since.add(trade_id)
        if trade_id in self._written_trades:  # from the stream, or an earlier read
            return 0
        pair = first(raw, "trading_pair") or await self._trading_pair(first(raw, "symbol", "market", "pair"))
        extra = {"fee_asset": str(first(raw, *FEE_ASSET_KEYS) or "").upper() or None,
                 "tds": as_float(first(raw, "tds")),
                 "tds_asset": str(first(raw, "tds_asset") or "").upper() or None}
        self._write_fill_row(trade_id, str(pair), str(first(raw, "side") or "").upper(),
                             str(first(raw, "order_id", "orderId") or ""), price, amount,
                             as_float(first(raw, "fee_amount", "fee", "commission")), at_ms,
                             quote_amount=as_float(first(raw, "quote_amount")), extra=extra)
        return 1

    async def _trading_pair(self, symbol: Any) -> str:
        if not symbol:
            return ""
        try:
            return await self._connector.trading_pair_associated_to_exchange_symbol(symbol=str(symbol))
        except Exception:  # a market the connector doesn't know: keep the exchange's name for it
            return str(symbol)

    # ------------------------------------------------------------------------------------------ rows

    def _observe_order(self, state: Dict[str, Any], source: str, now: float) -> bool:
        """Writes a row when the order is new to the monitor or has changed. Returns whether it wrote one."""
        order_id = state["order_id"]
        if not order_id:
            return False
        if state["side"]:
            self._sides.put(order_id, state["side"])
        is_open = state["status"] in OPEN_STATUSES
        known = self._orders.get(order_id)
        if known is None and order_id in self._closed:
            if not is_open:
                return False  # its end was written already
            if source == "rest" and now - self._closed[order_id] < CLOSED_MEMORY_S:
                return False  # a REST read older than the stream message that closed it
        if known is not None and not state.get("created_ms") and known.get("created_ms"):
            state = {**state, "created_ms": known["created_ms"]}  # a stream message may not say
        changed = known is None or any(known.get(key) != state.get(key)
                                       for key in ("status", "price", "amount", "filled"))
        # A creation time learned later (REST lists an order first seen on the stream) gets a row too.
        changed = changed or (bool(state.get("created_ms")) and not known.get("created_ms"))
        if changed:
            self._write_order(state, source)
        if is_open:
            self._orders[order_id] = {**state, "written_at": now if changed else known["written_at"], "seen_at": now}
            self._closed.pop(order_id, None)
        else:
            self._orders.pop(order_id, None)
            self._closed.put(order_id, now)
        return changed

    def _write_order(self, state: Dict[str, Any], source: str):
        self._writer.add(to_line(
            "account_order", {**self._tags, "pair": state["pair"], "side": state["side"]},
            {"order_id": state["order_id"], "client_order_id": state["client_order_id"], "status": state["status"],
             "price": state["price"], "amount": state["amount"], "filled": state["filled"],
             "avg_price": state["avg_price"], "created_ms": int(state.get("created_ms") or 0), "source": source},
            self._next_ns()))

    def _write_balance(self, asset: str, total: float, available: float):
        self._writer.add(to_line("account_balance", {**self._tags, "asset": asset},
                                 {"total": total, "available": available}, self._next_ns()))

    def _write_fill_row(self, trade_id: str, pair: str, side: str, order_id: str, price: float, amount: float,
                        fee: Optional[float], at_ms: float, quote_amount: Optional[float] = None,
                        extra: Optional[Dict[str, Any]] = None):
        """`extra`: fee_asset, tds and tds_asset, written when the exchange gives them."""
        self._written_trades.put(trade_id, at_ms)
        fields = {"order_id": order_id, "price": price, "amount": amount,
                  "quote_amount": price * amount if quote_amount is None else quote_amount, "fee": fee}
        fields.update({key: value for key, value in (extra or {}).items() if value is not None})
        self._writer.add(to_line(
            "account_fill", {**self._tags, "pair": pair, "side": side, "trade_id": trade_id}, fields,
            int(at_ms * 1_000_000)))

    def _next_ns(self) -> int:
        """Now in ns, always after the last one: rows of one table with the same tags would overwrite each other."""
        self._last_ns = max(time.time_ns(), self._last_ns + 1)
        return self._last_ns

    # ------------------------------------------------------------------------------------------- market

    def sample_market(self, now: Optional[float] = None) -> int:
        """
        Writes a `market` row for each pair whose order book changed since the last row, or whose last row is
        MARKET_HEARTBEAT_S old; returns how many it wrote.
        """
        now = time.time() if now is None else now
        written = 0
        for pair in self._pairs:
            try:
                book = self._connector.get_order_book(pair)
                bids, asks = list(book.bid_entries()), list(book.ask_entries())
            except Exception:  # no book yet for this pair
                continue
            if not bids or not asks:
                continue
            best_bid, best_ask = max(row.price for row in bids), min(row.price for row in asks)
            mid = (best_bid + best_ask) / 2
            if mid <= 0:
                continue
            signature = (book.snapshot_uid, book.last_diff_uid, best_bid, best_ask)
            seen, changed_at, written_at = self._books.get(pair, (None, now, None))
            if seen != signature:
                changed_at, written_at = now, None
            elif written_at is not None and now - written_at < MARKET_HEARTBEAT_S:
                continue
            self._writer.add(to_line(
                "market", {"exchange": self._connector.name, "pair": pair, "source": "account_monitor"},
                {"best_bid": float(best_bid), "best_ask": float(best_ask), "mid_price": float(mid),
                 "spread_pct": float((best_ask - best_bid) / mid * 100),
                 "bid_depth_quote_1_0": float(sum(row.price * row.amount for row in bids if row.price >= mid * 0.99)),
                 "ask_depth_quote_1_0": float(sum(row.price * row.amount for row in asks if row.price <= mid * 1.01)),
                 "book_age_s": float(now - changed_at)},
                int(now * 1e9)))
            self._books[pair] = (signature, changed_at, now)
            written += 1
        return written

    def _warn_once(self, key: str, message: str):
        if key not in self._warned:
            self._warned.add(key)
            logger.warning(f"Account monitoring: {message}")
