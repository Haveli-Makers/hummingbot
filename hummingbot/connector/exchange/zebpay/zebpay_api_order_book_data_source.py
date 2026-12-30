import asyncio
import time
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

from hummingbot.connector.exchange.zebpay import zebpay_constants as CONSTANTS
from hummingbot.connector.exchange.zebpay.zebpay_utils import unwrap_data
from hummingbot.core.data_type.common import TradeType
from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.utils.async_utils import safe_gather
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory

if TYPE_CHECKING:
    from hummingbot.connector.exchange.zebpay.zebpay_exchange import ZebpayExchange


class ZebpayAPIOrderBookDataSource(OrderBookTrackerDataSource):
    """
    Order-book data source for Zebpay (spot).

    Zebpay spot exposes no WebSocket market-data feed, so this implementation
    polls the public REST orderbook and trades endpoints on a fixed interval
    and injects synthetic SNAPSHOT / TRADE messages into the tracker queues.
    """

    ORDERBOOK_DEPTH = 50
    # Trades remembered per pair, so a trade still in a later poll's response isn't passed on again. A response
    # holds ~50 trades (live check), so this covers many polls.
    SEEN_TRADES_LIMIT = 1000

    def __init__(
        self,
        trading_pairs: List[str],
        connector: "ZebpayExchange",
        api_factory: WebAssistantsFactory,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
    ):
        super().__init__(trading_pairs)
        self._connector = connector
        self._api_factory = api_factory
        self._domain = domain
        # Per pair: the public trades already seen, oldest first (see _new_trades).
        self._seen_trades: Dict[str, "OrderedDict[Any, None]"] = {}
        self._warned_unordered_trade = False

    def _time(self) -> float:
        return time.time()

    # ── Public helpers ─────────────────────────────────────────────────────────

    async def get_last_traded_prices(
        self, trading_pairs: List[str], domain: Optional[str] = None
    ) -> Dict[str, float]:
        prices: Dict[str, float] = {}
        for tp in trading_pairs:
            try:
                price = await self._connector._get_last_traded_price(trading_pair=tp)
                if price and price > 0:
                    prices[tp] = price
            except Exception as exc:
                self.logger().warning(f"Error fetching last price for {tp}: {exc}")
        return prices

    # ── Snapshot helpers ───────────────────────────────────────────────────────

    async def _request_order_book_snapshot(self, trading_pair: str) -> Dict[str, Any]:
        try:
            symbol = await self._connector.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        except KeyError:
            symbol = trading_pair
        return await self._connector._api_get(
            path_url=CONSTANTS.ORDERBOOK_PATH_URL,
            params={"symbol": symbol, "limit": self.ORDERBOOK_DEPTH},
            is_auth_required=False,
        )

    @staticmethod
    def _extract_depth_data(response: Dict[str, Any]) -> Dict[str, Any]:
        """
        Zebpay orderbook shape: {"bids": [["price","volume"], ...], "asks": [...]}
        (optionally wrapped under "data"). Normalise to [[price, qty], ...].
        """
        data = unwrap_data(response)
        if isinstance(data, list) and data:
            data = data[0]
        if not isinstance(data, dict):
            return {"bids": [], "asks": []}

        def _norm(levels) -> list:
            out = []
            for lvl in levels or []:
                if isinstance(lvl, dict):
                    out.append([lvl.get("price", "0"), lvl.get("volume", lvl.get("quantity", "0"))])
                elif isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                    out.append([str(lvl[0]), str(lvl[1])])
            return out

        return {
            "bids": _norm(data.get("bids", data.get("buy", []))),
            "asks": _norm(data.get("asks", data.get("sell", []))),
        }

    async def _order_book_snapshot(self, trading_pair: str) -> OrderBookMessage:
        raw = await self._request_order_book_snapshot(trading_pair)
        ts = self._time()
        data = self._extract_depth_data(raw)
        return OrderBookMessage(
            message_type=OrderBookMessageType.SNAPSHOT,
            content={
                "trading_pair": trading_pair,
                "update_id": int(ts * 1000),
                "bids": data["bids"],
                "asks": data["asks"],
            },
            timestamp=ts,
        )

    # ── Main subscription loop (REST polling) ─────────────────────────────────

    async def listen_for_subscriptions(self):
        # No WebSocket: poll the order book and public trades on independent cadences
        # (order book is the "realtime" hot path; trades can be a touch slower) so one
        # never blocks the other.
        await safe_gather(
            self._poll_loop(self._fetch_order_book_snapshots, CONSTANTS.ORDER_BOOK_POLL_INTERVAL, "order book"),
            self._poll_loop(self._fetch_public_trades, CONSTANTS.PUBLIC_TRADES_POLL_INTERVAL, "trades"),
        )

    async def _poll_loop(self, fetch_coro, interval: float, label: str):
        while True:
            try:
                await fetch_coro()
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().exception(f"Unexpected error in Zebpay {label} polling loop. Retrying in 5 s …")
                await asyncio.sleep(5.0)

    async def _fetch_order_book_snapshots(self):
        # One depth request per pair, fired TOGETHER. At the 2s cadence a serial loop
        # costs pairs x latency and self-throttles further behind its own interval as
        # pairs are added. Per-pair failures are isolated.
        snapshot_queue = self._message_queue[self._snapshot_messages_queue_key]
        raws = await safe_gather(
            *(self._request_order_book_snapshot(tp) for tp in self._trading_pairs),
            return_exceptions=True,
        )
        for trading_pair, raw in zip(self._trading_pairs, raws):
            try:
                if isinstance(raw, Exception):
                    raise raw
                data = self._extract_depth_data(raw)
                ts = self._time()
                snapshot_queue.put_nowait({
                    "trading_pair": trading_pair,
                    "bids": data["bids"],
                    "asks": data["asks"],
                    "timestamp": ts * 1000,
                })
            except Exception as exc:
                self.logger().warning(f"Error fetching Zebpay order book for {trading_pair}: {exc}")

    async def _fetch_public_trades(self):
        # Concurrent for the same reason as the depth poll above.
        trade_queue = self._message_queue[self._trade_messages_queue_key]
        responses = await safe_gather(
            *(self._request_public_trades(tp) for tp in self._trading_pairs),
            return_exceptions=True,
        )
        for trading_pair, trades_resp in zip(self._trading_pairs, responses):
            try:
                if isinstance(trades_resp, Exception):
                    raise trades_resp
                trades = unwrap_data(trades_resp)
                trades = [t for t in trades if isinstance(t, dict)] if isinstance(trades, list) else []
                for trade in self._new_trades(trading_pair, trades):
                    trade["_trading_pair"] = trading_pair
                    trade_queue.put_nowait(trade)
            except Exception as exc:
                self.logger().warning(f"Error fetching Zebpay trades for {trading_pair}: {exc}")

    @staticmethod
    def _trade_sort_key(trade: Dict[str, Any]) -> Tuple[float, int]:
        """(timestamp in ms, numeric trade id). Zebpay ids are numeric and rise with time;
        the id orders trades that share a millisecond, which happens live."""
        try:
            ts = float(trade.get("timestamp", trade.get("createdAt")) or 0)
        except (TypeError, ValueError):
            ts = 0.0
        if 0 < ts < 1e12:
            ts *= 1000  # seconds → ms
        try:
            trade_id = int(trade.get("id", trade.get("tradeId")))
        except (TypeError, ValueError):
            trade_id = -1
        return ts, trade_id

    def _new_trades(self, trading_pair: str, trades: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Return the trades not passed on yet, oldest first.

        /market/trades returns the last day's trades NEWEST FIRST (live check: 52 trades
        over ~24 h), and the same list comes back on every poll. The order book's
        last_trade_price is just the last trade applied, and nothing downstream drops a
        trade it has already seen. So pushing the response as it comes left the price on
        the oldest trade, a day stale, and re-fired every trade event on every poll.

        The first poll passes on only the newest trade: it sets the price without
        replaying a day of history as fresh trades. After that, a trade is new if it
        hasn't been seen, judged by its id (or, without one, its whole content), so
        trades whose sort keys tie are never lost. The response is reversed before the
        stable sort, so such ties keep oldest-first order.
        """
        ordered = sorted(reversed(trades), key=self._trade_sort_key)
        if not ordered:
            return []
        if not self._warned_unordered_trade and any(
                min(self._trade_sort_key(t)) <= 0 for t in ordered):
            self._warned_unordered_trade = True
            self.logger().warning(
                f"Zebpay listed a {trading_pair} trade without a usable timestamp or numeric id; "
                f"such trades are kept in the order Zebpay lists them.")
        seen = self._seen_trades.get(trading_pair)
        if seen is None:
            seen = self._seen_trades[trading_pair] = OrderedDict()
            new = ordered[-1:]
        else:
            new = [t for t in ordered if self._trade_identity(t) not in seen]
        for trade in ordered:
            seen[self._trade_identity(trade)] = None
            seen.move_to_end(self._trade_identity(trade))
        while len(seen) > self.SEEN_TRADES_LIMIT:
            seen.popitem(last=False)
        return new

    @staticmethod
    def _trade_identity(trade: Dict[str, Any]) -> Any:
        trade_id = trade.get("id", trade.get("tradeId"))
        if trade_id is not None and str(trade_id) != "":
            return "id", str(trade_id)
        return ("content", str(trade.get("timestamp", trade.get("createdAt"))), str(trade.get("price")),
                str(trade.get("amount", trade.get("quantity"))), str(trade.get("side")), str(trade.get("isBuyerMaker")))

    async def _request_public_trades(self, trading_pair: str):
        """GET the recent public trades for one pair. Raises on failure (caller isolates)."""
        try:
            symbol = await self._connector.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        except KeyError:
            symbol = trading_pair
        return await self._connector._api_get(
            path_url=CONSTANTS.TRADES_PATH_URL,
            params={"symbol": symbol},
            is_auth_required=False,
        )

    # ── Message parsers ────────────────────────────────────────────────────────

    async def _parse_order_book_snapshot_message(self, raw_message: Any, message_queue: asyncio.Queue):
        trading_pair = raw_message.get("trading_pair")
        if not trading_pair:
            return
        ts = float(raw_message.get("timestamp", self._time() * 1000)) / 1000.0
        message_queue.put_nowait(OrderBookMessage(
            message_type=OrderBookMessageType.SNAPSHOT,
            content={
                "trading_pair": trading_pair,
                "update_id": int(ts * 1000),
                "bids": raw_message.get("bids", []),
                "asks": raw_message.get("asks", []),
            },
            timestamp=ts,
        ))

    async def _parse_trade_message(self, raw_message: Any, message_queue: asyncio.Queue):
        trading_pair = raw_message.get("_trading_pair")
        if not trading_pair:
            return
        price = raw_message.get("price", "0")
        qty = raw_message.get("amount", raw_message.get("quantity", "0"))
        trade_id = raw_message.get("id", raw_message.get("tradeId", ""))
        # Zebpay: isBuyerMaker True → the aggressor was a SELLER.
        is_buyer_maker = raw_message.get("isBuyerMaker", str(raw_message.get("side", "")).upper() == "SELL")
        ts_raw = raw_message.get("timestamp", raw_message.get("createdAt", self._time() * 1000))
        message_queue.put_nowait(OrderBookMessage(
            message_type=OrderBookMessageType.TRADE,
            content={
                "trading_pair": trading_pair,
                "trade_type": float(TradeType.SELL.value) if is_buyer_maker else float(TradeType.BUY.value),
                "trade_id": str(trade_id),
                "update_id": str(trade_id),
                "price": str(price),
                "amount": str(qty),
            },
            timestamp=float(ts_raw) / 1000.0 if float(ts_raw) > 1e12 else float(ts_raw),
        ))

    async def _parse_order_book_diff_message(self, raw_message: Any, message_queue: asyncio.Queue):
        await self._parse_order_book_snapshot_message(raw_message, message_queue)

    async def _connected_websocket_assistant(self):
        raise NotImplementedError("ZebpayAPIOrderBookDataSource uses REST polling — no WebSocket.")
