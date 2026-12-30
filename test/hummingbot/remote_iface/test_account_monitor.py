"""AccountMonitor: what it writes for one account, and the account_monitor script around it. Nothing here connects."""
import asyncio
import re
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, MagicMock, patch

from hummingbot.core.data_type.common import OpenOrder, OrderType
from hummingbot.core.data_type.order_book_row import OrderBookRow
from hummingbot.remote_iface import account_monitor as module
from hummingbot.remote_iface.account_monitor import AccountMonitor

Row = Tuple[Dict[str, str], Dict[str, Any], int]
T0 = 1_795_675_620_000  # epoch ms


def parse(line: str) -> Tuple[str, Row]:
    """Line protocol back into (table, (tags, fields, time)), for the simple values these tests write."""
    head, rest = re.match(r"((?:[^ \\]|\\.)+) (.*)", line).groups()
    fields_text, stamp = rest.rsplit(" ", 1)
    table, *tag_parts = re.split(r"(?<!\\),", head)
    tags = dict(part.replace("\\", "").split("=", 1) for part in tag_parts)
    fields = {}
    for key, value in re.findall(r'((?:[^=,\\]|\\.)+)=("(?:[^"\\]|\\.)*"|[^,]+)', fields_text):
        if value.startswith('"'):
            fields[key] = value[1:-1].replace('\\"', '"')
        elif value.endswith("i"):
            fields[key] = int(value[:-1])
        elif value in ("true", "false"):
            fields[key] = value == "true"
        else:
            fields[key] = float(value)
    return table, (tags, fields, int(stamp))


class FakeWriter:
    def __init__(self):
        self.lines: List[str] = []

    def add(self, line: Optional[str]):
        if line:
            self.lines.append(line)

    def rows(self, table: str) -> List[Row]:
        return [row for name, row in map(parse, self.lines) if name == table]

    def clear(self):
        self.lines.clear()


class FakeBook:
    def __init__(self, bids, asks, uid: int = 1):
        self.bids, self.asks, self.snapshot_uid, self.last_diff_uid = bids, asks, uid, 0

    def bid_entries(self):
        return (OrderBookRow(price, amount, 1) for price, amount in self.bids)

    def ask_entries(self):
        return (OrderBookRow(price, amount, 1) for price, amount in self.asks)


def open_order(order_id: str, is_buy: bool, price: str, amount: str, filled: str = "0",
               client_order_id: str = "haveli-x", pair: str = "ETH-INR", status: str = "open") -> OpenOrder:
    return OpenOrder(client_order_id=client_order_id, trading_pair=pair, price=Decimal(price),
                     amount=Decimal(amount), executed_amount=Decimal(filled), status=status,
                     order_type=OrderType.LIMIT, is_buy=is_buy, time=1795675620118, exchange_order_id=order_id)


def trade(trade_id: str, at_ms: float, side: str = "buy", price: Any = 175000.0, quantity: Any = 0.0007,
          symbol: str = "ETHINR", order_id: Optional[str] = None) -> Dict[str, Any]:
    return {"id": trade_id, "order_id": order_id or f"o{trade_id}", "side": side, "fee_amount": "0.06",
            "quantity": quantity, "price": price, "symbol": symbol, "timestamp": at_ms}


def account_fill(trade_id: str, at_ms: int, side: str = "SELL", quote_amount: str = "60.83",
                 tds: str = "0.61") -> Dict[str, Any]:
    """A fill as get_account_fills returns it: WazirX's, in Decimals, with the tax it withholds on sells."""
    return {"trade_id": trade_id, "order_id": f"o{trade_id}", "trading_pair": "ETH-INR", "side": side,
            "price": Decimal("101.38"), "amount": Decimal("0.6"), "quote_amount": Decimal(quote_amount),
            "fee": Decimal("0.00"), "fee_asset": "INR", "tds": Decimal(tds), "tds_asset": "INR", "timestamp": at_ms}


def order_message(order_id: str, status: str = "open", side: str = "buy", price: float = 170305.2,
                  total: float = 1.179, remaining: float = 1.179, market: str = "ETHINR", **fields) -> Dict[str, Any]:
    """An order update as CoinDCX's private stream sent it live (28 Nov 2026)."""
    base, quote = {"ETHINR": ("ETH", "INR"), "BTCINR": ("BTC", "INR")}[market]
    return {"avg_price": 0, "base_currency_short_name": quote, "cancelled_quantity": 0,
            "client_order_id": "f1ed1f6f_1795869371758508916", "created_at": 1795869371755, "fee": 0.05,
            "fee_amount": 0, "id": order_id, "maker_fee": 0, "market": market, "order_type": "limit_order",
            "price_per_unit": price, "remaining_quantity": remaining, "side": side, "status": status,
            "target_currency_short_name": base, "total_quantity": total, "updated_at": 1795870944191, **fields}


def trade_message(trade_id: int, order_id: int, fee: Optional[str] = "0.060776835") -> Dict[str, Any]:
    """A trade update as the documented stream host sends it; the older host left out e, f and x."""
    message = {"T": T0 + 5000, "c": "f1ed1f6f_1795869371758508916", "m": False, "o": order_id, "p": "173648.1",
               "q": "0.0007", "s": "ETHINR", "t": trade_id}
    if fee is not None:
        message.update(e="I", f=fee, x="filled")
    return message


class FakeConnector:
    name = "coindcx"

    def __init__(self):
        self.balances = {"INR": Decimal("125.5"), "ETH": Decimal("0.0007"), "BTC": Decimal("0")}
        self.available = {"INR": Decimal("100"), "ETH": Decimal("0.0007"), "BTC": Decimal("0")}
        self.balance_error: Optional[Exception] = None
        self.orders = [open_order("11", True, "173000", "0.0007"), open_order("12", False, "180000", "0.0007", "0.0002")]
        self.orders_error: Optional[Exception] = None
        self.trade_pages: List[List[Dict[str, Any]]] = []
        self.trade_starts: List[int] = []
        self.books = {"ETH-INR": FakeBook([(100.0, 1.0), (99.5, 2.0), (98.0, 5.0)],
                                          [(101.0, 1.0), (101.5, 1.0), (103.0, 4.0)])}

    async def _update_balances(self):
        if self.balance_error:
            raise self.balance_error

    def get_all_balances(self):
        return dict(self.balances)

    @property
    def available_balances(self):
        return dict(self.available)

    async def get_open_orders(self):
        if self.orders_error:
            raise self.orders_error
        return list(self.orders)

    async def get_all_account_trades(self, start_time=None, end_time=None, limit=100, trading_pairs=None):
        self.trade_starts.append(start_time)
        return self.trade_pages.pop(0) if self.trade_pages else []

    async def trading_pair_associated_to_exchange_symbol(self, symbol: str) -> str:
        return {"ETHINR": "ETH-INR", "BTCINR": "BTC-INR"}[symbol]

    def get_order_book(self, pair: str):
        return self.books[pair]


class StreamingConnector(FakeConnector):
    """A connector that passes the account's private stream on, as CoinDCX's does."""

    def __init__(self):
        super().__init__()
        self.listeners = []

    def add_account_stream_listener(self, listener):
        self.listeners.append(listener)

    def remove_account_stream_listener(self, listener):
        self.listeners.remove(listener)

    def send(self, kind: str, message: Dict[str, Any]):
        for listener in list(self.listeners):
            listener(kind, message)


class CompleteFillsConnector(FakeConnector):
    """A connector that reads every fill since a time in one call (get_account_fills), as WazirX's does."""
    name = "wazirx"

    def __init__(self):
        super().__init__()
        self.fills: List[Dict[str, Any]] = []
        self.fills_error: Optional[Exception] = None
        self.fills_since: List[int] = []

    async def get_account_fills(self, since_ms: int):
        self.fills_since.append(since_ms)
        if self.fills_error:
            raise self.fills_error
        return [fill for fill in self.fills if fill["timestamp"] >= since_ms]


ACCOUNT = {"account": "main", "exchange": "coindcx"}


class AccountMonitorTests(IsolatedAsyncioWrapperTestCase):

    def setUp(self):
        super().setUp()
        self.connector, self.writer = FakeConnector(), FakeWriter()
        self.monitor = self.make_monitor()

    def make_monitor(self, page_size: int = 100) -> AccountMonitor:
        monitor = AccountMonitor(self.connector, "main", self.writer, ["ETH-INR"], trades_page_size=page_size)
        monitor._fills_since_ms = T0  # read fills from here on
        return monitor

    def orders(self) -> List[Tuple[str, str, str]]:
        """(order_id, status, source) of each account_order row written."""
        return [(fields["order_id"], fields["status"], fields["source"])
                for _, fields, _ in self.writer.rows("account_order")]

    async def test_update_writes_balances_open_orders_fills_and_a_summary(self):
        self.connector.trade_pages = [[trade("2", T0 + 1000), trade("1", T0 + 500, side="sell")]]

        result = await self.monitor.update()

        [(update_tags, update, _)] = self.writer.rows("account_update")
        self.assertEqual(ACCOUNT, update_tags)
        self.assertEqual({"balances_ok": True, "orders_ok": True, "fills_ok": True, "assets": 2, "open_orders": 2,
                          "new_fills": 2, "error": "", "mode": "rest", "stream_messages": 0, "stream_gaps": 0}, update)
        self.assertEqual(update, result)

        balances = {tags["asset"]: fields for tags, fields, _ in self.writer.rows("account_balance")}
        self.assertEqual({"ETH": {"total": 0.0007, "available": 0.0007},
                          "INR": {"total": 125.5, "available": 100.0}}, balances)  # BTC has none: left out

        orders = self.writer.rows("account_order")
        self.assertEqual([{**ACCOUNT, "pair": "ETH-INR", "side": "BUY"}, {**ACCOUNT, "pair": "ETH-INR", "side": "SELL"}],
                         [tags for tags, _, _ in orders])
        self.assertEqual({"order_id": "12", "client_order_id": "haveli-x", "status": "open", "price": 180000.0,
                          "amount": 0.0007, "filled": 0.0002, "created_ms": 1795675620118, "source": "rest"},
                         orders[1][1])
        stamps = [stamp for _, (_, _, stamp) in map(parse, self.writer.lines)]
        self.assertEqual(len(set(stamps) - {(T0 + 500) * 1_000_000, (T0 + 1000) * 1_000_000}),
                         len(stamps) - 2)  # every row but the fills has a time of its own

        fills = self.writer.rows("account_fill")
        self.assertEqual([("1", "SELL", (T0 + 500) * 1_000_000), ("2", "BUY", (T0 + 1000) * 1_000_000)],
                         [(tags["trade_id"], tags["side"], stamp) for tags, _, stamp in fills])  # oldest first
        self.assertEqual({**ACCOUNT, "pair": "ETH-INR", "side": "BUY", "trade_id": "2"}, fills[1][0])
        self.assertEqual({"order_id": "o2", "price": 175000.0, "amount": 0.0007, "quote_amount": 175000.0 * 0.0007,
                          "fee": 0.06}, fills[1][1])

    async def test_orders_get_a_row_only_when_they_change(self):
        await self.monitor.update()
        self.writer.clear()

        await self.monitor.update()  # nothing changed
        self.assertEqual([], self.orders())

        self.connector.orders = [open_order("11", True, "173000", "0.0007", filled="0.0003"),  # filled in part
                                 open_order("13", True, "172000", "0.0007")]  # new; "12" is gone
        await self.monitor.update()
        self.assertEqual([("11", "open", "rest"), ("13", "open", "rest"), ("12", "closed", "rest")], self.orders())
        self.assertEqual(0.0003, self.writer.rows("account_order")[0][1]["filled"])
        self.assertEqual(2, self.monitor.last_update["open_orders"])

    async def test_an_order_open_for_long_gets_a_refresh_row(self):
        await self.monitor.update()
        self.writer.clear()
        for known in self.monitor._orders.values():
            known["written_at"] -= module.OPEN_ORDER_REFRESH_S

        await self.monitor.update()

        self.assertEqual([("11", "open", "refresh"), ("12", "open", "refresh")], self.orders())
        self.writer.clear()
        await self.monitor.update()
        self.assertEqual([], self.orders())

    async def test_orders_of_other_pairs_are_left_out(self):
        self.connector.orders.append(open_order("21", True, "9000000", "0.001", pair="BTC-INR"))
        await self.monitor.update()
        self.assertEqual(["11", "12"], [order_id for order_id, _, _ in self.orders()])

    async def test_a_listed_order_is_open_whatever_the_exchange_calls_it(self):
        self.connector.orders = [open_order("11", True, "173000", "0.0007", status="wait"),  # WazirX's word
                                 open_order("12", False, "180000", "0.0007", "0.0002", status="wait"),
                                 open_order("13", True, "160000", "0.0007", status="untriggered"),
                                 open_order("14", True, "161000", "0.0007", "0.0001", status="PARTIALLY_FILLED")]
        await self.monitor.update()
        self.assertEqual([("11", "open", "rest"), ("12", "partially_filled", "rest"), ("13", "untriggered", "rest"),
                          ("14", "partially_filled", "rest")], self.orders())
        self.assertEqual(4, self.monitor.last_update["open_orders"])

    async def test_an_asset_that_drops_to_zero_gets_one_zero_row(self):
        await self.monitor.update()
        self.connector.balances["ETH"] = self.connector.available["ETH"] = Decimal("0")
        self.writer.clear()

        await self.monitor.update()
        self.assertEqual({"INR": 125.5, "ETH": 0.0}, {tags["asset"]: fields["total"]
                                                      for tags, fields, _ in self.writer.rows("account_balance")})
        self.writer.clear()

        await self.monitor.update()
        self.assertEqual(["INR"], [tags["asset"] for tags, _, _ in self.writer.rows("account_balance")])

    async def test_a_failed_read_is_reported_and_the_others_are_still_written(self):
        self.connector.orders_error = IOError("HTTP status is 401")

        result = await self.monitor.update()

        self.assertFalse(result["orders_ok"])
        self.assertIsNone(result["open_orders"])
        self.assertEqual("open orders: HTTP status is 401", result["error"])
        self.assertEqual([], self.writer.rows("account_order"))  # nothing is closed by a read that failed
        self.assertEqual(2, len(self.writer.rows("account_balance")))
        [(_, update, _)] = self.writer.rows("account_update")
        self.assertNotIn("open_orders", update)

        self.connector.balance_error = IOError("timeout")
        result = await self.monitor.update()
        self.assertFalse(result["balances_ok"])
        self.assertIn("balances: timeout", result["error"])

    async def test_a_connector_that_cannot_list_orders_or_trades_says_so_once(self):
        connector = MagicMock(spec=["name", "_update_balances", "get_all_balances", "available_balances"])
        connector.name = "binance"
        connector._update_balances = AsyncMock()
        connector.get_all_balances.return_value = {}
        connector.available_balances = {}
        monitor = AccountMonitor(connector, "main", self.writer, ["ETH-USDT"])

        with self.assertLogs("hummingbot.remote_iface.account_monitor", "WARNING") as logs:
            self.assertFalse(monitor.start())  # no account stream either
            await monitor.update()
            result = await monitor.update()

        self.assertEqual(2, len(logs.output))  # once each for orders and fills, not once per update
        self.assertFalse(result["orders_ok"])
        self.assertFalse(result["fills_ok"])
        self.assertTrue(result["balances_ok"])
        self.assertEqual("rest", result["mode"])

    async def test_a_fills_fee_asset_is_written_where_the_exchange_names_it(self):
        # WazirX says feeCurrency, CoinEx fee_ccy, CoinSwitch fee_asset (None when unknown); CoinDCX doesn't say.
        self.connector.trade_pages = [[{**trade("1", T0 + 100), "feeCurrency": "wrx"},
                                       {**trade("2", T0 + 200), "fee_ccy": "USDT"},
                                       {**trade("3", T0 + 300), "fee_asset": "INR"},
                                       {**trade("4", T0 + 400), "fee_asset": None}, trade("5", T0 + 500)]]
        await self.monitor.update()
        self.assertEqual([("1", "WRX"), ("2", "USDT"), ("3", "INR"), ("4", None), ("5", None)],
                         [(tags["trade_id"], fields.get("fee_asset"))
                          for tags, fields, _ in self.writer.rows("account_fill")])

    async def test_fills_are_read_a_page_at_a_time_and_never_written_twice(self):
        monitor = self.make_monitor(page_size=2)
        self.connector.trade_pages = [
            [trade("1", T0 + 100), trade("2", T0 + 200)],  # a full page: there may be more
            [trade("2", T0 + 200), trade("3", T0 + 300)],  # starts at the last time read, so "2" comes again
            [trade("3", T0 + 300)],
        ]
        result = await monitor.update()
        self.assertEqual(3, result["new_fills"])
        self.assertEqual([T0, T0 + 200, T0 + 300], self.connector.trade_starts)
        self.assertEqual(["1", "2", "3"], [tags["trade_id"] for tags, _, _ in self.writer.rows("account_fill")])

        self.writer.clear()
        self.connector.trade_pages = [[trade("3", T0 + 300)], [trade("4", T0 + 300)]]
        result = await monitor.update()
        self.assertEqual(0, result["new_fills"])  # "3" was written before
        result = await monitor.update()
        self.assertEqual(1, result["new_fills"])  # "4" shares 3's millisecond but is new
        self.assertEqual(["4"], [tags["trade_id"] for tags, _, _ in self.writer.rows("account_fill")])

    async def test_a_newest_first_page_loses_nothing(self):
        self.connector.trade_pages = [[trade("3", T0 + 300), trade("2", T0 + 200), trade("1", T0 + 100)]]
        result = await self.monitor.update()
        self.assertEqual(3, result["new_fills"])

    async def test_fill_fields_in_other_shapes(self):
        self.connector.trade_pages = [[
            trade("1", (T0 + 1000) / 1000, price="175000.5", quantity="0.001"),  # seconds and numeric strings
            trade("2", T0 + 2000, symbol="XYZINR"),  # a market the connector doesn't know
            {"id": "3", "price": 1.0},  # no time or amount: skipped
        ]]
        self.monitor._fills_since_ms = 0
        await self.monitor.update()
        fills = self.writer.rows("account_fill")
        self.assertEqual([("1", "ETH-INR", (T0 + 1000) * 1_000_000), ("2", "XYZINR", (T0 + 2000) * 1_000_000)],
                         [(tags["trade_id"], tags["pair"], stamp) for tags, _, stamp in fills])
        self.assertEqual(175000.5, fills[0][1]["price"])

    def test_market_rows_when_the_book_changes_and_a_heartbeat_otherwise(self):
        self.assertEqual(1, self.monitor.sample_market(now=1000.0))
        [(tags, fields, stamp)] = self.writer.rows("market")
        self.assertEqual({"exchange": "coindcx", "pair": "ETH-INR", "source": "account_monitor"}, tags)
        self.assertEqual(1000 * 10**9, stamp)
        self.assertEqual((100.0, 101.0, 100.5), (fields["best_bid"], fields["best_ask"], fields["mid_price"]))
        self.assertAlmostEqual(1 / 100.5 * 100, fields["spread_pct"])
        self.assertEqual(100.0 + 99.5 * 2, fields["bid_depth_quote_1_0"])  # bids at or above 99.495
        self.assertEqual(101.0 + 101.5, fields["ask_depth_quote_1_0"])  # asks at or below 101.505
        self.assertEqual(0.0, fields["book_age_s"])

        self.writer.clear()
        self.assertEqual(0, self.monitor.sample_market(now=1003.0))  # nothing changed: no row
        self.assertEqual(1, self.monitor.sample_market(now=1000.0 + module.MARKET_HEARTBEAT_S))  # the heartbeat
        self.assertEqual(module.MARKET_HEARTBEAT_S, self.writer.rows("market")[0][1]["book_age_s"])

        self.writer.clear()
        self.connector.books["ETH-INR"].snapshot_uid = 2  # a new snapshot arrived
        self.assertEqual(1, self.monitor.sample_market(now=1011.0))
        self.assertEqual(0.0, self.writer.rows("market")[0][1]["book_age_s"])

    def test_no_market_row_without_a_book_or_with_an_empty_side(self):
        monitor = AccountMonitor(self.connector, "main", self.writer, ["ETH-INR", "BTC-INR"])
        self.connector.books["ETH-INR"].asks = []
        self.assertEqual(0, monitor.sample_market())
        self.assertEqual([], self.writer.lines)


class AccountMonitorCompleteFillsTests(IsolatedAsyncioWrapperTestCase):
    """Fills from a connector with get_account_fills (WazirX): every fill since a time, in one call."""

    def setUp(self):
        super().setUp()
        self.connector, self.writer = CompleteFillsConnector(), FakeWriter()
        self.monitor = AccountMonitor(self.connector, "main", self.writer, ["ETH-INR"])
        self.monitor._fills_since_ms = T0

    def fills(self) -> List[str]:
        return [tags["trade_id"] for tags, _, _ in self.writer.rows("account_fill")]

    async def test_fills_are_written_as_the_connector_gives_them(self):
        self.connector.fills = [account_fill("2", T0 + 2000), account_fill("1", T0 + 1000, side="BUY", tds="0.00")]

        result = await self.monitor.update()

        self.assertEqual((True, 2, ""), (result["fills_ok"], result["new_fills"], result["error"]))
        self.assertEqual([T0 - module.FILL_OVERLAP_MS], self.connector.fills_since)
        self.assertEqual([], self.connector.trade_starts)  # the page-at-a-time read isn't used
        fills = self.writer.rows("account_fill")
        self.assertEqual([("1", "BUY", (T0 + 1000) * 1_000_000), ("2", "SELL", (T0 + 2000) * 1_000_000)],
                         [(tags["trade_id"], tags["side"], stamp) for tags, _, stamp in fills])  # oldest first
        self.assertEqual({"account": "main", "exchange": "wazirx", "pair": "ETH-INR", "side": "SELL",
                          "trade_id": "2"}, fills[1][0])
        self.assertEqual({"order_id": "o2", "price": 101.38, "amount": 0.6,
                          "quote_amount": 60.83,  # the exchange's own, not price x amount (60.828)
                          "fee": 0.0, "fee_asset": "INR", "tds": 0.61, "tds_asset": "INR"}, fills[1][1])

    async def test_each_read_goes_back_a_little_and_writes_only_new_fills(self):
        self.connector.fills = [account_fill("1", T0 + 120_000)]
        await self.monitor.update()
        self.writer.clear()

        # A fill of another pair that landed in an earlier second after that read, and one in the newest second.
        self.connector.fills += [account_fill("0", T0 + 90_000), account_fill("2", T0 + 120_000)]
        result = await self.monitor.update()
        self.assertEqual(2, result["new_fills"])
        self.assertEqual(["0", "2"], self.fills())
        self.assertEqual([T0 - module.FILL_OVERLAP_MS, T0 + 120_000 - module.FILL_OVERLAP_MS],
                         self.connector.fills_since)

        self.writer.clear()
        result = await self.monitor.update()
        self.assertEqual((0, []), (result["new_fills"], self.fills()))
        self.assertEqual(T0 + 120_000 - module.FILL_OVERLAP_MS, self.connector.fills_since[-1])  # never back in time

    async def test_a_failed_fill_read_is_reported(self):
        self.connector.fills_error = IOError("HTTP status is 400")
        result = await self.monitor.update()
        self.assertEqual((False, 0, "fills: HTTP status is 400"),
                         (result["fills_ok"], result["new_fills"], result["error"]))
        self.assertTrue(result["balances_ok"] and result["orders_ok"])
        self.assertEqual(T0, self.monitor._fills_since_ms)


class AccountMonitorStreamTests(IsolatedAsyncioWrapperTestCase):
    """The account's private stream, as CoinDCX's connector passes it on: every change is written as it arrives."""

    def setUp(self):
        super().setUp()
        self.connector, self.writer = StreamingConnector(), FakeWriter()
        self.connector.orders = []
        self.monitor = AccountMonitor(self.connector, "main", self.writer, ["ETH-INR"])
        self.monitor._fills_since_ms = T0

    def orders(self) -> List[Tuple[str, str, str]]:
        return [(fields["order_id"], fields["status"], fields["source"])
                for _, fields, _ in self.writer.rows("account_order")]

    async def send(self, kind: str, message: Dict[str, Any], received: Optional[float] = None):
        await self.monitor.handle_stream_message(kind, message, received)

    async def test_it_follows_the_stream_through_the_connector(self):
        self.assertTrue(self.monitor.start())
        self.assertTrue(self.monitor.uses_stream)

        self.connector.send("order", order_message("4126135554"))
        for _ in range(3):
            await asyncio.sleep(0)

        self.assertEqual([("4126135554", "open", "stream")], self.orders())
        self.monitor.stop()
        self.assertEqual([], self.connector.listeners)
        self.assertFalse(self.monitor.uses_stream)

    async def test_an_order_message_becomes_a_row(self):
        await self.send("order", order_message("4126135554", remaining=0.979, cancelled_quantity=0))

        [(tags, fields, _)] = self.writer.rows("account_order")
        self.assertEqual({**ACCOUNT, "pair": "ETH-INR", "side": "BUY"}, tags)
        self.assertEqual({"order_id": "4126135554", "client_order_id": "f1ed1f6f_1795869371758508916",
                          "status": "open", "price": 170305.2, "amount": 1.179, "filled": 0.2,
                          "avg_price": 0.0, "created_ms": 1795869371755, "source": "stream"}, fields)

    async def test_only_changes_are_written_and_a_closed_order_once(self):
        await self.send("order", order_message("1", status="init"))
        await self.send("order", order_message("1", status="open"))
        await self.send("order", order_message("1", status="open"))  # the same again
        await self.send("order", order_message("1", status="open", price_per_unit=170400.0))  # its price edited
        await self.send("order", order_message("1", status="cancelled"))
        await self.send("order", order_message("1", status="cancelled"))  # sent twice

        self.assertEqual([("1", "init", "stream"), ("1", "open", "stream"), ("1", "open", "stream"),
                          ("1", "cancelled", "stream")], self.orders())
        self.assertEqual(170400.0, self.writer.rows("account_order")[2][1]["price"])
        self.assertEqual({}, self.monitor._orders)

    async def test_orders_of_other_pairs_are_left_out(self):
        await self.send("order", order_message("2", market="BTCINR"))
        self.assertEqual([], self.orders())

    async def test_a_rest_read_does_not_undo_what_the_stream_said(self):
        await self.send("order", order_message("1", status="filled", remaining=0))
        self.connector.orders = [open_order("1", True, "170305.2", "1.179")]  # a REST read older than the fill

        await self.monitor.update()

        self.assertEqual([("1", "filled", "stream")], self.orders())

    async def test_a_rest_read_closes_an_order_the_stream_lost_but_not_one_it_just_opened(self):
        await self.send("order", order_message("1"), received=1.0)  # long ago: closed while the stream was away
        self.connector.orders = []

        async def read_while_an_order_opens():
            await self.send("order", order_message("2"))  # arrives while the read is under way
            return []
        self.connector.get_open_orders = read_while_an_order_opens

        await self.monitor.update()

        self.assertEqual([("1", "open", "stream"), ("2", "open", "stream"), ("1", "closed", "rest")], self.orders())
        self.assertEqual(["2"], list(self.monitor._orders))

    async def test_a_trade_message_is_a_fill_when_its_order_and_fee_are_known(self):
        await self.send("order", order_message("4126360893", side="sell"))
        await self.send("trade", trade_message(352924124, 4126360893))

        [(tags, fields, stamp)] = self.writer.rows("account_fill")
        self.assertEqual({**ACCOUNT, "pair": "ETH-INR", "side": "SELL", "trade_id": "352924124"}, tags)
        self.assertEqual({"order_id": "4126360893", "price": 173648.1, "amount": 0.0007,
                          "quote_amount": 173648.1 * 0.0007, "fee": 0.060776835}, fields)
        self.assertEqual((T0 + 5000) * 1_000_000, stamp)

        self.connector.trade_pages = [[trade("352924124", T0 + 5000, side="sell", order_id="4126360893")]]
        self.writer.clear()
        result = await self.monitor.update()
        self.assertEqual(0, result["new_fills"])  # REST has it too: not written again
        self.assertEqual([], self.writer.rows("account_fill"))

    async def test_a_trade_message_without_a_side_or_fee_is_left_to_rest(self):
        await self.send("trade", trade_message(1, 999))  # an order the monitor never saw: no side
        await self.send("order", order_message("998"))
        await self.send("trade", trade_message(2, 998, fee=None))  # the older stream host: no fee
        self.assertEqual([], self.writer.rows("account_fill"))

        self.connector.trade_pages = [[trade("1", T0 + 5000, order_id="999"), trade("2", T0 + 5000, order_id="998")]]
        result = await self.monitor.update()
        self.assertEqual(2, result["new_fills"])  # REST writes them, with side and fee
        self.assertEqual({"1": 0.06, "2": 0.06}, {tags["trade_id"]: fields["fee"]
                                                  for tags, fields, _ in self.writer.rows("account_fill")})

    async def test_a_balance_message_becomes_a_row(self):
        await self.send("balance", {"balance": "35483.594871804954", "currency_id": "790",
                                    "currency_short_name": "INR", "id": "22817530",
                                    "locked_balance": "515607.298381785"})
        await self.send("balance", {"balance": "0", "currency_short_name": "ETH", "locked_balance": "0"})

        rows = {tags["asset"]: fields for tags, fields, _ in self.writer.rows("account_balance")}
        self.assertEqual({"INR": {"total": 35483.594871804954 + 515607.298381785, "available": 35483.594871804954},
                          "ETH": {"total": 0.0, "available": 0.0}}, rows)
        self.assertEqual({"INR"}, self.monitor._assets)

    async def test_a_reconnect_asks_for_a_rest_read_and_is_reported(self):
        await self.send("balance", {"balance": "1", "currency_short_name": "INR", "locked_balance": "0"})
        await self.send("reconnected", {})
        self.assertTrue(self.monitor.update_due)

        self.monitor.uses_stream = True
        result = await self.monitor.update()

        self.assertFalse(self.monitor.update_due)
        self.assertEqual(("stream", 1, 1), (result["mode"], result["stream_messages"], result["stream_gaps"]))
        self.assertEqual(0, self.monitor.stream_messages)

    async def test_a_message_it_cannot_handle_is_logged_and_the_stream_goes_on(self):
        self.assertTrue(self.monitor.start())
        self.connector.send("order", ["not", "an", "order"])
        self.connector.send("order", {"id": "1", "market": "XYZINR"})  # a market it doesn't know: left out
        self.connector.send("order", order_message("2"))
        with self.assertLogs("hummingbot.remote_iface.account_monitor", "ERROR") as logs:
            for _ in range(5):
                await asyncio.sleep(0)
        self.assertEqual(1, len(logs.output))
        self.assertIn("could not handle a order message from the stream", logs.output[0])
        self.assertEqual([("2", "open", "stream")], self.orders())
        self.monitor.stop()


class StreamingCompleteFillsConnector(StreamingConnector, CompleteFillsConnector):
    """WazirX's connector: an account stream, and a trade history it reads completely (get_account_fills)."""

    async def trading_pair_associated_to_exchange_symbol(self, symbol: str) -> str:
        return await super().trading_pair_associated_to_exchange_symbol(symbol.upper())  # WazirX's are lowercase


def wazirx_order_message(order_id: str, status: str = "open", filled: str = "0.0",
                         updated_at: int = T0 + 1000) -> Dict[str, Any]:
    """An order message as WazirxExchange passes an orderUpdate on: no creation time, only the update's."""
    return {"id": order_id, "client_order_id": "haveli-1", "symbol": "ethinr", "side": "SELL", "type": "limit",
            "status": status, "price": "175000.0", "quantity": "0.0007", "filled": filled, "avg_price": "0.0",
            "updated_at": updated_at}


class AccountMonitorStreamWithCompleteFillsTests(IsolatedAsyncioWrapperTestCase):
    """WazirX's stream: orders and balances are written as they come; a trade has the REST read write the fill."""

    def setUp(self):
        super().setUp()
        self.connector, self.writer = StreamingCompleteFillsConnector(), FakeWriter()
        self.connector.orders = []
        self.monitor = AccountMonitor(self.connector, "main", self.writer, ["ETH-INR"])
        self.monitor._fills_since_ms = T0

    def orders(self) -> List[Tuple[str, str, int, str]]:
        """(order_id, status, created_ms, source) of each account_order row written."""
        return [(fields["order_id"], fields["status"], fields["created_ms"], fields["source"])
                for _, fields, _ in self.writer.rows("account_order")]

    async def send(self, kind: str, message: Dict[str, Any]):
        await self.monitor.handle_stream_message(kind, message)

    async def test_a_trade_message_has_the_rest_read_write_the_fill_with_its_tds(self):
        await self.send("order", wazirx_order_message("26946170"))
        await self.send("trade", {"trade_id": "17376032", "order_id": "26946170", "client_order_id": "haveli-1",
                                  "symbol": "ethinr", "side": "SELL", "price": "101.38", "quantity": "0.6",
                                  "quote_amount": "60.83", "fee": "0.00", "fee_asset": "INR", "maker": True,
                                  "timestamp": T0 + 2000})
        self.assertEqual([], self.writer.rows("account_fill"))  # the stream leaves the TDS out
        self.assertTrue(self.monitor.update_due)

        self.connector.fills = [account_fill("17376032", T0 + 2000)]
        result = await self.monitor.update()

        self.assertEqual(1, result["new_fills"])
        [(tags, fields, _)] = self.writer.rows("account_fill")
        self.assertEqual(("17376032", 0.61), (tags["trade_id"], fields["tds"]))
        self.assertFalse(self.monitor.update_due)

    async def test_a_new_order_takes_its_creation_time_from_its_first_update_and_keeps_it(self):
        await self.send("order", wazirx_order_message("1", updated_at=T0 + 1000))
        await self.send("order", wazirx_order_message("1", "partially_filled", "0.0002", updated_at=T0 + 5000))
        await self.send("order", wazirx_order_message("1", "cancelled", "0.0002", updated_at=T0 + 9000))

        self.assertEqual([("1", "open", T0 + 1000, "stream"), ("1", "partially_filled", T0 + 1000, "stream"),
                          ("1", "cancelled", T0 + 1000, "stream")], self.orders())

    async def test_an_order_first_seen_with_fills_gets_its_creation_time_from_rest(self):
        # Its first update isn't its creation: it was placed before the monitor started, or the stream was away.
        await self.send("order", wazirx_order_message("2", "partially_filled", "0.0002", updated_at=T0 + 5000))
        self.connector.orders = [open_order("2", False, "175000", "0.0007", "0.0002", status="wait")]

        await self.monitor.update()
        await self.monitor.update()  # nothing new: no row

        self.assertEqual([("2", "partially_filled", 0, "stream"), ("2", "partially_filled", 1795675620118, "rest")],
                         self.orders())


class AccountMonitorScriptTests(IsolatedAsyncioWrapperTestCase):

    def test_config_checks_the_account_name_and_the_pairs(self):
        from scripts.account_monitor import AccountMonitorConfig, AccountMonitorScript
        config = AccountMonitorConfig(account_name="coindcx-main", trading_pairs="ETH-INR, BTC-INR")
        self.assertEqual(["ETH-INR", "BTC-INR"], config.pairs())
        self.assertEqual((5.0, 60.0), (config.update_interval, config.rest_check_interval))
        AccountMonitorScript.init_markets(config)
        self.assertEqual({"coindcx": {"ETH-INR", "BTC-INR"}}, AccountMonitorScript.markets)
        for bad in ({"account_name": "my account"}, {"account_name": "x' OR 1=1"}, {"trading_pairs": " , "},
                    {"update_interval": 0.5}, {"rest_check_interval": 5}):
            with self.assertRaises(ValueError):
                AccountMonitorConfig(**bad)

    def script(self, **config_fields):
        from hummingbot.connector.exchange.coindcx.coindcx_exchange import CoindcxExchange
        from scripts.account_monitor import AccountMonitorConfig, AccountMonitorScript
        exchange = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["ETH-INR"],
                                   trading_required=False)
        with patch.dict("os.environ", {"INFLUXDB_URL": "http://127.0.0.1:9", "INFLUXDB_TOKEN": "t"}):
            script = AccountMonitorScript({"coindcx": exchange}, AccountMonitorConfig(**config_fields))
        script._writer = MagicMock()
        script._writer.close = AsyncMock()
        script._monitor = MagicMock()
        script._monitor.update_due = False
        return script

    async def run_ticks(self, script, seconds: int, on_second=None):
        from scripts.account_monitor import AccountMonitorScript
        clock = {"now": 1000.0}
        with patch.object(AccountMonitorScript, "current_timestamp", property(lambda self: clock["now"])):
            for second in range(seconds):
                clock["now"] = 1000.0 + second
                script.on_tick()
                await asyncio.sleep(0)
                if on_second:
                    on_second(second)

    async def test_without_a_stream_it_reads_once_per_interval_and_never_overlaps_reads(self):
        script = self.script(update_interval=5, market_data_interval=1)
        script._monitor.start.return_value = False
        script._monitor.uses_stream = False
        release = asyncio.Event()

        async def slow_update():
            await release.wait()
        script._monitor.update = AsyncMock(side_effect=slow_update)

        # The first read takes 7 s; the one due at 1005 waits for it.
        await self.run_ticks(script, 12, on_second=lambda second: second == 7 and release.set())

        script._monitor.start.assert_called_once()
        self.assertEqual(12, script._monitor.sample_market.call_count)  # every second
        self.assertEqual(2, script._monitor.update.call_count)  # at 1000, then at 1008 once the first had finished
        await script.on_stop()
        script._monitor.stop.assert_called_once()
        script._writer.close.assert_awaited_once()

    async def test_with_a_stream_it_checks_over_rest_less_often_and_at_once_after_a_reconnect(self):
        script = self.script(rest_check_interval=60)
        script._monitor.start.return_value = True
        script._monitor.uses_stream = True
        script._monitor.update = AsyncMock()

        def reconnect_at_20(second):
            script._monitor.update_due = second == 20

        await self.run_ticks(script, 40, on_second=reconnect_at_20)

        self.assertEqual(2, script._monitor.update.call_count)  # at 1000, then at 1021 for the reconnect
        self.assertIn("Following the account's stream", script.format_status())

    async def test_reads_the_stream_asks_for_start_a_few_seconds_apart(self):
        from scripts.account_monitor import STREAM_READ_MIN_GAP_S
        script = self.script(rest_check_interval=60)
        script._monitor.start.return_value = True
        script._monitor.uses_stream = True
        script._monitor.update = AsyncMock()

        def trade_every_second(second):
            script._monitor.update_due = True  # a WazirX trade each second: its fill is read over REST

        await self.run_ticks(script, 21, on_second=trade_every_second)

        self.assertEqual(5.0, STREAM_READ_MIN_GAP_S)
        self.assertEqual(5, script._monitor.update.call_count)  # at 1000, 1005, 1010, 1015 and 1020

    def test_without_influxdb_settings_it_writes_nothing_and_says_why(self):
        from hummingbot.connector.exchange.coindcx.coindcx_exchange import CoindcxExchange
        from scripts.account_monitor import AccountMonitorConfig, AccountMonitorScript
        exchange = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["ETH-INR"],
                                   trading_required=False)
        with patch.dict("os.environ", {"INFLUXDB_URL": "", "INFLUXDB_TOKEN": ""}):
            script = AccountMonitorScript({"coindcx": exchange}, AccountMonitorConfig())
        self.assertIsNone(script._monitor)
        script.on_tick()  # does nothing
        self.assertIn("INFLUXDB_URL and INFLUXDB_TOKEN aren't set", script.format_status())
