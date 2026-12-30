"""
WazirX's account reads for the account monitor: the account's open orders, balances that raise when the read fails,
and every fill since a time, read back in time a page at a time. The request layer is faked the way WazirX answered
live on 3 Dec 2026: myTrades sends the newest trades first, startTime and endTime are inclusive, times are whole
seconds, and amounts are strings.
"""
import logging
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Dict, List, Optional

from hummingbot.connector.exchange.wazirx import wazirx_constants as CONSTANTS
from hummingbot.connector.exchange.wazirx.wazirx_exchange import WazirxAPIError, WazirxExchange
from hummingbot.core.data_type.common import OrderType
from hummingbot.remote_iface.account_monitor import AccountMonitor

T0 = 1_796_000_000_000  # epoch ms, on a whole second like every WazirX trade time


def my_trade(trade_id: int, at_ms: int, side: str = "sell", symbol: str = "usdtinr", price: str = "101.38",
             qty: str = "0.6") -> Dict[str, Any]:
    """A myTrades row with the fields and types WazirX sent live."""
    quote = Decimal(price) * Decimal(qty)
    return {"id": trade_id, "price": price, "qty": qty, "quoteQty": f"{quote:f}", "time": at_ms,
            "isBuyerMaker": side == "sell", "fee": "0.00", "feeCurrency": "inr", "orderId": 5_100_000_000 + trade_id,
            "symbol": symbol, "side": side, "tdsAmount": f"{quote / 100:f}" if side == "sell" else "0.00",
            "tdsCurrency": "inr"}


def open_order(order_id: int, status: str = "wait", executed: str = "0.0", symbol: str = "usdtinr",
               side: str = "sell", kind: str = "limit") -> Dict[str, Any]:
    """An openOrders row as the docs show it (the live account had none open)."""
    return {"id": order_id, "clientOrderId": f"haveli-{order_id}", "symbol": symbol, "price": "107.42",
            "origQty": "0.6", "executedQty": executed, "status": status, "type": kind, "side": side,
            "createdTime": T0 + order_id, "updatedTime": T0 + order_id}


class FakeWazirx:
    """Stands in for the connector's _wazirx_request."""

    def __init__(self):
        self.trades: List[Dict[str, Any]] = []
        self.open_orders: Any = []
        self.funds: Any = [{"asset": "inr", "free": "120.5", "locked": "0.0"},
                           {"asset": "usdt", "free": "14.45", "locked": "0.7"}]
        self.errors: Dict[str, Exception] = {}
        self.calls: List[Dict[str, Any]] = []
        self.ignore_end_time = False

    async def request(self, method: str, path: str, params: Optional[Dict[str, Any]] = None,
                      is_auth_required: bool = False):
        params = dict(params or {})
        self.calls.append({"method": method, "path": path, "signed": is_auth_required, **params})
        if path in self.errors:
            raise self.errors[path]
        if path == CONSTANTS.OPEN_ORDERS_PATH_URL:
            return self.open_orders
        if path == CONSTANTS.USER_BALANCES_PATH_URL:
            return self.funds
        if path == CONSTANTS.MY_TRADES_PATH_URL:
            end = float("inf") if self.ignore_end_time else params.get("endTime", float("inf"))
            rows = [dict(row) for row in self.trades if row["symbol"] == params["symbol"]
                    and params.get("startTime", 0) <= row["time"] <= end]
            rows.sort(key=lambda row: (row["time"], row["id"]), reverse=True)  # newest first, as live
            return rows[:params.get("limit", 500)]
        raise AssertionError(f"unexpected request {method} {path}")

    def trade_calls(self, symbol: str = "usdtinr") -> List[Dict[str, Any]]:
        return [call for call in self.calls if call["path"] == CONSTANTS.MY_TRADES_PATH_URL
                and call["symbol"] == symbol]


class WazirxAccountDataTests(IsolatedAsyncioWrapperTestCase):
    level = 0

    def setUp(self):
        super().setUp()
        self.log_records: List[logging.LogRecord] = []
        self.exchange = WazirxExchange("k", "s", trading_pairs=["USDT-INR", "BTC-INR"], trading_required=False)
        self.exchange.logger().setLevel(1)
        self.exchange.logger().addHandler(self)
        self.addCleanup(self.exchange.logger().removeHandler, self)
        self.fake = FakeWazirx()
        self.exchange._wazirx_request = self.fake.request

    def handle(self, record: logging.LogRecord):
        self.log_records.append(record)

    def warnings(self) -> List[str]:
        return [record.getMessage() for record in self.log_records if record.levelname == "WARNING"]

    # ---------------------------------------------------------------------------------------- open orders

    async def test_open_orders_of_the_traded_pairs_in_hummingbot_words(self):
        self.fake.open_orders = [
            open_order(1),
            open_order(2, executed="0.2"),
            open_order(3, status="idle", symbol="btcinr", side="buy", kind="stop_limit"),
            open_order(4, symbol="ethinr"),  # a pair this connector doesn't trade
        ]

        orders = await self.exchange.get_open_orders()

        self.assertEqual([{"method": "GET", "path": CONSTANTS.OPEN_ORDERS_PATH_URL, "signed": True}],
                         self.fake.calls)  # one call, no symbol: the whole account
        self.assertEqual([("1", "USDT-INR", "open"), ("2", "USDT-INR", "partially_filled"),
                          ("3", "BTC-INR", "untriggered")],
                         [(order.exchange_order_id, order.trading_pair, order.status) for order in orders])
        first, second, third = orders
        self.assertEqual(("haveli-1", Decimal("107.42"), Decimal("0.6"), Decimal("0.0"), False, T0 + 1, OrderType.LIMIT),
                         (first.client_order_id, first.price, first.amount, first.executed_amount, first.is_buy,
                          first.time, first.order_type))
        self.assertEqual(Decimal("0.2"), second.executed_amount)
        self.assertTrue(third.is_buy)

    async def test_open_orders_errors_reach_the_caller(self):
        self.fake.errors[CONSTANTS.OPEN_ORDERS_PATH_URL] = WazirxAPIError("HTTP status is 401", status=401)
        with self.assertRaises(WazirxAPIError):
            await self.exchange.get_open_orders()

        del self.fake.errors[CONSTANTS.OPEN_ORDERS_PATH_URL]
        self.fake.open_orders = {"code": 2136, "message": "not a list"}
        with self.assertRaises(IOError):  # never "no open orders", which would close every order the monitor knows
            await self.exchange.get_open_orders()

    # ------------------------------------------------------------------------------------------- balances

    async def test_each_balance_read_replaces_the_balances(self):
        await self.exchange._update_balances()
        self.assertEqual({"INR": Decimal("120.5"), "USDT": Decimal("15.15")}, self.exchange.get_all_balances())
        self.assertEqual({"INR": Decimal("120.5"), "USDT": Decimal("14.45")}, self.exchange.available_balances)

        self.fake.funds = [{"asset": "inr", "free": "181.2", "locked": "0.0"}]  # USDT no longer listed
        await self.exchange._update_balances()
        self.assertEqual({"INR": Decimal("181.2")}, self.exchange.get_all_balances())
        self.assertEqual({"INR": Decimal("181.2")}, self.exchange.available_balances)

    async def test_a_failed_balance_read_raises_and_keeps_the_last_balances(self):
        await self.exchange._update_balances()
        before = (self.exchange.get_all_balances(), dict(self.exchange.available_balances))

        self.fake.errors[CONSTANTS.USER_BALANCES_PATH_URL] = WazirxAPIError("HTTP status is 401", status=401)
        with self.assertRaises(WazirxAPIError):
            await self.exchange._update_balances()
        del self.fake.errors[CONSTANTS.USER_BALANCES_PATH_URL]

        self.fake.funds = [{"asset": "inr", "free": "1.0", "locked": "0.0"}, {"asset": "usdt", "free": "x"}]
        with self.assertRaises(Exception):  # a row it can't read: nothing is half updated
            await self.exchange._update_balances()

        self.fake.funds = {"code": 2136, "message": "not a list"}
        with self.assertRaises(IOError):
            await self.exchange._update_balances()

        self.assertEqual(before, (self.exchange.get_all_balances(), self.exchange.available_balances))

    # ---------------------------------------------------------------------------------------------- fills

    async def test_fills_since_a_time_in_the_monitors_words(self):
        self.fake.trades = [my_trade(1, T0 - 1000), my_trade(2, T0), my_trade(3, T0 + 2000, side="buy", price="102.3")]

        fills = await self.exchange.get_account_fills(since_ms=T0)

        self.assertEqual([{"method": "GET", "path": CONSTANTS.MY_TRADES_PATH_URL, "signed": True, "symbol": symbol,
                           "startTime": T0, "limit": 1000} for symbol in ("usdtinr", "btcinr")], self.fake.calls)
        self.assertEqual(["2", "3"], [fill["trade_id"] for fill in fills])  # trade 1 is older than since_ms
        self.assertEqual({"trade_id": "2", "order_id": "5100000002", "trading_pair": "USDT-INR", "side": "SELL",
                          "price": Decimal("101.38"), "amount": Decimal("0.6"), "quote_amount": Decimal("60.828"),
                          "fee": Decimal("0.00"), "fee_asset": "INR", "tds": Decimal("0.60828"), "tds_asset": "INR",
                          "timestamp": T0}, fills[0])
        self.assertEqual(("BUY", Decimal("0.00")), (fills[1]["side"], fills[1]["tds"]))

    async def test_fills_of_several_pairs_come_back_together_oldest_first(self):
        self.fake.trades = [my_trade(1, T0 + 3000), my_trade(3, T0 + 2000),
                            my_trade(2, T0 + 1000, symbol="btcinr", price="9000000", qty="0.0001")]
        fills = await self.exchange.get_account_fills(since_ms=T0)
        self.assertEqual([("2", "BTC-INR"), ("3", "USDT-INR"), ("1", "USDT-INR")],
                         [(fill["trade_id"], fill["trading_pair"]) for fill in fills])

    async def test_more_fills_than_a_page_are_read_back_in_time_and_none_is_lost(self):
        # 2500 trades, three to a second, so the page boundaries cut through seconds.
        self.fake.trades = [my_trade(trade_id, T0 + (trade_id // 3) * 1000) for trade_id in range(2500)]

        fills = await self.exchange.get_account_fills(since_ms=T0)

        self.assertEqual([str(trade_id) for trade_id in range(2500)], [fill["trade_id"] for fill in fills])
        calls = self.fake.trade_calls()
        self.assertEqual(3, len(calls))  # 1000 + 1000 (3 of them read already) + the short last page
        self.assertNotIn("endTime", calls[0])
        # Each page ends where the one before it reached: endTime is inclusive, so that second's trades come again.
        self.assertEqual([T0 + 500 * 1000, T0 + 167 * 1000], [calls[1]["endTime"], calls[2]["endTime"]])
        self.assertEqual([], self.warnings())

    async def test_a_second_with_more_trades_than_a_page_is_stepped_past_with_a_warning(self):
        self.fake.trades = ([my_trade(trade_id, T0 + 10_000) for trade_id in range(100, 1300)]
                            + [my_trade(trade_id, T0 + trade_id * 1000) for trade_id in range(5)])

        fills = await self.exchange.get_account_fills(since_ms=T0)

        self.assertEqual(1005, len(fills))  # the second's 1000 newest trades, and the 5 before it
        self.assertEqual([T0 + 10_000, T0 + 9_999], [call.get("endTime") for call in self.fake.trade_calls()][1:3])
        self.assertEqual(1, len(self.warnings()))
        self.assertIn("more than 1000 trades of usdtinr", self.warnings()[0])

    async def test_an_end_time_that_is_ignored_stops_with_an_error_instead_of_looping(self):
        self.fake.ignore_end_time = True
        self.fake.trades = [my_trade(trade_id, T0 + trade_id * 1000) for trade_id in range(1500)]
        with self.assertRaises(IOError):
            await self.exchange.get_account_fills(since_ms=T0)
        self.assertEqual(3, len(self.fake.trade_calls()))

    async def test_fill_errors_reach_the_caller(self):
        self.fake.errors[CONSTANTS.MY_TRADES_PATH_URL] = WazirxAPIError("HTTP status is 400", status=400, code=2078)
        with self.assertRaises(WazirxAPIError):
            await self.exchange.get_account_fills(since_ms=T0)

        self.exchange._wazirx_request = self._answer_with({"code": 2136, "message": "not a list"})
        with self.assertRaises(IOError):
            await self.exchange.get_account_fills(since_ms=T0)

    def _answer_with(self, answer: Any):
        async def request(method: str, path: str, params: Optional[Dict[str, Any]] = None,
                          is_auth_required: bool = False):
            return answer
        return request

    # ---------------------------------------------------------------------------------- with the monitor

    async def test_the_account_monitor_reads_wazirx_completely(self):
        writer = RecordingWriter()
        monitor = AccountMonitor(self.exchange, "wazirx-test", writer, ["USDT-INR"])
        monitor._fills_since_ms = T0
        self.fake.open_orders = [open_order(7), open_order(8, executed="0.2")]
        self.fake.trades = [my_trade(trade_id, T0 + trade_id * 1000) for trade_id in range(1, 1201)]

        result = await monitor.update()

        self.assertEqual((True, True, True, 2, 2, 1200, ""),
                         tuple(result[key] for key in ("balances_ok", "orders_ok", "fills_ok", "assets",
                                                       "open_orders", "new_fills", "error")))
        statuses = [line.split("status=")[1].split(",")[0] for line in writer.lines if line.startswith("account_order")]
        self.assertEqual(['"open"', '"partially_filled"'], statuses)
        fill = next(line for line in writer.lines if line.startswith("account_fill") and "trade_id=1200 " in line)
        for field in ('fee_asset="INR"', "tds=0.60828", 'tds_asset="INR"', "quote_amount=60.828", "fee=0.0"):
            self.assertIn(field, fill)

        # The next read asks from a minute before the newest fill, and writes only what is new.
        self.fake.trades.append(my_trade(1201, T0 + 1200 * 1000))  # the same second as the newest fill
        self.fake.calls.clear()
        result = await monitor.update()
        self.assertEqual(1, result["new_fills"])
        self.assertEqual(T0 + 1200 * 1000 - 60_000, self.fake.trade_calls()[0]["startTime"])

        self.fake.errors[CONSTANTS.USER_BALANCES_PATH_URL] = WazirxAPIError("HTTP status is 401", status=401)
        result = await monitor.update()
        self.assertFalse(result["balances_ok"])
        self.assertIn("balances: HTTP status is 401", result["error"])


class RecordingWriter:
    def __init__(self):
        self.lines: List[str] = []

    def add(self, line: Optional[str]):
        if line:
            self.lines.append(line)
