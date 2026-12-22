"""
What WazirxExchange does with the account stream's messages: tracked orders change state, fills are read over REST
at once (before the order update that showed them is applied), balances change, messages about an order still being
created wait for its id, and listeners (the account monitor) get every message in plain words. Messages are in the
formats of WazirX's docs; the account monitor's end is the real AccountMonitor.
"""
import asyncio
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock

from hummingbot.connector.exchange.wazirx import wazirx_constants as CONSTANTS
from hummingbot.connector.exchange.wazirx.wazirx_exchange import WazirxExchange
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, TradeUpdate
from hummingbot.core.data_type.trade_fee import TokenAmount, TradeFeeBase
from hummingbot.core.event.event_listener import EventListener
from hummingbot.core.event.events import MarketEvent
from hummingbot.remote_iface.account_monitor import AccountMonitor

PAIR = "WRX-INR"
ORDER_ID = "26946170"


class OrderedEvents(EventListener):
    """The connector's events in the order they came (EventLogger.event_log lists every fill last)."""

    def __init__(self):
        super().__init__()
        self.names: List[str] = []

    def __call__(self, event):
        self.names.append(type(event).__name__)


def order_update(state: str = "wait", filled: str = "0.0", order_id: int = int(ORDER_ID),
                 side: str = "sell") -> Dict[str, Any]:
    return {"E": 1631683058904, "O": 1631683058000, "S": side, "V": "70.0", "X": state, "i": order_id,
            "c": "my_clientorder_1", "m": True, "o": "limit", "p": "5.0", "q": "70.0", "s": "wrxinr", "v": "5.0",
            "z": filled}


def own_trade(trade_id: int = 17376032, quantity: str = "20.0", order_id: int = int(ORDER_ID)) -> Dict[str, Any]:
    return {"E": 1631683058000, "S": "ask", "U": "inr", "a": 114144050, "b": 114144121, "f": "0.2", "m": True,
            "o": order_id, "c": "my_clientorder_1", "p": "5.0", "q": quantity, "s": "wrxinr", "t": trade_id,
            "w": "100.0"}


class WazirxAccountStreamTests(IsolatedAsyncioWrapperTestCase):

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.exchange = WazirxExchange("key", "secret", trading_pairs=[PAIR])
        self.events = OrderedEvents()  # kept here: the exchange holds its listeners weakly
        for event in (MarketEvent.OrderFilled, MarketEvent.OrderCancelled, MarketEvent.SellOrderCompleted,
                      MarketEvent.SellOrderCreated):
            self.exchange.add_listener(event, self.events)
        self.heard: List[tuple] = []
        self.exchange.add_account_stream_listener(lambda kind, message: self.heard.append((kind, message)))
        self.rest_fills: List[List[TradeUpdate]] = []
        self.exchange._trade_updates_from_rest = AsyncMock(side_effect=self.next_rest_fills)
        self.exchange._sleep = AsyncMock()

    async def next_rest_fills(self, order: InFlightOrder) -> List[TradeUpdate]:
        await asyncio.sleep(0.01)
        return self.rest_fills.pop(0) if self.rest_fills else []

    def track(self, exchange_order_id: Optional[str] = ORDER_ID, state: OrderState = OrderState.OPEN) -> InFlightOrder:
        self.exchange.start_tracking_order(order_id="haveli-1", exchange_order_id=exchange_order_id,
                                           trading_pair=PAIR, trade_type=TradeType.SELL, price=Decimal("5"),
                                           amount=Decimal("70"), order_type=OrderType.LIMIT)
        order = self.exchange._order_tracker.active_orders["haveli-1"]
        order.current_state = state
        return order

    def fill(self, order: InFlightOrder, trade_id: str, amount: str) -> TradeUpdate:
        fee = TradeFeeBase.new_spot_fee(fee_schema=self.exchange.trade_fee_schema(), trade_type=TradeType.SELL,
                                        flat_fees=[TokenAmount("INR", Decimal("0.2"))])
        return TradeUpdate(trade_id=trade_id, client_order_id=order.client_order_id,
                           exchange_order_id=order.exchange_order_id, trading_pair=PAIR, fill_timestamp=1631683058.0,
                           fill_price=Decimal("5"), fill_base_amount=Decimal(amount),
                           fill_quote_amount=Decimal(amount) * 5, fee=fee)

    def send(self, stream: str, data: Dict[str, Any]):
        self.exchange._process_account_stream_message(stream, data)

    async def settle(self, rounds: int = 10):
        for _ in range(rounds):
            await asyncio.sleep(0.02)

    def event_names(self) -> List[str]:
        return self.events.names

    # ------------------------------------------------------------------------------------------ listeners

    async def test_listeners_get_every_message_in_plain_words(self):
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait", filled="20.0"))
        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade())
        self.send(CONSTANTS.ACCOUNT_POSITION_STREAM, {"B": [{"a": "wrx", "b": "2043856.426455209", "l": "3001318.98"},
                                                            {"a": "inr", "b": "100", "l": "0"}], "E": 1631683058909})

        self.assertEqual(("order", {"id": ORDER_ID, "client_order_id": "my_clientorder_1", "symbol": "wrxinr",
                                    "side": "SELL", "type": "limit", "status": "partially_filled", "price": "5.0",
                                    "quantity": "70.0", "filled": "20.0", "avg_price": "5.0",
                                    "updated_at": 1631683058000}), self.heard[0])
        self.assertEqual(("trade", {"trade_id": "17376032", "order_id": ORDER_ID, "client_order_id": "my_clientorder_1",
                                    "symbol": "wrxinr", "side": "SELL", "price": "5.0", "quantity": "20.0",
                                    "quote_amount": "100.0", "fee": "0.2", "fee_asset": "INR", "maker": True,
                                    "timestamp": 1631683058000}), self.heard[1])
        self.assertEqual([("balance", {"asset": "WRX", "available": "2043856.426455209", "locked": "3001318.98"}),
                          ("balance", {"asset": "INR", "available": "100", "locked": "0"})], self.heard[2:])

    async def test_order_statuses_in_plain_words(self):
        for state, filled, expected in (("wait", "0.0", "open"), ("idle", "0.0", "untriggered"),
                                        ("done", "70.0", "filled"), ("cancel", "5.0", "cancelled")):
            self.assertEqual(expected, self.exchange._stream_order_message(order_update(state, filled))["status"])

    async def test_a_failing_listener_is_logged_and_the_others_still_hear(self):
        def broken(kind, message):
            raise ValueError("boom")

        self.exchange._account_stream_listeners.insert(0, broken)
        with self.assertLogs(level="ERROR") as logs:
            self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update())
        self.assertIn("An account stream listener failed on a order message.", logs.output[0])
        self.assertEqual(1, len(self.heard))

    async def test_after_a_reconnect_listeners_are_told_and_the_account_is_read_over_rest(self):
        self.exchange._update_balances = AsyncMock()
        self.exchange._update_order_status = AsyncMock()

        await self.exchange._sync_after_user_stream_gap(reconnected=False)  # the first subscription
        self.assertEqual([], self.heard)
        await self.exchange._sync_after_user_stream_gap(reconnected=True)
        self.assertEqual([(CONSTANTS.ACCOUNT_STREAM_RECONNECTED, {})], self.heard)
        self.assertEqual(2, self.exchange._update_balances.await_count)
        self.assertEqual(2, self.exchange._update_order_status.await_count)

    # ------------------------------------------------------------------------------------------ balances

    async def test_a_balance_message_updates_the_balances(self):
        self.send(CONSTANTS.ACCOUNT_POSITION_STREAM, {"B": [{"a": "wrx", "b": "10.5", "l": "2"}], "E": 1})
        self.assertEqual(Decimal("10.5"), self.exchange.available_balances["WRX"])
        self.assertEqual(Decimal("12.5"), self.exchange.get_all_balances()["WRX"])

    # ------------------------------------------------------------------------------------------ orders

    async def test_an_update_without_new_fills_is_applied_at_once(self):
        order = self.track(state=OrderState.PENDING_CREATE)
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait"))
        await self.settle(2)
        self.assertEqual(OrderState.OPEN, order.current_state)

        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("cancel"))
        await self.settle(2)
        self.assertEqual(OrderState.CANCELED, order.current_state)
        self.exchange._trade_updates_from_rest.assert_not_awaited()
        self.assertEqual(["SellOrderCreatedEvent", "OrderCancelledEvent"], self.event_names())

    async def test_an_own_trade_has_the_orders_fills_read_over_rest(self):
        order = self.track()
        self.rest_fills = [[self.fill(order, "17376032", "20")]]

        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade())
        await self.settle()

        self.exchange._trade_updates_from_rest.assert_awaited_once_with(order)
        self.assertEqual(Decimal("20"), order.executed_amount_base)
        self.assertEqual(["OrderFilledEvent"], self.event_names())

    async def test_a_filled_update_is_applied_after_its_fills(self):
        order = self.track()
        self.rest_fills = [[self.fill(order, "1", "50"), self.fill(order, "2", "20")]]

        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("done", filled="70.0"))
        await self.settle()

        self.assertEqual(OrderState.FILLED, order.current_state)
        self.assertEqual(["OrderFilledEvent", "OrderFilledEvent", "SellOrderCompletedEvent"], self.event_names())

    async def test_a_cancel_after_fills_is_applied_after_them_and_so_is_the_next_update(self):
        order = self.track()
        self.rest_fills = [[self.fill(order, "1", "20")]]

        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait", filled="20.0"))  # waits for its fills
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("cancel", filled="20.0"))  # waits behind it
        await self.settle()

        self.assertEqual(OrderState.CANCELED, order.current_state)
        self.assertEqual(["OrderFilledEvent", "OrderCancelledEvent"], self.event_names())
        self.assertEqual({}, self.exchange._order_update_turns)

    async def test_fills_are_read_again_until_rest_lists_what_the_stream_said(self):
        order = self.track()
        self.rest_fills = [[], [self.fill(order, "17376032", "20")]]  # REST lags the stream once

        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade())
        await self.settle()

        self.assertEqual(2, self.exchange._trade_updates_from_rest.await_count)
        self.exchange._sleep.assert_awaited_once_with(self.exchange.FILL_READ_RETRY_DELAY)
        self.assertEqual(Decimal("20"), order.executed_amount_base)

    async def test_fills_rest_never_lists_are_left_to_the_regular_check(self):
        order = self.track()
        with self.assertLogs(level="WARNING") as logs:
            self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade())
            await self.settle()
        self.assertEqual(self.exchange.FILL_READ_ATTEMPTS, self.exchange._trade_updates_from_rest.await_count)
        self.assertIn("doesn't list every fill of order haveli-1 yet (filled 0 of 20, says the stream)", logs.output[0])
        self.assertEqual(Decimal("0"), order.executed_amount_base)

    async def test_a_finished_orders_fills_rest_doesnt_list_in_time_are_taken_from_the_update(self):
        # Without this the order would complete with too little filled: a cancelled order's fills are never read again,
        # and a filled order is forgotten (CACHED_ORDER_TTL, 30 s) before the next REST check (60 s).
        for state, filled, final_event in (("done", "70.0", "SellOrderCompletedEvent"),
                                           ("cancel", "50.0", "OrderCancelledEvent")):
            with self.subTest(state=state):
                await self.asyncSetUp()
                order = self.track()
                self.rest_fills = [[self.fill(order, "1", "20")]] * self.exchange.FILL_READ_ATTEMPTS

                with self.assertLogs(level="WARNING") as logs:
                    self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update(state, filled=filled))
                    await self.settle()

                self.assertIn(f"recording the other {Decimal(filled) - 20:f}".rstrip("0").rstrip("."),
                              " ".join(logs.output))
                self.assertEqual(Decimal(filled), order.executed_amount_base)
                self.assertEqual(["OrderFilledEvent", "OrderFilledEvent", final_event], self.event_names())
                self.assertEqual(1631683058.0, order.order_fills[f"{ORDER_ID}-{filled}"].fill_timestamp)

                # REST lists the rest at last: it is the same execution, so nothing is added.
                self.rest_fills = [[self.fill(order, "1", "20"), self.fill(order, "2", str(Decimal(filled) - 20))]]
                self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(2, "50.0"))
                await self.settle()
                self.assertEqual(Decimal(filled), order.executed_amount_base)
                self.assertEqual(3, len(self.event_names()))

    async def test_a_finished_order_with_an_unreadable_price_still_finishes(self):
        order = self.track()
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, {**order_update("done", filled="70.0"), "p": "?", "v": "?"})
        await self.settle()
        self.assertEqual(OrderState.FILLED, order.current_state)
        self.assertEqual(Decimal("350"), order.executed_amount_quote)  # at the order's own price

    async def test_one_read_at_a_time_per_order_and_one_more_for_news_during_it(self):
        order = self.track()
        self.rest_fills = [[self.fill(order, "1", "20")], [self.fill(order, "1", "20"), self.fill(order, "2", "30")]]

        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(1, "20.0"))
        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(2, "30.0"))  # while the first read runs
        await self.settle()

        self.assertEqual(2, self.exchange._trade_updates_from_rest.await_count)
        self.assertEqual(Decimal("50"), order.executed_amount_base)
        self.assertEqual({}, self.exchange._fill_reads)

    async def test_news_during_a_read_whose_answer_already_lists_it_costs_no_other_read(self):
        order = self.track()
        self.rest_fills = [[self.fill(order, "1", "20"), self.fill(order, "2", "30")]]

        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(1, "20.0"))
        await asyncio.sleep(0.005)  # the read is waiting for its answer
        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(2, "30.0"))
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait", filled="50.0"))
        await self.settle()

        self.assertEqual(1, self.exchange._trade_updates_from_rest.await_count)
        self.assertEqual(Decimal("50"), order.executed_amount_base)
        self.exchange._sleep.assert_not_awaited()
        self.assertEqual(OrderState.PARTIALLY_FILLED, order.current_state)
        self.assertEqual({}, self.exchange._fill_reads)

    async def test_reads_again_for_news_dont_use_up_the_waits_for_a_lagging_trade_history(self):
        order = self.track()
        self.rest_fills = [[], [], [], [self.fill(order, "1", "20"), self.fill(order, "2", "30")]]

        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(1, "20.0"))
        await asyncio.sleep(0.005)  # the read is waiting for its answer
        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(2, "30.0"))
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait", filled="50.0"))
        await self.settle()

        # The read for the news went at once; the two waits were still there for the history to catch up.
        self.assertEqual(4, self.exchange._trade_updates_from_rest.await_count)
        self.assertEqual(2, self.exchange._sleep.await_count)
        self.assertEqual(Decimal("50"), order.executed_amount_base)
        self.assertEqual(OrderState.PARTIALLY_FILLED, order.current_state)
        self.assertEqual({}, self.exchange._fill_reads)

    async def test_float_noise_in_the_streams_amounts_is_no_missing_fill(self):
        # Live, 7 Dec 2026: an ownTrade said "q": "0.5900000000000001" of a fill REST listed as 0.59. Taken as is, the
        # fill looked short: two more reads, two waits of 1 s, a warning, and "filled" 2.4 s late.
        order = self.track()
        self.rest_fills = [[self.fill(order, "1", "70")]]

        with self.assertNoLogs(level="WARNING"):
            self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(1, "70.00000000000001"))
            self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("done", filled="70.00000000000001"))
            await self.settle()

        self.assertEqual(1, self.exchange._trade_updates_from_rest.await_count)
        self.exchange._sleep.assert_not_awaited()
        self.assertEqual(OrderState.FILLED, order.current_state)
        self.assertEqual(["OrderFilledEvent", "SellOrderCompletedEvent"], self.event_names())
        self.assertEqual({}, self.exchange._fill_reads)

    def test_stream_amounts_are_rounded_to_a_floats_precision(self):
        for sent, expected in (("0.5900000000000001", "0.59"), ("69.99999999999999", "70"), ("1246.18", "1246.18"),
                               ("0.00012345", "0.00012345"), ("12345678.12345678", "12345678.1234568"),
                               ("100", "100"), ("0", "0"), ("", "0"), (None, "0")):
            self.assertEqual(expected, str(WazirxExchange._stream_amount(sent)), sent)

    async def test_an_update_of_an_order_it_is_done_with_doesnt_reopen_it(self):
        order = self.track()
        order.current_state = OrderState.FILLED
        self.exchange._order_tracker.stop_tracking_order("haveli-1")
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait"))
        await self.settle(2)
        self.assertEqual(OrderState.FILLED, order.current_state)

    # ------------------------------------------------------------------------------------------ early messages

    async def test_messages_that_come_before_the_orders_id_are_replayed_once_it_is_known(self):
        order = self.track(exchange_order_id=None, state=OrderState.PENDING_CREATE)
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("done", filled="70.0"))
        self.send(CONSTANTS.OWN_TRADE_STREAM, own_trade(1, "70.0"))
        self.assertEqual([ORDER_ID], list(self.exchange._early_stream_messages))
        self.exchange._trade_updates_from_rest.assert_not_awaited()

        self.exchange._place_order = AsyncMock(return_value=(ORDER_ID, 1631683058.0))
        self.rest_fills = [[self.fill(order, "1", "70")]]
        exchange_order_id = await self.exchange._place_order_and_process_update(order)
        await self.settle()

        self.assertEqual(ORDER_ID, exchange_order_id)
        self.assertEqual({}, self.exchange._early_stream_messages)
        self.assertEqual(OrderState.FILLED, order.current_state)
        self.assertEqual(["SellOrderCreatedEvent", "OrderFilledEvent", "SellOrderCompletedEvent"],
                         self.event_names())
        self.assertEqual(2, len(self.heard))  # listeners heard each message once, when it came

    async def test_messages_of_unknown_orders_are_dropped_when_no_order_is_being_created(self):
        self.track()
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait", order_id=555))  # another bot's order
        self.assertEqual({}, self.exchange._early_stream_messages)

    async def test_held_messages_expire(self):
        self.track(exchange_order_id=None, state=OrderState.PENDING_CREATE)
        now = [1000.0]
        self.exchange._time = lambda: now[0]
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait", order_id=555))
        now[0] += self.exchange.EARLY_STREAM_MESSAGE_TTL + 1
        self.send(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait", order_id=556))
        self.assertEqual(["556"], list(self.exchange._early_stream_messages))

    # ------------------------------------------------------------------------------------------ the rest

    async def test_the_listener_loop_handles_each_stream_and_survives_a_bad_message(self):
        order = self.track(state=OrderState.PENDING_CREATE)
        queue = self.exchange._user_stream_tracker.user_stream
        queue.put_nowait({"stream": "orderUpdate", "data": "not a dict"})
        queue.put_nowait({"stream": "orderUpdate", "data": {"i": int(ORDER_ID), "X": "wait", "z": "bad"}})
        queue.put_nowait({"stream": "orderUpdate", "data": order_update("wait")})
        queue.put_nowait({"event": "pong"})
        task = asyncio.ensure_future(self.exchange._user_stream_event_listener())
        try:
            await self.settle(3)
        finally:
            task.cancel()
        self.assertEqual(OrderState.OPEN, order.current_state)

    async def test_a_rest_status_of_a_partly_filled_order(self):
        order = self.track()
        self.exchange._wazirx_request = AsyncMock(return_value={"id": int(ORDER_ID), "status": "wait",
                                                                "executedQty": "0.5", "updatedTime": 1631683058000})
        update = await self.exchange._request_order_status(order)
        self.assertEqual(OrderState.PARTIALLY_FILLED, update.new_state)
        self.assertEqual(1631683058.0, update.update_timestamp)

        self.exchange._wazirx_request.return_value = {"id": int(ORDER_ID), "status": "something new",
                                                      "executedQty": "0", "updatedTime": 1631683058000}
        self.assertEqual(OrderState.OPEN, (await self.exchange._request_order_status(order)).new_state)

    async def test_the_account_is_checked_over_rest_every_minute_while_the_stream_is_up(self):
        self.assertEqual(60.0, self.exchange.LONG_POLL_INTERVAL)
        self.assertEqual(5.0, self.exchange.SHORT_POLL_INTERVAL)


class WazirxStreamToAccountMonitorTests(IsolatedAsyncioWrapperTestCase):
    """The account monitor follows WazirX's stream: orders and balances as they come, fills from REST at once."""

    class Writer:
        def __init__(self):
            self.lines: List[str] = []

        def add(self, line):
            if line:
                self.lines.append(line)

        def table(self, name: str) -> List[str]:
            return [line for line in self.lines if line.startswith(name + ",")]

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.exchange = WazirxExchange("key", "secret", trading_pairs=[PAIR])
        self.exchange._initialize_trading_pair_symbols_from_exchange_info(
            [{"symbol": "wrxinr", "baseAsset": "wrx", "quoteAsset": "inr"}])
        self.writer = self.Writer()
        self.monitor = AccountMonitor(self.exchange, "wazirx-test", self.writer, [PAIR])

    async def deliver(self, stream: str, data: Dict[str, Any]):
        self.exchange._process_account_stream_message(stream, data)
        for _ in range(3):
            await asyncio.sleep(0)

    async def test_orders_and_balances_are_written_from_the_stream_and_a_trade_asks_for_rest(self):
        self.assertTrue(self.monitor.start())
        try:
            await self.deliver(CONSTANTS.ORDER_UPDATE_STREAM, order_update("wait"))
            await self.deliver(CONSTANTS.ACCOUNT_POSITION_STREAM, {"B": [{"a": "wrx", "b": "10", "l": "70"}], "E": 1})
            await self.deliver(CONSTANTS.OWN_TRADE_STREAM, own_trade())
        finally:
            self.monitor.stop()

        [order_row] = self.writer.table("account_order")
        self.assertIn("pair=WRX-INR,side=SELL", order_row)
        self.assertIn('status="open"', order_row)
        self.assertIn("created_ms=1631683058000i", order_row)  # its first update's time: it was just placed
        self.assertIn('source="stream"', order_row)
        [balance_row] = self.writer.table("account_balance")
        self.assertIn(",asset=WRX,", balance_row)
        self.assertIn(" total=80.0,available=10.0 ", balance_row)
        self.assertEqual([], self.writer.table("account_fill"))  # REST writes it, with the TDS
        self.assertTrue(self.monitor.update_due)
        self.assertEqual(3, self.monitor.stream_messages)
