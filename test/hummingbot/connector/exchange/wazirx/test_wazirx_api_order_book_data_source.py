"""
The WazirX market stream: order books from <symbol>@depth20@100ms and trades from <symbol>@trades, with REST as the
backup. Messages are in the formats WazirX sent live on 3 Dec 2026 (the depth stream's "E" in seconds, repeated while
the book doesn't change) and in its docs (trades).
"""
import asyncio
import json
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, patch

import aiohttp

from hummingbot.connector.exchange.wazirx import wazirx_constants as CONSTANTS
from hummingbot.connector.exchange.wazirx.wazirx_api_order_book_data_source import WazirxAPIOrderBookDataSource
from hummingbot.connector.exchange.wazirx.wazirx_exchange import WazirxExchange
from hummingbot.connector.test_support.network_mocking_assistant import NetworkMockingAssistant
from hummingbot.core.data_type.common import TradeType
from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
from hummingbot.core.data_type.order_book_tracker import OrderBookTracker

PAIR = "COINALPHA-HBOT"
SYMBOL = "coinalphahbot"


def depth_message(best_bid: float, symbol: str = SYMBOL, at_s: int = 1796287995) -> Dict[str, Any]:
    """A depth20 message as WazirX sent it live, cut to two levels a side."""
    return {"data": {"E": at_s, "s": symbol,
                     "a": [[f"{best_bid + 1}", "4789.78"], [f"{best_bid + 2}", "1284.94"]],
                     "b": [[f"{best_bid}", "1046.66"], [f"{best_bid - 1}", "4467.37"]]},
            "stream": f"{symbol}@depth20@100ms"}


def trades_message(*trades: Dict[str, Any], symbol: str = SYMBOL) -> Dict[str, Any]:
    return {"data": {"trades": list(trades)}, "stream": f"{symbol}@trades"}


def trade(trade_id: int, price: str, buyer_is_maker: Optional[bool] = True, at_ms: int = 1796287995000,
          side: str = "sell", symbol: str = SYMBOL) -> Dict[str, Any]:
    row = {"E": at_ms, "S": side, "a": 26946138, "b": 26946169, "p": price, "q": "15.0", "s": symbol, "t": trade_id}
    if buyer_is_maker is not None:
        row["m"] = buyer_is_maker
    return row


class FakeConnector:
    """The connector's last price read; it awaits, as REST does, so OrderBookTracker's price loop yields."""

    def __init__(self, prices: Optional[Dict[str, float]] = None):
        self.prices = prices or {}
        self.calls: List[List[str]] = []

    async def get_last_traded_prices(self, trading_pairs: List[str], domain: Optional[str] = None):
        self.calls.append(list(trading_pairs))
        await asyncio.sleep(0.05)
        return {pair: self.prices[pair] for pair in trading_pairs}


class WazirxAPIOrderBookDataSourceTests(IsolatedAsyncioWrapperTestCase):
    level = 0

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.log_records = []
        self.listening_task: Optional[asyncio.Task] = None
        self.mocking_assistant = NetworkMockingAssistant(self.local_event_loop)
        self.connector = WazirxExchange(wazirx_api_key="", wazirx_api_secret="", trading_pairs=[],
                                        trading_required=False)
        self.data_source = WazirxAPIOrderBookDataSource(trading_pairs=[PAIR], connector=self.connector,
                                                        api_factory=self.connector._web_assistants_factory)
        self.data_source.logger().setLevel(1)
        self.data_source.logger().addHandler(self)

    async def asyncTearDown(self) -> None:
        if self.listening_task is not None:
            self.listening_task.cancel()
            try:
                await self.listening_task
            except (asyncio.CancelledError, Exception):
                pass
        self.data_source.logger().removeHandler(self)
        await super().asyncTearDown()

    def handle(self, record):
        self.log_records.append(record)

    def is_logged(self, level: str, fragment: str) -> bool:
        return any(record.levelname == level and fragment in record.getMessage() for record in self.log_records)

    def use_clock(self, start: float = 1_000.0):
        self.now = start
        self.data_source._time = lambda: self.now

    def add_messages(self, ws, *messages: Any):
        for message in messages:
            self.mocking_assistant.add_websocket_aiohttp_message(
                websocket_mock=ws, message=message if isinstance(message, str) else json.dumps(message))

    # ------------------------------------------------------------------------------------------ the stream

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_subscribes_to_each_pairs_book_and_trades_in_one_message(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, {"data": {"timeout_duration": 1800}, "event": "connected"},
                          {"data": {"streams": [f"{SYMBOL}@depth20@100ms", f"{SYMBOL}@trades"]},
                           "event": "subscribed", "id": 0})

        self.listening_task = self.local_event_loop.create_task(self.data_source.listen_for_subscriptions())
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)

        sent = self.mocking_assistant.json_messages_sent_through_websocket(ws)
        self.assertEqual([{"event": "subscribe", "streams": [f"{SYMBOL}@depth20@100ms", f"{SYMBOL}@trades"]}], sent)
        self.assertEqual(CONSTANTS.WSS_URL, ws_connect_mock.call_args.args[0])
        self.assertIsNotNone(self.data_source._subscribed_at)
        self.assertTrue(self.data_source._stream_up)

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_books_and_trades_go_to_their_queues_and_control_messages_dont(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, {"data": {"timeout_duration": 1800}, "event": "pong", "id": 0},
                          depth_message(100.0), trades_message(trade(1, "100.5")),
                          depth_message(7.0, symbol="otherinr"))

        self.listening_task = self.local_event_loop.create_task(self.data_source.listen_for_subscriptions())
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)
        await asyncio.sleep(0)

        books = self.data_source._message_queue[self.data_source._snapshot_messages_queue_key]
        trades = self.data_source._message_queue[self.data_source._trade_messages_queue_key]
        self.assertEqual(1, books.qsize())  # the other market's book is dropped, with one warning
        self.assertEqual(SYMBOL, books.get_nowait()["data"]["s"])
        self.assertEqual(1, trades.qsize())
        self.assertIn(PAIR, self.data_source._book_from_stream_at)
        self.assertTrue(self.is_logged("WARNING", "Ignoring WazirX market data for otherinr"))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_an_error_event_is_logged(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, {"data": {"code": 400, "message": "Invalid request: streams must be an array"},
                               "event": "error", "id": 0})

        self.listening_task = self.local_event_loop.create_task(self.data_source.listen_for_subscriptions())
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)
        await asyncio.sleep(0)

        self.assertTrue(self.is_logged("WARNING", "The WazirX market stream reported an error"))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_reconnects_soon_after_a_subscribed_connection_closes(self, ws_connect_mock):
        first = self.mocking_assistant.create_websocket_mock()
        second = self.mocking_assistant.create_websocket_mock()
        ws_connect_mock.side_effect = [first, second]
        self.data_source.RECONNECT_AFTER_DROP_DELAY = 0.01
        self.add_messages(first, {"data": {"streams": []}, "event": "subscribed", "id": 0})
        self.mocking_assistant.add_websocket_aiohttp_message(first, "", message_type=aiohttp.WSMsgType.CLOSE)
        self.add_messages(second, {"data": {"streams": []}, "event": "subscribed", "id": 0})

        self.listening_task = self.local_event_loop.create_task(self.data_source.listen_for_subscriptions())
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(second)

        self.assertEqual(2, ws_connect_mock.call_count)
        self.assertEqual(1, len(self.mocking_assistant.json_messages_sent_through_websocket(second)))
        self.assertTrue(self.is_logged("WARNING", "The WazirX market stream stopped after"))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_a_failing_connection_is_retried_later_and_later(self, ws_connect_mock):
        ws_connect_mock.side_effect = aiohttp.ClientConnectionError("no route")
        delays = []

        async def record_sleep(delay):
            delays.append(delay)
            if len(delays) == 3:
                raise asyncio.CancelledError()

        self.data_source._sleep = record_sleep
        with self.assertRaises(asyncio.CancelledError):
            await self.data_source.listen_for_subscriptions()

        self.assertEqual([5.0, 10.0, 20.0], delays)
        self.assertTrue(self.is_logged("WARNING", "Could not connect to the WazirX market stream (no route); "
                                                  "retrying in 5 s"))

    async def test_pings_every_ping_interval(self):
        ws = AsyncMock()
        sleeps = []

        async def fake_sleep(delay):
            sleeps.append(delay)
            if len(sleeps) == 3:
                raise asyncio.CancelledError()

        self.data_source._sleep = fake_sleep
        with self.assertRaises(asyncio.CancelledError):
            await self.data_source._ping_loop(ws)

        self.assertEqual([CONSTANTS.WS_PING_INTERVAL] * 3, sleeps)
        self.assertEqual(2, ws.send.call_count)
        self.assertEqual({"event": "ping"}, ws.send.call_args.args[0].payload)

    async def test_a_silent_connection_is_dropped(self):
        self.use_clock()
        ws = AsyncMock()
        self.data_source._last_message_at = self.now

        async def tick(_):
            self.now += 1.0

        self.data_source._sleep = tick
        await self.data_source._watch_for_silence(ws)

        self.assertEqual(1000.0 + CONSTANTS.PUBLIC_STREAM_SILENCE_S, self.now)
        ws.disconnect.assert_awaited_once()
        self.assertEqual("it sent nothing for 30 s", self.data_source._ended_because)

    # ------------------------------------------------------------------------------------------ messages

    async def test_every_depth_message_is_a_snapshot_with_a_new_update_id(self):
        output = asyncio.Queue()
        await self.data_source._parse_order_book_snapshot_message(depth_message(100.0), output)
        await self.data_source._parse_order_book_snapshot_message(depth_message(100.0), output)  # sent again

        first, second = output.get_nowait(), output.get_nowait()
        self.assertEqual(OrderBookMessageType.SNAPSHOT, first.type)
        self.assertEqual(PAIR, first.trading_pair)
        self.assertEqual([100.0, 99.0], [row.price for row in first.bids])
        self.assertEqual([101.0, 102.0], [row.price for row in first.asks])
        self.assertGreater(second.update_id, first.update_id)

    async def test_a_book_read_over_rest_passes_through(self):
        output = asyncio.Queue()
        message = self.data_source._snapshot_message(PAIR, [["1", "2"]], [["3", "4"]])
        await self.data_source._parse_order_book_snapshot_message(message, output)
        self.assertIs(message, output.get_nowait())

    async def test_trades_are_passed_on_oldest_first_with_the_side_that_took(self):
        output = asyncio.Queue()
        message = trades_message(trade(12, "101.0", buyer_is_maker=False, at_ms=1796287996000),
                                 trade(11, "100.0", buyer_is_maker=True, at_ms=1796287995000),
                                 trade(13, "102.0", buyer_is_maker=None, side="buy", at_ms=1796287997000))
        await self.data_source._parse_trade_message(message, output)

        rows: List[OrderBookMessage] = [output.get_nowait() for _ in range(3)]
        self.assertEqual([11, 12, 13], [row.trade_id for row in rows])
        self.assertEqual([float(TradeType.SELL.value), float(TradeType.BUY.value), float(TradeType.BUY.value)],
                         [row.content["trade_type"] for row in rows])
        self.assertEqual(1796287995.0, rows[0].timestamp)
        self.assertEqual("100.0", rows[0].content["price"])
        self.assertEqual("15.0", rows[0].content["amount"])
        self.assertEqual(102.0, self.data_source._last_trade_prices[PAIR][0])

    # ------------------------------------------------------------------------------------------ REST

    async def test_rest_asks_for_as_many_levels_as_the_stream_sends(self):
        rest_assistant = AsyncMock()
        rest_assistant.execute_request.return_value = {"timestamp": 1796288076137, "bids": [["100", "1"]],
                                                       "asks": [["101", "1"]]}
        self.data_source._api_factory = AsyncMock()
        self.data_source._api_factory.get_rest_assistant.return_value = rest_assistant

        message = await self.data_source._order_book_snapshot(PAIR)

        kwargs = rest_assistant.execute_request.call_args.kwargs
        self.assertEqual({"symbol": SYMBOL, "limit": "20"}, kwargs["params"])
        self.assertEqual(CONSTANTS.DEPTH_PATH_URL, kwargs["throttler_limit_id"])
        self.assertEqual([100.0], [row.price for row in message.bids])

    async def test_a_rest_answer_without_a_book_raises(self):
        self.data_source._request_order_book_snapshot = AsyncMock(return_value={})
        with self.assertRaises(IOError):
            await self.data_source._order_book_snapshot(PAIR)

    async def test_the_first_book_is_retried(self):
        snapshot = {"bids": [["100", "1"]], "asks": [["101", "1"]]}
        self.data_source._request_order_book_snapshot = AsyncMock(
            side_effect=[IOError("reset"), IOError("reset"), snapshot])
        delays = []

        async def record_sleep(delay):
            delays.append(delay)

        self.data_source._sleep = record_sleep
        book = await self.data_source.get_new_order_book(PAIR)

        self.assertEqual([1.0, 2.0], delays)
        self.assertEqual(100.0, max(row.price for row in book.bid_entries()))
        self.assertTrue(self.is_logged("WARNING", f"Could not get the {PAIR} order book (attempt 1 of 5)"))

    async def test_rest_reads_a_book_every_minute_or_every_10_s_while_the_stream_doesnt_send_it(self):
        self.use_clock()
        self.data_source._book_from_rest_at[PAIR] = self.now
        self.data_source._book_from_stream_at[PAIR] = self.now
        self.now += 59
        self.data_source._book_from_stream_at[PAIR] = self.now - 5  # the stream sends it
        self.assertFalse(self.data_source._rest_read_due(PAIR))
        self.now += 1
        self.assertTrue(self.data_source._rest_read_due(PAIR))

        self.data_source._book_from_rest_at[PAIR] = self.now
        self.data_source._book_from_stream_at[PAIR] = self.now - CONSTANTS.PUBLIC_STREAM_SILENCE_S  # stale
        self.now += 9
        self.assertFalse(self.data_source._rest_read_due(PAIR))
        self.now += 1
        self.assertTrue(self.data_source._rest_read_due(PAIR))

    async def test_a_rest_book_the_stream_overtook_is_dropped(self):
        self.use_clock()
        books = self.data_source._message_queue[self.data_source._snapshot_messages_queue_key]

        async def read_while_the_stream_sends(trading_pair):
            self.now += 0.2
            self.data_source._book_from_stream_at[trading_pair] = self.now  # a stream book lands mid-read
            return {"bids": [["1", "1"]], "asks": [["2", "1"]]}

        self.data_source._request_order_book_snapshot = read_while_the_stream_sends
        self.assertEqual("skipped", await self.data_source._read_backup_snapshot(PAIR))
        self.assertTrue(books.empty())

        self.data_source._request_order_book_snapshot = AsyncMock(return_value={"bids": [], "asks": []})
        self.now += 1
        self.assertEqual("used", await self.data_source._read_backup_snapshot(PAIR))
        self.assertIsInstance(books.get_nowait(), OrderBookMessage)

    async def test_a_failing_rest_read_is_warned_about_once(self):
        self.data_source._request_order_book_snapshot = AsyncMock(side_effect=IOError("HTTP 429"))
        self.assertEqual("failed", await self.data_source._read_backup_snapshot(PAIR))
        self.assertEqual("failed", await self.data_source._read_backup_snapshot(PAIR))
        warnings = [record for record in self.log_records if record.levelname == "WARNING"]
        self.assertEqual(1, len(warnings))
        self.assertIn("HTTP 429", warnings[0].getMessage())

        self.data_source._request_order_book_snapshot = AsyncMock(return_value={"bids": [], "asks": []})
        self.assertEqual("used", await self.data_source._read_backup_snapshot(PAIR))
        self.assertTrue(self.is_logged("INFO", f"The {PAIR} order book is read over REST again."))

    # ------------------------------------------------------------------------------------------ last prices

    async def test_last_prices_come_from_the_stream_while_it_keeps_them_current(self):
        self.use_clock()
        connector = FakeConnector({PAIR: 99.0, "OTHER-INR": 5.0})
        self.data_source._connector = connector
        self.data_source._trading_pairs.append("OTHER-INR")
        self.data_source._stream_up, self.data_source._subscribed_at = True, self.now
        self.now += 1
        await self.data_source._parse_trade_message(trades_message(trade(1, "100.5")), asyncio.Queue())
        self.data_source._book_from_stream_at[PAIR] = self.now

        prices = await self.data_source.get_last_traded_prices([PAIR, "OTHER-INR"])

        self.assertEqual({PAIR: 100.5, "OTHER-INR": 5.0}, prices)
        self.assertEqual([["OTHER-INR"]], connector.calls)  # REST only for the pair the stream hasn't priced

        self.data_source._stream_up = False  # the connection dropped: a newer trade could have been missed
        self.assertEqual({PAIR: 99.0}, await self.data_source.get_last_traded_prices([PAIR]))

    async def test_a_rest_price_doesnt_replace_a_newer_stream_price(self):
        self.use_clock()
        self.data_source._remember_last_price(PAIR, "100.5", self.now)
        self.data_source._remember_last_price(PAIR, 99.0, self.now - 0.5)  # asked for before that trade came
        self.assertEqual(100.5, self.data_source._last_trade_prices[PAIR][0])

    async def test_a_failed_rest_price_read_raises(self):
        self.data_source._connector = AsyncMock()
        self.data_source._connector.get_last_traded_prices.side_effect = KeyError("no price")
        with self.assertRaises(KeyError):
            await self.data_source.get_last_traded_prices([PAIR])

    # ------------------------------------------------------------------------------------------ end to end

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_the_order_book_tracker_follows_the_stream(self, ws_connect_mock):
        """The bug this replaces: books read after start-up were dropped, so the tracker's book never moved."""
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.data_source._connector = FakeConnector({PAIR: 100.0})
        self.data_source._request_order_book_snapshot = AsyncMock(
            return_value={"bids": [["90", "1"]], "asks": [["91", "1"]]})
        tracker = OrderBookTracker(data_source=self.data_source, trading_pairs=[PAIR])
        tracker.start()
        try:
            await asyncio.wait_for(tracker.wait_ready(), timeout=5)
            book = tracker.order_books[PAIR]
            self.assertEqual(90.0, book.get_price(False))

            self.add_messages(ws, {"data": {"streams": []}, "event": "subscribed", "id": 0}, depth_message(100.0))
            await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)
            await asyncio.sleep(0.1)
            self.assertEqual(100.0, book.get_price(False))
            self.assertEqual(101.0, book.get_price(True))

            self.add_messages(ws, depth_message(105.0), trades_message(trade(7, "105.5")))
            await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)
            await asyncio.sleep(0.1)
            self.assertEqual(105.0, book.get_price(False))
            self.assertEqual(105.5, book.last_trade_price)
        finally:
            tracker.stop()
