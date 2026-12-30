"""
The WazirX account stream: a subscription to orderUpdate, ownTrade and outboundAccountPosition with an auth key from
create_auth_token, pings, a silence watchdog and reconnects. Control messages are as WazirX sent them live on
3 Dec 2026; account messages as its docs show them.
"""
import asyncio
import json
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp

from hummingbot.connector.exchange.wazirx import wazirx_constants as CONSTANTS
from hummingbot.connector.exchange.wazirx.wazirx_api_user_stream_data_source import WazirxAPIUserStreamDataSource
from hummingbot.connector.exchange.wazirx.wazirx_auth import WazirxAuth
from hummingbot.connector.exchange.wazirx.wazirx_exchange import WazirxExchange
from hummingbot.connector.test_support.network_mocking_assistant import NetworkMockingAssistant

CONNECTED = {"data": {"timeout_duration": 1800}, "event": "connected"}
SUBSCRIBED = {"data": {"streams": ["outboundAccountPosition", "orderUpdate", "ownTrade"]}, "event": "subscribed",
              "id": 0}
PONG = {"data": {"timeout_duration": 1800}, "event": "pong", "id": 0}
ORDER_UPDATE = {"data": {"E": 1631683058904, "O": 1631683058000, "S": "sell", "V": "70.0", "X": "wait",
                         "i": 26946170, "c": "my_clientorder_1", "m": True, "o": "limit", "p": "5.0", "q": "70.0",
                         "s": "wrxinr", "v": "0.0", "z": "0.0"}, "stream": "orderUpdate"}
OWN_TRADE = {"data": {"E": 1631683058000, "S": "ask", "U": "inr", "a": 114144050, "b": 114144121, "f": "0.2",
                      "m": True, "o": 26946170, "c": "my_clientorder_1", "p": "5.0", "q": "20.0", "s": "btcinr",
                      "t": 17376032, "w": "100.0"}, "stream": "ownTrade"}
BALANCES = {"data": {"B": [{"a": "wrx", "b": "2043856.426455209", "l": "3001318.98"}], "E": 1631683058909},
            "stream": "outboundAccountPosition"}


class WazirxUserStreamDataSourceTests(IsolatedAsyncioWrapperTestCase):
    level = 0

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.log_records = []
        self.listening_task: Optional[asyncio.Task] = None
        self.mocking_assistant = NetworkMockingAssistant(self.local_event_loop)
        time_provider = MagicMock()
        time_provider.time.return_value = 1000
        self.auth = WazirxAuth(api_key="TEST_API_KEY", secret_key="TEST_SECRET", time_provider=time_provider)
        self.connector = WazirxExchange(wazirx_api_key="", wazirx_api_secret="", trading_pairs=[],
                                        trading_required=False)
        self.connector._wazirx_request = AsyncMock(return_value={"auth_key": "AUTH_KEY_40_CHARS", "timeout_duration": 1800})
        self.connector._sync_after_user_stream_gap = AsyncMock()
        self.data_source = WazirxAPIUserStreamDataSource(auth=self.auth, connector=self.connector,
                                                         api_factory=self.connector._web_assistants_factory)
        self.data_source.logger().setLevel(1)
        self.data_source.logger().addHandler(self)
        self.output = asyncio.Queue()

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

    def add_messages(self, ws, *messages: Any):
        for message in messages:
            self.mocking_assistant.add_websocket_aiohttp_message(websocket_mock=ws, message=json.dumps(message))

    def start(self):
        self.listening_task = self.local_event_loop.create_task(self.data_source.listen_for_user_stream(self.output))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_subscribes_with_a_new_auth_key_and_waits_for_wazirx_to_accept(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, CONNECTED, SUBSCRIBED)

        self.start()
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)
        await asyncio.sleep(0)

        self.connector._wazirx_request.assert_awaited_once_with(
            method="POST", path=CONSTANTS.CREATE_AUTH_TOKEN_PATH_URL, is_auth_required=True)
        self.assertEqual([{"event": "subscribe", "streams": ["orderUpdate", "ownTrade", "outboundAccountPosition"],
                           "auth_key": "AUTH_KEY_40_CHARS"}],
                         self.mocking_assistant.json_messages_sent_through_websocket(ws))
        self.assertTrue(self.is_logged("INFO", "Subscribed to the WazirX account stream"))
        self.connector._sync_after_user_stream_gap.assert_awaited_once_with(reconnected=False)
        self.assertGreater(self.data_source.last_recv_time, 0)

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_only_account_messages_are_queued(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, CONNECTED, SUBSCRIBED, ORDER_UPDATE, PONG, OWN_TRADE, BALANCES,
                          {"data": {"E": 1, "s": "btcinr", "a": [], "b": []}, "stream": "btcinr@depth20@100ms"})

        self.start()
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)
        await asyncio.sleep(0)

        queued = [self.output.get_nowait() for _ in range(self.output.qsize())]
        self.assertEqual([ORDER_UPDATE, OWN_TRADE, BALANCES], queued)

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_an_account_message_before_the_acknowledgement_is_queued_first(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, CONNECTED, BALANCES, SUBSCRIBED, ORDER_UPDATE)

        self.start()
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(ws)
        await asyncio.sleep(0)

        self.assertEqual([BALANCES, ORDER_UPDATE], [self.output.get_nowait() for _ in range(self.output.qsize())])

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_a_refused_subscription_is_retried_later(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, CONNECTED, {"data": {"code": 401, "message": "Invalid request: unauthorized access"},
                                          "event": "error", "id": 0})
        delays = []

        async def record_sleep(delay):
            delays.append(delay)
            raise asyncio.CancelledError()

        self.data_source._sleep = record_sleep
        with self.assertRaises(asyncio.CancelledError):
            await self.data_source.listen_for_user_stream(self.output)

        self.assertEqual([CONSTANTS.WS_RECONNECT_DELAY], delays)
        self.assertTrue(self.is_logged("WARNING", "Could not subscribe to the WazirX account stream (WazirX refused "
                                                  "the subscription: {'code': 401"))
        self.connector._sync_after_user_stream_gap.assert_not_awaited()

    async def test_stopping_doesnt_wait_out_the_reconnect_delay(self):
        self.connector._wazirx_request.side_effect = asyncio.CancelledError()
        self.data_source._connected_websocket_assistant = AsyncMock()
        self.data_source._sleep = AsyncMock()
        with self.assertRaises(asyncio.CancelledError):
            await self.data_source.listen_for_user_stream(self.output)
        self.data_source._sleep.assert_not_awaited()

    async def test_an_answer_without_an_auth_key_names_its_fields_only(self):
        self.connector._wazirx_request.return_value = {"timeout_duration": 1800, "auth_key": 12345}
        with self.assertRaises(IOError) as error:
            await self.data_source._get_auth_key()
        self.assertIn("['auth_key', 'timeout_duration']", str(error.exception))
        self.assertNotIn("12345", str(error.exception))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_a_subscription_wazirx_doesnt_answer_times_out(self, ws_connect_mock):
        ws = ws_connect_mock.return_value = self.mocking_assistant.create_websocket_mock()
        self.add_messages(ws, CONNECTED)
        with patch.object(CONSTANTS, "WS_SUBSCRIBE_TIMEOUT", 0.05):
            with self.assertRaises(IOError) as error:
                assistant = await self.data_source._connected_websocket_assistant()
                await self.data_source._subscribe_channels(assistant)
        self.assertIn("didn't answer the subscription", str(error.exception))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_after_a_reconnect_the_connector_catches_up(self, ws_connect_mock):
        first = self.mocking_assistant.create_websocket_mock()
        second = self.mocking_assistant.create_websocket_mock()
        ws_connect_mock.side_effect = [first, second]
        self.data_source.RECONNECT_AFTER_DROP_DELAY = 0.01
        self.add_messages(first, CONNECTED, SUBSCRIBED)
        self.mocking_assistant.add_websocket_aiohttp_message(first, "", message_type=aiohttp.WSMsgType.CLOSE)
        self.add_messages(second, CONNECTED, SUBSCRIBED)

        self.start()
        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(second)
        await asyncio.sleep(0)

        self.assertEqual(2, self.connector._wazirx_request.await_count)  # a new auth key for each connection
        self.assertEqual([{"reconnected": False}, {"reconnected": True}],
                         [call.kwargs for call in self.connector._sync_after_user_stream_gap.await_args_list])
        self.assertTrue(self.is_logged("WARNING", "The WazirX account stream stopped after"))

    async def test_pings_every_ping_interval(self):
        ws = AsyncMock()
        sleeps = []

        async def fake_sleep(delay):
            sleeps.append(delay)
            if len(sleeps) == 2:
                raise asyncio.CancelledError()

        self.data_source._sleep = fake_sleep
        with self.assertRaises(asyncio.CancelledError):
            await self.data_source._ping_loop(ws)
        self.assertEqual([CONSTANTS.WS_PING_INTERVAL] * 2, sleeps)
        self.assertEqual({"event": "ping"}, ws.send.call_args.args[0].payload)

    async def test_a_silent_connection_is_dropped_after_a_minute(self):
        now = [1000.0]
        self.data_source._time = lambda: now[0]
        self.data_source._last_message_at = now[0]
        ws = AsyncMock()

        async def tick(_):
            now[0] += 1.0

        self.data_source._sleep = tick
        await self.data_source._watch_for_silence(ws)

        self.assertEqual(1000.0 + CONSTANTS.PRIVATE_STREAM_SILENCE_S, now[0])
        ws.disconnect.assert_awaited_once()
        self.assertEqual("it sent nothing for 60 s", self.data_source._ended_because)

    def test_no_connection_means_no_recent_message(self):
        self.assertEqual(0, self.data_source.last_recv_time)
