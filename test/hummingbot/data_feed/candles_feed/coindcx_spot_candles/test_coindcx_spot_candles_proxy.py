"""
The CoinDCX candles feed goes through the proxy of the CoinDCX connector in the same process (coindcx_proxy_url).
CandlesFactory builds a feed from a trading pair and an interval only, so the connector records its proxy in
coindcx_web_utils and the feed looks it up for every connection. Nothing here opens a connection.
"""
import asyncio
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import List, Optional
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
from aiohttp_socks import ProxyConnector

from hummingbot.connector.exchange.coindcx import coindcx_web_utils as web_utils
from hummingbot.connector.exchange.coindcx.coindcx_exchange import CoindcxExchange
from hummingbot.core.web_assistant.connections.connections_factory import ConnectionsFactory
from hummingbot.core.web_assistant.connections.proxy_connections_factory import ProxyConnectionsFactory
from hummingbot.data_feed.candles_feed.coindcx_spot_candles import (
    coindcx_spot_candles as candles_module,
    constants as CONSTANTS,
)
from hummingbot.data_feed.candles_feed.coindcx_spot_candles.coindcx_spot_candles import CoinDCXSpotCandles

PROXY_URL = "http://user:pass@proxy.local:3128"
OTHER_PROXY_URL = "socks5://user:pass@other-proxy.local:1080"
CLIENT = "hummingbot.data_feed.candles_feed.coindcx_spot_candles.coindcx_spot_candles.socketio.AsyncClient"


class ClientRecorder:
    """
    Stands in for socketio.AsyncClient and notes the session each client was given. It also notes the session's
    connector at that moment, because aiohttp drops the connector when the session closes.
    """

    def __init__(self, *clients: MagicMock):
        self._clients = list(clients)
        self.sessions: List[Optional[aiohttp.ClientSession]] = []
        self.connectors: List[Optional[aiohttp.BaseConnector]] = []

    def __call__(self, **kwargs) -> MagicMock:
        session = kwargs["http_session"]
        self.sessions.append(session)
        self.connectors.append(None if session is None else session.connector)
        return self._clients.pop(0)


class CoinDCXCandlesProxyTests(IsolatedAsyncioWrapperTestCase):
    level = 0

    def setUp(self):
        super().setUp()
        # No CoinDCX connector with a proxy in this process yet, and none left behind for other tests.
        patcher = patch.object(web_utils, "_connector_proxy_url", None)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.feed = CoinDCXSpotCandles(trading_pair="BTC-USDT", interval="1m", max_records=150)
        self.feed._ex_trading_pair = "B-BTC_USDT"
        self.log_records = []
        self.feed.logger().setLevel(1)
        self.feed.logger().addHandler(self)

    async def asyncTearDown(self):
        # In hummingbot the shared proxied connections stay open; here the test's own are closed.
        for connections in candles_module._PROXIED_CONNECTIONS.values():
            await connections.close()
        candles_module._PROXIED_CONNECTIONS.clear()
        await super().asyncTearDown()

    def tearDown(self):
        self.feed.logger().removeHandler(self)
        super().tearDown()

    def handle(self, record):
        self.log_records.append(record)

    def logged(self, level: str, text: str) -> bool:
        return any(record.levelname == level and text in record.getMessage() for record in self.log_records)

    @staticmethod
    def connector(proxy_url: Optional[str] = None) -> CoindcxExchange:
        """A CoinDCX connector as `connect coindcx` sets it up. Without proxy_url, as the rate oracle builds one."""
        proxy = {} if proxy_url is None else {"coindcx_proxy_url": proxy_url}
        return CoindcxExchange(coindcx_api_key="key", coindcx_api_secret="secret", trading_pairs=["BTC-USDT"],
                               trading_required=False, **proxy)

    def connections(self):
        """The connections the feed's REST requests would use now."""
        return self.feed._api_factory._connections_factory._factory()

    def test_without_a_proxied_coindcx_connector_rest_connects_directly(self):
        self.connector("")  # as hummingbot builds one to list the trading pairs
        self.connector()  # as the rate oracle builds one

        self.assertIs(ConnectionsFactory(), self.connections())

    async def test_rest_goes_through_the_proxy_of_the_coindcx_connector(self):
        self.connector(PROXY_URL)

        connection = await self.feed._api_factory._connections_factory.get_rest_connection()
        ws_connection = await self.feed._api_factory._connections_factory.get_ws_connection()

        self.assertIsInstance(connection._client_session.connector, ProxyConnector)
        self.assertIs(connection._client_session, ws_connection._client_session)

    async def test_connections_left_from_a_closed_event_loop_are_dropped(self):
        closed_loop = asyncio.new_event_loop()
        closed_loop.close()
        candles_module._PROXIED_CONNECTIONS[(closed_loop, PROXY_URL)] = MagicMock()
        self.connector(PROXY_URL)

        self.connections()

        self.assertEqual([(asyncio.get_running_loop(), PROXY_URL)], list(candles_module._PROXIED_CONNECTIONS))

    async def test_a_feed_made_before_the_connector_still_uses_its_proxy(self):
        self.assertIs(ConnectionsFactory(), self.connections())

        self.connector(PROXY_URL)

        self.assertIsInstance(self.connections(), ProxyConnectionsFactory)

    async def test_a_connector_without_a_proxy_does_not_take_the_feed_off_it(self):
        self.connector(PROXY_URL)
        self.connector("")
        self.connector()

        self.assertIsInstance(self.connections(), ProxyConnectionsFactory)
        self.assertEqual(PROXY_URL, self.connections()._proxy_url)

    async def test_the_last_coindcx_connector_made_with_a_proxy_decides_it(self):
        self.connector(PROXY_URL)
        self.connector(OTHER_PROXY_URL)

        self.assertEqual(OTHER_PROXY_URL, self.connections()._proxy_url)

    async def test_feeds_share_the_proxied_connections_and_closing_one_leaves_them_open(self):
        self.connector(PROXY_URL)
        other_feed = CoinDCXSpotCandles(trading_pair="ETH-INR", interval="1m")

        connection = await self.feed._api_factory._connections_factory.get_rest_connection()
        other_connection = await other_feed._api_factory._connections_factory.get_rest_connection()
        await other_feed._api_factory.close()

        self.assertIsInstance(connection._client_session.connector, ProxyConnector)
        self.assertIs(connection._client_session, other_connection._client_session)
        self.assertFalse(connection._client_session.closed)

    def fake_client(self, connect_error: Optional[BaseException] = None) -> MagicMock:
        client = MagicMock()
        client.connect = AsyncMock(side_effect=connect_error)
        client.emit = AsyncMock()
        client.disconnect = AsyncMock()
        client.connected = True

        async def wait():  # the connection ends, and the feed is stopping
            self.feed._shutdown_event.set()
        client.wait = AsyncMock(side_effect=wait)
        return client

    async def run_socket_loop(self, *clients: MagicMock) -> ClientRecorder:
        recorder = ClientRecorder(*clients)
        self.feed._is_running = True
        with patch(CLIENT, new=recorder), patch.object(CONSTANTS, "SOCKET_RETRY_DELAY", 0.01):
            await self.feed._socket_loop()
        return recorder

    async def test_the_stream_goes_through_the_proxy_with_a_new_session_for_each_connection(self):
        # engine.io silently swaps a closed session for a direct one, so a reconnect must never reuse the old one.
        self.connector(PROXY_URL)

        recorder = await self.run_socket_loop(self.fake_client(ConnectionError("proxy refused")), self.fake_client())

        self.assertEqual(2, len(recorder.sessions))
        self.assertEqual(2, len({id(session) for session in recorder.sessions}), "a session was reused")
        for session, connector in zip(recorder.sessions, recorder.connectors):
            self.assertIsInstance(connector, ProxyConnector)
            self.assertTrue(session.closed)
        self.assertTrue(self.logged(
            "INFO", "CoinDCX candles stream joined B-BTC_USDT_1m through the CoinDCX connector's proxy."))

    async def test_the_stream_connects_directly_without_a_proxied_coindcx_connector(self):
        self.connector("")

        recorder = await self.run_socket_loop(self.fake_client())

        self.assertEqual([None], recorder.sessions)
        self.assertTrue(self.logged("INFO", "CoinDCX candles stream joined B-BTC_USDT_1m."))

    async def test_the_proxy_session_is_closed_even_when_the_client_fails_to_disconnect(self):
        self.connector(PROXY_URL)
        client = self.fake_client()
        client.disconnect = AsyncMock(side_effect=RuntimeError("already gone"))

        recorder = await self.run_socket_loop(client)

        self.assertTrue(recorder.sessions[0].closed)

    async def test_stopping_the_feed_closes_the_stream_proxy_session(self):
        self.connector(PROXY_URL)
        client = self.fake_client()
        # As engine.io does: wait() and disconnect() both wait for its read loop, so stopping the feed (which cancels
        # the read loop through wait()) makes disconnect() raise CancelledError.
        read_loop = asyncio.get_running_loop().create_future()

        async def wait_for_the_read_loop():
            await read_loop
        client.wait = AsyncMock(side_effect=wait_for_the_read_loop)
        client.disconnect = AsyncMock(side_effect=wait_for_the_read_loop)
        recorder = ClientRecorder(client)
        self.feed._is_running = True

        with patch(CLIENT, new=recorder):
            self.feed._socket_task = asyncio.create_task(self.feed._socket_loop())
            for _ in range(100):
                if client.wait.await_count:
                    break
                await asyncio.sleep(0)
            await self.feed.stop_network()

        client.wait.assert_awaited_once()
        client.disconnect.assert_awaited_once()
        self.assertTrue(read_loop.cancelled())
        self.assertTrue(recorder.sessions[0].closed)
        self.assertTrue(self.feed._socket_task is None)

    async def test_the_polling_log_says_when_rest_goes_through_the_proxy(self):
        self.connector(PROXY_URL)
        self.feed._is_running = True
        self.feed._initialize_candles = AsyncMock(side_effect=lambda: self.feed._shutdown_event.set())

        await self.feed._polling_loop()

        self.assertTrue(self.logged(
            "INFO", "Starting CoinDCX candles polling for BTC-USDT [1m] through the CoinDCX connector's proxy"))
