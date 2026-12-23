"""
Proxy routing for the CoinDCX perpetual connector.

REST goes through the web assistants factory. The two streams (order book and private account stream) use
python-socketio, which opens its own connections, so each Socket.IO client gets its own aiohttp session over the
proxy instead. Without it a key bound to the proxy's IP is refused on the private stream, which then delivers no
order, position or balance updates. These tests check the wiring and the life of those sessions; nothing here
opens a connection.
"""
import asyncio
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import List, Optional
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
from aiohttp_socks import ProxyConnector

from hummingbot.connector.derivative.coindcx_perpetual import coindcx_perpetual_web_utils as web_utils
from hummingbot.connector.derivative.coindcx_perpetual.coindcx_perpetual_api_order_book_data_source import (
    CoinDCXPerpetualAPIOrderBookDataSource,
)
from hummingbot.connector.derivative.coindcx_perpetual.coindcx_perpetual_api_user_stream_data_source import (
    CoinDCXPerpetualAPIUserStreamDataSource,
)
from hummingbot.connector.derivative.coindcx_perpetual.coindcx_perpetual_derivative import CoindcxPerpetualDerivative
from hummingbot.core.web_assistant.connections.connections_factory import ConnectionsFactory
from hummingbot.core.web_assistant.connections.proxy_connections_factory import ProxyConnectionsFactory

PROXY_URL = "http://user:pass@proxy.local:3128"
_PACKAGE = "hummingbot.connector.derivative.coindcx_perpetual"
ORDER_BOOK_CLIENT = f"{_PACKAGE}.coindcx_perpetual_api_order_book_data_source.socketio.AsyncClient"
USER_STREAM_CLIENT = f"{_PACKAGE}.coindcx_perpetual_api_user_stream_data_source.socketio.AsyncClient"


def fake_client(connect_error: Optional[BaseException] = None) -> MagicMock:
    """
    A socketio.AsyncClient stand-in. Its connect raises connect_error if one is given; otherwise the connection
    ends with CancelledError, as when the connector stops.
    """
    client = MagicMock()
    client.event = MagicMock(side_effect=lambda func: func)
    client.on = MagicMock(side_effect=lambda event_type, handler=None: handler or (lambda func: func))
    client.connect = AsyncMock(side_effect=connect_error)
    client.emit = AsyncMock()
    client.wait = AsyncMock(side_effect=asyncio.CancelledError)
    client.disconnect = AsyncMock()
    client.connected = True
    return client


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


async def no_wait(delay: float):
    await asyncio.sleep(0)


class CoindcxPerpetualProxyWiringTests(IsolatedAsyncioWrapperTestCase):

    @staticmethod
    def derivative(proxy_url: str = "") -> CoindcxPerpetualDerivative:
        return CoindcxPerpetualDerivative(
            coindcx_perpetual_api_key="key",
            coindcx_perpetual_api_secret="secret",
            coindcx_perpetual_proxy_url=proxy_url,
            trading_pairs=["TRX-USDT"],
            trading_required=False,
        )

    def test_with_proxy_rest_and_both_streams_use_it(self):
        derivative = self.derivative(PROXY_URL)

        self.assertIsInstance(derivative._web_assistants_factory._connections_factory, ProxyConnectionsFactory)
        self.assertEqual(PROXY_URL, derivative._orderbook_ds._proxy_url)
        self.assertEqual(PROXY_URL, derivative._user_stream_tracker.data_source._proxy_url)

    def test_without_proxy_everything_connects_directly(self):
        derivative = self.derivative()

        self.assertIsInstance(derivative._web_assistants_factory._connections_factory, ConnectionsFactory)
        self.assertIsNone(derivative._orderbook_ds._proxy_url)
        self.assertIsNone(derivative._user_stream_tracker.data_source._proxy_url)

    def test_build_proxy_session(self):
        self.assertIsNone(web_utils.build_proxy_session(None))
        self.assertIsNone(web_utils.build_proxy_session(""))


class CoindcxPerpetualStreamProxyTests(IsolatedAsyncioWrapperTestCase):

    @staticmethod
    def order_book_source(proxy_url: Optional[str] = None) -> CoinDCXPerpetualAPIOrderBookDataSource:
        source = CoinDCXPerpetualAPIOrderBookDataSource(
            trading_pairs=["TRX-USDT"], connector=MagicMock(), api_factory=MagicMock(), proxy_url=proxy_url)
        source._sleep = no_wait
        return source

    @staticmethod
    def user_stream_source(proxy_url: Optional[str] = None) -> CoinDCXPerpetualAPIUserStreamDataSource:
        auth = MagicMock()
        auth.generate_ws_auth_payload.return_value = {"channelName": "coindcx"}
        source = CoinDCXPerpetualAPIUserStreamDataSource(
            auth=auth, trading_pairs=["TRX-USDT"], connector=MagicMock(), api_factory=MagicMock(),
            proxy_url=proxy_url)
        source._sleep = no_wait
        return source

    def assert_closed_proxy_sessions(self, recorder: ClientRecorder, count: int):
        self.assertEqual(count, len(recorder.sessions))
        self.assertEqual(count, len({id(session) for session in recorder.sessions}), "a session was reused")
        for session, connector in zip(recorder.sessions, recorder.connectors):
            self.assertIsInstance(session, aiohttp.ClientSession)
            self.assertIsInstance(connector, ProxyConnector)
            self.assertTrue(session.closed)

    async def test_order_book_stream_connects_through_the_proxy(self):
        source = self.order_book_source(PROXY_URL)
        recorder = ClientRecorder(fake_client())

        with patch(ORDER_BOOK_CLIENT, new=recorder):
            with self.assertRaises(asyncio.CancelledError):
                await source.listen_for_subscriptions()

        self.assert_closed_proxy_sessions(recorder, count=1)
        self.assertIsNone(source._http_session)

    async def test_order_book_stream_connects_directly_without_proxy(self):
        source = self.order_book_source()
        recorder = ClientRecorder(fake_client())

        with patch(ORDER_BOOK_CLIENT, new=recorder):
            with self.assertRaises(asyncio.CancelledError):
                await source.listen_for_subscriptions()

        self.assertEqual([None], recorder.sessions)

    async def test_order_book_stream_closes_the_proxy_session_when_the_client_fails_to_disconnect(self):
        source = self.order_book_source(PROXY_URL)
        client = fake_client()
        client.disconnect = AsyncMock(side_effect=RuntimeError("already gone"))
        recorder = ClientRecorder(client)

        with patch(ORDER_BOOK_CLIENT, new=recorder):
            with self.assertRaises(asyncio.CancelledError):
                await source.listen_for_subscriptions()

        self.assert_closed_proxy_sessions(recorder, count=1)
        self.assertIsNone(source._http_session)
        self.assertIsNone(source._client)

    async def test_user_stream_connects_through_the_proxy(self):
        source = self.user_stream_source(PROXY_URL)
        recorder = ClientRecorder(fake_client())

        with patch(USER_STREAM_CLIENT, new=recorder):
            with self.assertRaises(asyncio.CancelledError):
                await source.listen_for_user_stream(asyncio.Queue())

        self.assert_closed_proxy_sessions(recorder, count=1)
        self.assertIsNone(source._http_session)

    async def test_user_stream_connects_directly_without_proxy(self):
        source = self.user_stream_source()
        recorder = ClientRecorder(fake_client())

        with patch(USER_STREAM_CLIENT, new=recorder):
            with self.assertRaises(asyncio.CancelledError):
                await source.listen_for_user_stream(asyncio.Queue())

        self.assertEqual([None], recorder.sessions)

    async def test_user_stream_reconnects_with_a_new_proxy_session(self):
        # engine.io silently swaps a closed session for a direct one, so a reconnect must never reuse the old one.
        source = self.user_stream_source(PROXY_URL)
        recorder = ClientRecorder(fake_client(ConnectionError("proxy refused")),
                                  fake_client(ConnectionError("proxy reset")),
                                  fake_client())

        with patch(USER_STREAM_CLIENT, new=recorder):
            with self.assertRaises(asyncio.CancelledError):
                await source.listen_for_user_stream(asyncio.Queue())

        self.assert_closed_proxy_sessions(recorder, count=3)

    async def test_user_stream_closes_the_proxy_session_when_disconnect_is_cancelled(self):
        # After a cancelled wait(), engine.io's disconnect() raises CancelledError: the session must still close,
        # and the cancellation must not be swallowed.
        source = self.user_stream_source(PROXY_URL)
        client = fake_client()
        client.disconnect = AsyncMock(side_effect=asyncio.CancelledError)
        recorder = ClientRecorder(client)

        with patch(USER_STREAM_CLIENT, new=recorder):
            source._client = source._build_client(asyncio.Queue())
        with self.assertRaises(asyncio.CancelledError):
            await source._disconnect()

        self.assert_closed_proxy_sessions(recorder, count=1)
        self.assertIsNone(source._http_session)
        self.assertIsNone(source._client)
