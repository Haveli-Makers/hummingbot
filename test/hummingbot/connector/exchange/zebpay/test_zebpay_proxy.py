import asyncio
import os
import unittest
import warnings
from unittest.mock import AsyncMock, patch

import aiohttp
from python_socks import ProxyConnectionError, ProxyError, ProxyTimeoutError

from hummingbot.connector.exchange.zebpay import zebpay_constants as CONSTANTS, zebpay_web_utils as web_utils
from hummingbot.connector.exchange.zebpay.zebpay_exchange import ZebpayExchange
from hummingbot.connector.exchange.zebpay.zebpay_utils import ZebpayConfigMap
from hummingbot.core.web_assistant.connections.connections_factory import ConnectionsFactory
from hummingbot.core.web_assistant.connections.proxy_connections_factory import ProxyConnectionsFactory
from hummingbot.data_feed.candles_feed.zebpay_spot_candles import zebpay_spot_candles as candles_module
from hummingbot.data_feed.candles_feed.zebpay_spot_candles.zebpay_spot_candles import ZebpaySpotCandles

PROXY = "http://user:pass@10.0.0.1:3128"
OTHER_PROXY = "http://user:pass@10.0.0.2:3128"


class _ProxyStateTestCase(unittest.IsolatedAsyncioTestCase):
    """Isolates the process-wide proxy state (the env var and the candles factory cache)."""

    def setUp(self):
        self._env = patch.dict(os.environ, {}, clear=False)
        self._env.start()
        os.environ.pop(CONSTANTS.PROXY_URL_ENV_VAR, None)
        candles_module._PROXIED_CONNECTIONS.clear()
        candles_module._PROXIED_USERS.clear()

    def tearDown(self):
        candles_module._PROXIED_CONNECTIONS.clear()
        candles_module._PROXIED_USERS.clear()
        self._env.stop()


class ResolveProxyUrlTests(_ProxyStateTestCase):

    def test_no_proxy_anywhere_is_direct(self):
        self.assertIsNone(web_utils.resolve_proxy_url())
        self.assertIsNone(web_utils.resolve_proxy_url(""))

    def test_explicit_wins_over_env(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = OTHER_PROXY
        self.assertEqual(PROXY, web_utils.resolve_proxy_url(PROXY))

    def test_env_is_stripped(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = f"  {PROXY}  "
        self.assertEqual(PROXY, web_utils.resolve_proxy_url())

    def test_no_process_wide_recorded_proxy(self):
        self.assertFalse(hasattr(web_utils, "set_connector_proxy_url"))
        self.assertFalse(hasattr(web_utils, "_connector_proxy_url"))


class BuildApiFactoryTests(_ProxyStateTestCase):

    def test_build_api_factory_with_proxy(self):
        factory = web_utils.build_api_factory(proxy_url=PROXY)
        self.assertIsInstance(factory._connections_factory, ProxyConnectionsFactory)
        self.assertEqual(PROXY, factory._connections_factory._proxy_url)

    def test_build_api_factory_without_proxy_is_direct(self):
        factory = web_utils.build_api_factory()
        self.assertIsInstance(factory._connections_factory, ConnectionsFactory)

    def test_factory_without_time_sync_follows_env(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        factory = web_utils.build_api_factory_without_time_synchronizer_pre_processor(web_utils.create_throttler())
        self.assertIsInstance(factory._connections_factory, ProxyConnectionsFactory)


class ExchangeProxyTests(_ProxyStateTestCase):

    def _make(self, **kwargs):
        return ZebpayExchange(zebpay_api_key="k", zebpay_api_secret="s",
                              trading_pairs=[], trading_required=False, **kwargs)

    def test_config_field_is_optional_connect_key(self):
        field = ZebpayConfigMap.model_fields["zebpay_proxy_url"]
        self.assertTrue(field.json_schema_extra["is_connect_key"])
        self.assertEqual("", field.default.get_secret_value())

    def test_explicit_proxy_routes_rest(self):
        ex = self._make(zebpay_proxy_url=PROXY)
        self.assertIsInstance(ex._web_assistants_factory._connections_factory, ProxyConnectionsFactory)
        self.assertEqual(PROXY, ex._web_assistants_factory._connections_factory._proxy_url)

    def test_settingless_connector_uses_env(self):
        # hm-api data connectors and the rate/volume oracles pass empty settings.
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        ex = self._make(zebpay_proxy_url="")
        self.assertEqual(PROXY, ex._proxy_url)
        self.assertIsInstance(ex._web_assistants_factory._connections_factory, ProxyConnectionsFactory)

    def test_proxy_does_not_leak_to_later_direct_connector(self):
        # A proxied account must not make a later settingless connector use its proxy.
        self._make(zebpay_proxy_url=PROXY)
        later = self._make()
        self.assertEqual("", later._proxy_url)
        self.assertIsInstance(later._web_assistants_factory._connections_factory, ConnectionsFactory)

    def test_each_connector_keeps_its_own_proxy(self):
        a = self._make(zebpay_proxy_url=PROXY)
        b = self._make(zebpay_proxy_url=OTHER_PROXY)
        self.assertEqual(PROXY, a._web_assistants_factory._connections_factory._proxy_url)
        self.assertEqual(OTHER_PROXY, b._web_assistants_factory._connections_factory._proxy_url)

    def test_no_proxy_is_direct(self):
        ex = self._make()
        self.assertEqual("", ex._proxy_url)
        self.assertIsInstance(ex._web_assistants_factory._connections_factory, ConnectionsFactory)

    async def test_stop_network_closes_proxy_session(self):
        ex = self._make(zebpay_proxy_url=PROXY)
        with patch.object(ex._web_assistants_factory, "close", new=AsyncMock()) as close:
            await ex.stop_network()
        close.assert_awaited_once()

    async def test_proxy_session_is_recreated_after_stop_network(self):
        ex = self._make(zebpay_proxy_url=PROXY)
        connections = ex._web_assistants_factory._connections_factory
        first = await connections._get_shared_client()

        await ex.stop_network()
        self.assertTrue(first.closed)

        rest = await ex._web_assistants_factory.get_rest_assistant()
        second = rest._connection._client_session
        try:
            self.assertIsNot(first, second)
            self.assertFalse(second.closed)
        finally:
            await connections.close()

    async def test_stop_network_logs_close_failure_at_warning(self):
        ex = self._make(zebpay_proxy_url=PROXY)
        with patch.object(ex._web_assistants_factory, "close", new=AsyncMock(side_effect=RuntimeError("boom"))):
            with self.assertLogs(level="WARNING") as logs:
                await ex.stop_network()
        self.assertTrue(any("Error closing the Zebpay proxy" in m for m in logs.output))

    async def test_stop_network_leaves_shared_direct_factory_open(self):
        ex = self._make()
        with patch.object(ex._web_assistants_factory, "close", new=AsyncMock()) as close:
            await ex.stop_network()
        close.assert_not_awaited()


class CandlesProxyTests(_ProxyStateTestCase):

    def test_candles_direct_without_proxy(self):
        factory = candles_module._ZebpayProxyConnections()._factory()
        self.assertIsInstance(factory, ConnectionsFactory)

    async def test_candles_use_env_proxy(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        factory = candles_module._ZebpayProxyConnections()._factory()
        self.assertIsInstance(factory, ProxyConnectionsFactory)
        self.assertEqual(PROXY, factory._proxy_url)

    async def test_candles_ignore_a_connectors_own_proxy(self):
        ZebpayExchange(zebpay_api_key="k", zebpay_api_secret="s", trading_pairs=[],
                       trading_required=False, zebpay_proxy_url=PROXY)
        feed = ZebpaySpotCandles(trading_pair="BTC-INR", interval="1m")
        factory = feed._api_factory._connections_factory._factory()
        self.assertIsInstance(factory, ConnectionsFactory)

    async def test_candles_share_one_proxied_factory_per_loop(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        f1 = candles_module._ZebpayProxyConnections()._factory()
        f2 = candles_module._ZebpayProxyConnections()._factory()
        self.assertIs(f1, f2)

    async def test_shared_proxy_session_closes_with_its_last_feed(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        a, b = candles_module._ZebpayProxyConnections(), candles_module._ZebpayProxyConnections()
        await a.get_rest_connection()
        await b.get_rest_connection()
        session = candles_module._PROXIED_CONNECTIONS[(asyncio.get_running_loop(), PROXY)]._shared_client

        await a.close()
        self.assertFalse(session.closed)  # b still uses it
        await b.close()
        self.assertTrue(session.closed)
        self.assertEqual({}, candles_module._PROXIED_CONNECTIONS)
        self.assertEqual({}, candles_module._PROXIED_USERS)

    async def test_feed_restart_gets_a_fresh_session(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        feed = ZebpaySpotCandles(trading_pair="BTC-INR", interval="1m")
        conns = feed._api_factory._connections_factory
        first = (await conns.get_rest_connection())._client_session
        await feed.stop_network()
        self.assertTrue(first.closed)
        second = (await conns.get_rest_connection())._client_session
        try:
            self.assertFalse(second.closed)
        finally:
            await candles_module.close_proxied_connections()
        self.assertTrue(second.closed)

    async def test_shutdown_hook_closes_sessions_still_in_use(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        conns = candles_module._ZebpayProxyConnections()
        session = (await conns.get_rest_connection())._client_session
        await candles_module.close_proxied_connections()
        self.assertTrue(session.closed)
        self.assertEqual({}, candles_module._PROXIED_CONNECTIONS)

    def test_dead_loop_sessions_are_released_when_pruned(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        loop = asyncio.new_event_loop()

        async def open_session():
            return (await candles_module._ZebpayProxyConnections().get_rest_connection())._client_session

        session = loop.run_until_complete(open_session())
        loop.close()
        self.assertFalse(session.closed)

        with warnings.catch_warnings():
            warnings.simplefilter("error")  # no "coroutine never awaited" etc.
            candles_module._prune_dead_loops()
        self.assertTrue(session.closed)
        self.assertEqual({}, candles_module._PROXIED_CONNECTIONS)
        self.assertEqual({}, candles_module._PROXIED_USERS)

    async def test_fetch_candles_retries_connection_reset(self):
        feed = ZebpaySpotCandles(trading_pair="BTC-INR", interval="1m")
        feed._sleep = AsyncMock()
        base_fetch = AsyncMock(side_effect=[ConnectionResetError("reset by proxy"), "ok"])
        with patch("hummingbot.data_feed.candles_feed.candles_base.CandlesBase.fetch_candles", base_fetch):
            result = await feed.fetch_candles(end_time=1_800_000_000)
        self.assertEqual("ok", result)
        self.assertEqual(2, base_fetch.await_count)

    async def test_fetch_candles_gives_up_after_retries(self):
        feed = ZebpaySpotCandles(trading_pair="BTC-INR", interval="1m")
        feed._sleep = AsyncMock()
        base_fetch = AsyncMock(side_effect=ConnectionResetError("reset by proxy"))
        with patch("hummingbot.data_feed.candles_feed.candles_base.CandlesBase.fetch_candles", base_fetch):
            with self.assertRaises(ConnectionResetError):
                await feed.fetch_candles(end_time=1_800_000_000)

    async def test_fetch_candles_retries_proxy_and_client_errors(self):
        errors = [
            ProxyError("proxy refused"),
            ProxyConnectionError("proxy unreachable"),
            ProxyTimeoutError("proxy timed out"),
            aiohttp.ClientPayloadError("truncated body"),
            aiohttp.ServerDisconnectedError(),
        ]
        for error in errors:
            with self.subTest(error=type(error).__name__):
                feed = ZebpaySpotCandles(trading_pair="BTC-INR", interval="1m")
                feed._sleep = AsyncMock()
                base_fetch = AsyncMock(side_effect=[error, "ok"])
                with patch("hummingbot.data_feed.candles_feed.candles_base.CandlesBase.fetch_candles", base_fetch):
                    self.assertEqual("ok", await feed.fetch_candles(end_time=1_800_000_000))
                self.assertEqual(2, base_fetch.await_count)

    async def test_fetch_candles_does_not_retry_programming_errors(self):
        feed = ZebpaySpotCandles(trading_pair="BTC-INR", interval="1m")
        feed._sleep = AsyncMock()
        base_fetch = AsyncMock(side_effect=ValueError("bad payload"))
        with patch("hummingbot.data_feed.candles_feed.candles_base.CandlesBase.fetch_candles", base_fetch):
            with self.assertRaises(ValueError):
                await feed.fetch_candles(end_time=1_800_000_000)
        self.assertEqual(1, base_fetch.await_count)

    def test_retry_delay_is_jittered_and_grows(self):
        for attempt in range(3):
            base = candles_module.CONSTANTS.RETRY_BASE_DELAY * (attempt + 1)
            delays = {ZebpaySpotCandles._retry_delay(attempt) for _ in range(50)}
            self.assertGreater(len(delays), 1)
            self.assertTrue(all(0.5 * base <= d <= 1.5 * base for d in delays))


if __name__ == "__main__":
    unittest.main()
