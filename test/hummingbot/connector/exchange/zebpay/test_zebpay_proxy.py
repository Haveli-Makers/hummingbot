import os
import unittest
from unittest.mock import AsyncMock, patch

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
    """Isolates the process-wide proxy state (env var and recorded connector proxy)."""

    def setUp(self):
        self._env = patch.dict(os.environ, {}, clear=False)
        self._env.start()
        os.environ.pop(CONSTANTS.PROXY_URL_ENV_VAR, None)
        self._recorded = patch.object(web_utils, "_connector_proxy_url", None)
        self._recorded.start()
        candles_module._PROXIED_CONNECTIONS.clear()

    def tearDown(self):
        candles_module._PROXIED_CONNECTIONS.clear()
        self._recorded.stop()
        self._env.stop()


class ResolveProxyUrlTests(_ProxyStateTestCase):

    def test_no_proxy_anywhere_is_direct(self):
        self.assertIsNone(web_utils.resolve_proxy_url())
        self.assertIsNone(web_utils.resolve_proxy_url(""))

    def test_explicit_wins_over_env_and_recorded(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = OTHER_PROXY
        web_utils.set_connector_proxy_url(OTHER_PROXY)
        self.assertEqual(PROXY, web_utils.resolve_proxy_url(PROXY))

    def test_env_wins_over_recorded(self):
        web_utils.set_connector_proxy_url(OTHER_PROXY)
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = f"  {PROXY}  "
        self.assertEqual(PROXY, web_utils.resolve_proxy_url())

    def test_recorded_used_as_last_resort(self):
        web_utils.set_connector_proxy_url(PROXY)
        self.assertEqual(PROXY, web_utils.resolve_proxy_url())

    def test_empty_proxy_does_not_clear_recorded(self):
        web_utils.set_connector_proxy_url(PROXY)
        web_utils.set_connector_proxy_url("")
        web_utils.set_connector_proxy_url(None)
        self.assertEqual(PROXY, web_utils._connector_proxy_url)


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

    def test_explicit_proxy_routes_rest_and_is_recorded(self):
        ex = self._make(zebpay_proxy_url=PROXY)
        self.assertIsInstance(ex._web_assistants_factory._connections_factory, ProxyConnectionsFactory)
        self.assertEqual(PROXY, web_utils._connector_proxy_url)

    def test_settingless_connector_uses_env(self):
        # hm-api data connectors and the rate/volume oracles pass empty settings.
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        ex = self._make(zebpay_proxy_url="")
        self.assertEqual(PROXY, ex._proxy_url)
        self.assertIsInstance(ex._web_assistants_factory._connections_factory, ProxyConnectionsFactory)

    def test_settingless_connector_reuses_earlier_connector_proxy(self):
        self._make(zebpay_proxy_url=PROXY)
        oracle_connector = self._make()
        self.assertEqual(PROXY, oracle_connector._proxy_url)

    def test_no_proxy_is_direct(self):
        ex = self._make()
        self.assertEqual("", ex._proxy_url)
        self.assertIsInstance(ex._web_assistants_factory._connections_factory, ConnectionsFactory)

    async def test_stop_network_closes_proxy_session(self):
        ex = self._make(zebpay_proxy_url=PROXY)
        with patch.object(ex._web_assistants_factory, "close", new=AsyncMock()) as close:
            await ex.stop_network()
        close.assert_awaited_once()

    async def test_stop_network_leaves_shared_direct_factory_open(self):
        ex = self._make()
        with patch.object(ex._web_assistants_factory, "close", new=AsyncMock()) as close:
            await ex.stop_network()
        close.assert_not_awaited()


class CandlesProxyTests(_ProxyStateTestCase):

    def test_candles_direct_without_proxy(self):
        factory = candles_module._ZebpayProxyConnections._factory()
        self.assertIsInstance(factory, ConnectionsFactory)

    async def test_candles_use_env_proxy(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        factory = candles_module._ZebpayProxyConnections._factory()
        self.assertIsInstance(factory, ProxyConnectionsFactory)
        self.assertEqual(PROXY, factory._proxy_url)

    async def test_candles_pick_up_connector_proxy_created_later(self):
        feed = ZebpaySpotCandles(trading_pair="BTC-INR", interval="1m")
        web_utils.set_connector_proxy_url(PROXY)
        factory = feed._api_factory._connections_factory._factory()
        self.assertIsInstance(factory, ProxyConnectionsFactory)

    async def test_candles_share_one_proxied_factory_per_loop(self):
        os.environ[CONSTANTS.PROXY_URL_ENV_VAR] = PROXY
        f1 = candles_module._ZebpayProxyConnections._factory()
        f2 = candles_module._ZebpayProxyConnections._factory()
        self.assertIs(f1, f2)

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


if __name__ == "__main__":
    unittest.main()
