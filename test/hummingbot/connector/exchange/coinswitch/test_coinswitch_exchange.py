import asyncio
import json
import re
import time
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from unittest.mock import AsyncMock, patch

from aioresponses import aioresponses
from bidict import bidict

from hummingbot.connector.exchange.coinswitch import (
    coinswitch_constants as CONSTANTS,
    coinswitch_web_utils as web_utils,
)
from hummingbot.connector.exchange.coinswitch.coinswitch_exchange import CoinswitchExchange
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState
from hummingbot.core.data_type.trade_fee import DeductedFromReturnsTradeFee

_VALID_SECRET = "aa" * 32


def _make_exchange(**kwargs) -> CoinswitchExchange:
    defaults = dict(
        coinswitch_api_key="test_api_key",
        coinswitch_api_secret=_VALID_SECRET,
        trading_pairs=["BTC-INR"],
        trading_required=False,
    )
    defaults.update(kwargs)
    return CoinswitchExchange(**defaults)


class CoinswitchExchangePropertiesTests(IsolatedAsyncioWrapperTestCase):
    """Tests for exchange connector properties and static helpers."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.exchange = _make_exchange()

    def test_name(self):
        self.assertEqual("coinswitch", self.exchange.name)

    def test_client_order_id_prefix(self):
        self.assertEqual("x-CS", self.exchange.client_order_id_prefix)

    def test_client_order_id_max_length(self):
        self.assertEqual(CONSTANTS.MAX_ORDER_ID_LEN, self.exchange.client_order_id_max_length)

    def test_supported_order_types_include_limit(self):
        types = self.exchange.supported_order_types()
        self.assertIn(OrderType.LIMIT, types)
        self.assertIn(OrderType.LIMIT_MAKER, types)

    def test_is_cancel_request_synchronous(self):
        self.assertTrue(self.exchange.is_cancel_request_in_exchange_synchronous)

    def test_trading_rules_request_path(self):
        self.assertEqual(CONSTANTS.TRADE_INFO_PATH_URL, self.exchange.trading_rules_request_path)

    def test_trading_pairs_request_path(self):
        self.assertEqual(CONSTANTS.ACTIVE_COINS_PATH_URL, self.exchange.trading_pairs_request_path)

    def test_check_network_request_path(self):
        self.assertEqual(CONSTANTS.PING_PATH_URL, self.exchange.check_network_request_path)

    def test_coinswitch_order_type_always_limit(self):
        self.assertEqual(CONSTANTS.ORDER_TYPE_LIMIT, CoinswitchExchange.coinswitch_order_type(OrderType.LIMIT))
        self.assertEqual(CONSTANTS.ORDER_TYPE_LIMIT, CoinswitchExchange.coinswitch_order_type(OrderType.LIMIT_MAKER))

    def test_to_hb_order_type_is_limit(self):
        self.assertEqual(OrderType.LIMIT, CoinswitchExchange.to_hb_order_type("limit"))

    def test_domain_stored(self):
        ex = _make_exchange(domain="com")
        self.assertEqual("com", ex.domain)

    def test_exchange_attribute_stored(self):
        ex = _make_exchange(exchange="coinswitchx")
        self.assertEqual("coinswitchx", ex._exchange)


class CoinswitchExchangeTradingRulesTests(IsolatedAsyncioWrapperTestCase):
    """Tests for _format_trading_rules and _initialize_trading_pair_symbols_from_exchange_info."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.exchange = _make_exchange()

    def _trade_info_response(self, **overrides):
        base = {
            "data": {
                "coinswitchx": {
                    "BTC/INR": {
                        "precision": {"base": 6, "quote": 2, "limit": 0},
                        "quote": {"min": "150", "max": "2500000"},
                    },
                    "ETH/INR": {
                        "precision": {"base": 4, "quote": 2, "limit": 0},
                        "quote": {"min": "100", "max": "1000000"},
                    },
                }
            }
        }
        base.update(overrides)
        return base

    async def test_format_trading_rules_returns_correct_count(self):
        rules = await self.exchange._format_trading_rules(self._trade_info_response())
        self.assertEqual(2, len(rules))

    async def test_format_trading_rules_btc_inr_step_size(self):
        rules = await self.exchange._format_trading_rules(self._trade_info_response())
        btc = next(r for r in rules if r.trading_pair == "BTC-INR")
        self.assertEqual(Decimal("1E-6"), btc.min_order_size)
        self.assertEqual(Decimal("1E-6"), btc.min_base_amount_increment)

    async def test_format_trading_rules_btc_inr_tick_size(self):
        rules = await self.exchange._format_trading_rules(self._trade_info_response())
        btc = next(r for r in rules if r.trading_pair == "BTC-INR")
        self.assertEqual(Decimal("0.01"), btc.min_price_increment)

    async def test_format_trading_rules_btc_inr_min_notional(self):
        rules = await self.exchange._format_trading_rules(self._trade_info_response())
        btc = next(r for r in rules if r.trading_pair == "BTC-INR")
        self.assertEqual(Decimal("150"), btc.min_notional_size)

    async def test_format_trading_rules_skips_symbol_without_separator(self):
        data = {
            "data": {
                "coinswitchx": {
                    "BTCINR": {
                        "precision": {"base": 6, "quote": 2},
                        "quote": {"min": "10"},
                    }
                }
            }
        }
        rules = await self.exchange._format_trading_rules(data)
        self.assertEqual(0, len(rules))

    async def test_format_trading_rules_empty_exchange_data(self):
        rules = await self.exchange._format_trading_rules({"data": {}})
        self.assertEqual(0, len(rules))

    def test_initialize_trading_pair_symbols_from_ticker_data(self):
        ticker_response = {
            "data": {
                "BTC/INR": {"lastPrice": "5000000"},
                "ETH/INR": {"lastPrice": "200000"},
                "USDT-INR": {"lastPrice": "85"},    # hyphen-separated variant
            }
        }
        self.exchange._initialize_trading_pair_symbols_from_exchange_info(ticker_response)
        self.assertTrue(self.exchange.trading_pair_symbol_map_ready())
        # Access via _set_trading_pair_symbol_map stored value through the public async method
        loop = asyncio.get_event_loop()
        symbol_map = loop.run_until_complete(self.exchange.trading_pair_symbol_map())
        self.assertIn("BTC/INR", symbol_map)
        self.assertEqual("BTC-INR", symbol_map["BTC/INR"])
        self.assertIn("ETH/INR", symbol_map)
        self.assertIn("USDT-INR", symbol_map)

    def test_initialize_trading_pair_symbols_skips_no_separator(self):
        self.exchange._initialize_trading_pair_symbols_from_exchange_info({"data": {"BTCINR": {}}})
        self.assertFalse(self.exchange.trading_pair_symbol_map_ready())


class CoinswitchExchangeAPITests(IsolatedAsyncioWrapperTestCase):
    """Tests for HTTP-backed exchange methods using aioresponses."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.base_asset = "BTC"
        cls.quote_asset = "INR"
        cls.trading_pair = "BTC-INR"
        cls.exchange_symbol = "BTC/INR"

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.exchange = _make_exchange(trading_pairs=[self.trading_pair])
        self.exchange._time_synchronizer.add_time_offset_ms_sample(0.0)
        self.exchange._set_trading_pair_symbol_map(bidict({self.exchange_symbol: self.trading_pair}))

    def _url(self, path):
        return web_utils.public_rest_url(path)

    def _regex(self, path):
        return re.compile(rf"^{re.escape(self._url(path))}")

    @aioresponses()
    async def test_make_trading_pairs_request(self, mock_api):
        resp = {"data": {self.exchange_symbol: {"lastPrice": "5000000"}}}
        mock_api.get(self._regex(CONSTANTS.TICKER_ALL_PATH_URL), body=json.dumps(resp))

        result = await self.exchange._make_trading_pairs_request()

        self.assertIn("data", result)
        self.assertIn(self.exchange_symbol, result["data"])

    @aioresponses()
    async def test_make_trading_rules_request(self, mock_api):
        resp = {
            "data": {
                "coinswitchx": {
                    self.exchange_symbol: {
                        "precision": {"base": 6, "quote": 2},
                        "quote": {"min": "150"},
                    }
                }
            }
        }
        mock_api.get(self._regex(CONSTANTS.TRADE_INFO_PATH_URL), body=json.dumps(resp))

        result = await self.exchange._make_trading_rules_request()

        self.assertIn("data", result)

    @aioresponses()
    async def test_get_all_pairs_prices_returns_data(self, mock_api):
        resp = {"data": {self.exchange_symbol: {"lastPrice": "5000000"}}}
        mock_api.get(self._regex(CONSTANTS.TICKER_ALL_PATH_URL), body=json.dumps(resp))

        result = await self.exchange.get_all_pairs_prices()

        self.assertIn("data", result)

    @aioresponses()
    async def test_get_all_24h_volume_tickers_no_filter_returns_all(self, mock_api):
        resp = {
            "data": {
                "BTC/INR": {"lastPrice": "5000000", "volume": "10"},
                "ETH/INR": {"lastPrice": "200000", "volume": "50"},
            }
        }
        mock_api.get(self._regex(CONSTANTS.TICKER_ALL_PATH_URL), body=json.dumps(resp))

        result = await self.exchange.get_all_24h_volume_tickers()

        self.assertEqual(2, len(result))

    @aioresponses()
    async def test_get_all_24h_volume_tickers_with_filter(self, mock_api):
        resp = {
            "data": {
                "BTC/INR": {"lastPrice": "5000000", "volume": "10"},
                "ETH/INR": {"lastPrice": "200000", "volume": "50"},
            }
        }
        mock_api.get(self._regex(CONSTANTS.TICKER_ALL_PATH_URL), body=json.dumps(resp))

        result = await self.exchange.get_all_24h_volume_tickers(trading_pairs=["BTC-INR"])

        self.assertEqual(1, len(result))
        self.assertEqual("BTC/INR", result[0]["symbol"])

    @aioresponses()
    async def test_get_all_24h_volume_tickers_filter_case_insensitive(self, mock_api):
        resp = {"data": {"BTC/INR": {"lastPrice": "5000000"}}}
        mock_api.get(self._regex(CONSTANTS.TICKER_ALL_PATH_URL), body=json.dumps(resp))

        result = await self.exchange.get_all_24h_volume_tickers(trading_pairs=["btc-inr"])

        self.assertEqual(1, len(result))

    @aioresponses()
    async def test_get_all_24h_volume_tickers_empty_response(self, mock_api):
        mock_api.get(self._regex(CONSTANTS.TICKER_ALL_PATH_URL), body=json.dumps({}))

        result = await self.exchange.get_all_24h_volume_tickers()

        self.assertEqual([], result)

    @aioresponses()
    async def test_update_balances_list_format(self, mock_api):
        resp = {
            "data": [
                {"currency": "BTC", "main_balance": "1.5", "blocked_balance_order": "0.5"},
                {"currency": "INR", "main_balance": "100000", "blocked_balance_order": "0"},
            ]
        }
        mock_api.get(self._regex(CONSTANTS.GET_PORTFOLIO_PATH_URL), body=json.dumps(resp))

        await self.exchange._update_balances()

        self.assertEqual(Decimal("2.0"), self.exchange._account_balances["BTC"])
        self.assertEqual(Decimal("1.5"), self.exchange._account_available_balances["BTC"])
        self.assertEqual(Decimal("100000"), self.exchange._account_balances["INR"])

    @aioresponses()
    async def test_update_balances_dict_format(self, mock_api):
        """Portfolio endpoint may return a dict instead of a list."""
        resp = {
            "data": {
                "BTC": {"main_balance": "2.0", "blocked_balance_order": "0.5"},
            }
        }
        mock_api.get(self._regex(CONSTANTS.GET_PORTFOLIO_PATH_URL), body=json.dumps(resp))

        await self.exchange._update_balances()

        self.assertIn("BTC", self.exchange._account_balances)

    @aioresponses()
    async def test_update_balances_removes_stale_assets(self, mock_api):
        self.exchange._account_balances["XRP"] = Decimal("100")
        self.exchange._account_available_balances["XRP"] = Decimal("100")

        resp = {"data": [{"currency": "BTC", "main_balance": "1.0", "blocked_balance_order": "0"}]}
        mock_api.get(self._regex(CONSTANTS.GET_PORTFOLIO_PATH_URL), body=json.dumps(resp))

        await self.exchange._update_balances()

        self.assertNotIn("XRP", self.exchange._account_balances)

    @aioresponses()
    async def test_place_order_buy(self, mock_api):
        resp = {"data": {"order_id": "ex_order_456", "created_time": 1640000000000}}
        mock_api.post(self._regex(CONSTANTS.CREATE_ORDER_PATH_URL), body=json.dumps(resp))

        exchange_id, timestamp = await self.exchange._place_order(
            order_id="x-CS-test001",
            trading_pair=self.trading_pair,
            amount=Decimal("0.001"),
            trade_type=TradeType.BUY,
            order_type=OrderType.LIMIT,
            price=Decimal("5000000"),
        )

        self.assertEqual("ex_order_456", exchange_id)
        self.assertEqual(1640000000.0, timestamp)

    @aioresponses()
    async def test_place_order_sell(self, mock_api):
        resp = {"data": {"order_id": "ex_order_789", "created_time": 1640000001000}}
        mock_api.post(self._regex(CONSTANTS.CREATE_ORDER_PATH_URL), body=json.dumps(resp))

        exchange_id, timestamp = await self.exchange._place_order(
            order_id="x-CS-test002",
            trading_pair=self.trading_pair,
            amount=Decimal("0.001"),
            trade_type=TradeType.SELL,
            order_type=OrderType.LIMIT,
            price=Decimal("5000000"),
        )

        self.assertEqual("ex_order_789", exchange_id)

    @aioresponses()
    async def test_place_order_zero_created_time_uses_sync_time(self, mock_api):
        resp = {"data": {"order_id": "ex_order_000", "created_time": 0}}
        mock_api.post(self._regex(CONSTANTS.CREATE_ORDER_PATH_URL), body=json.dumps(resp))

        _, timestamp = await self.exchange._place_order(
            order_id="x-CS-test003",
            trading_pair=self.trading_pair,
            amount=Decimal("0.001"),
            trade_type=TradeType.BUY,
            order_type=OrderType.LIMIT,
            price=Decimal("5000000"),
        )

        self.assertGreater(timestamp, 0)

    @aioresponses()
    async def test_place_cancel_success_flag(self, mock_api):
        mock_api.delete(self._regex(CONSTANTS.CANCEL_ORDER_PATH_URL), body=json.dumps({"success": True}))
        order = self._make_in_flight_order("x-CS-c001", "ex_c001")

        result = await self.exchange._place_cancel("x-CS-c001", order)

        self.assertTrue(result)

    @aioresponses()
    async def test_place_cancel_data_status_cancelled(self, mock_api):
        mock_api.delete(
            self._regex(CONSTANTS.CANCEL_ORDER_PATH_URL),
            body=json.dumps({"data": {"status": "CANCELLED"}}),
        )
        order = self._make_in_flight_order("x-CS-c002", "ex_c002")

        result = await self.exchange._place_cancel("x-CS-c002", order)

        self.assertTrue(result)

    @aioresponses()
    async def test_place_cancel_returns_false_on_failure(self, mock_api):
        mock_api.delete(
            self._regex(CONSTANTS.CANCEL_ORDER_PATH_URL),
            body=json.dumps({"error": "Order not found"}),
        )
        order = self._make_in_flight_order("x-CS-c003", "ex_c003")

        result = await self.exchange._place_cancel("x-CS-c003", order)

        self.assertFalse(result)

    @aioresponses()
    async def test_request_order_status_open(self, mock_api):
        resp = {"data": {"order_id": "ex_001", "status": "OPEN", "updated_time": 1640000000000}}
        mock_api.get(self._regex(CONSTANTS.GET_ORDER_PATH_URL), body=json.dumps(resp))
        order = self._make_in_flight_order("x-CS-s001", "ex_001")

        update = await self.exchange._request_order_status(order)

        self.assertEqual(OrderState.OPEN, update.new_state)
        self.assertEqual("ex_001", update.exchange_order_id)

    @aioresponses()
    async def test_request_order_status_filled(self, mock_api):
        resp = {"data": {"order_id": "ex_002", "status": "EXECUTED", "updated_time": 1640000001000}}
        mock_api.get(self._regex(CONSTANTS.GET_ORDER_PATH_URL), body=json.dumps(resp))
        order = self._make_in_flight_order("x-CS-s002", "ex_002")

        update = await self.exchange._request_order_status(order)

        self.assertEqual(OrderState.FILLED, update.new_state)

    @aioresponses()
    async def test_request_order_status_cancelled(self, mock_api):
        resp = {"data": {"order_id": "ex_003", "status": "CANCELLED", "updated_time": 1640000002000}}
        mock_api.get(self._regex(CONSTANTS.GET_ORDER_PATH_URL), body=json.dumps(resp))
        order = self._make_in_flight_order("x-CS-s003", "ex_003")

        update = await self.exchange._request_order_status(order)

        self.assertEqual(OrderState.CANCELED, update.new_state)

    @aioresponses()
    async def test_request_order_status_partially_filled(self, mock_api):
        resp = {
            "data": {
                "order_id": "ex_004",
                "status": "PARTIALLY_EXECUTED",
                "updated_time": 1640000003000,
            }
        }
        mock_api.get(self._regex(CONSTANTS.GET_ORDER_PATH_URL), body=json.dumps(resp))
        order = self._make_in_flight_order("x-CS-s004", "ex_004")

        update = await self.exchange._request_order_status(order)

        self.assertEqual(OrderState.PARTIALLY_FILLED, update.new_state)

    @aioresponses()
    async def test_request_order_status_raises_on_missing_data(self, mock_api):
        mock_api.get(self._regex(CONSTANTS.GET_ORDER_PATH_URL), body=json.dumps({}))
        order = self._make_in_flight_order("x-CS-s005", "ex_005")

        with self.assertRaises(Exception):
            await self.exchange._request_order_status(order)

    @aioresponses()
    async def test_get_trading_fees_parses_taker_fee(self, mock_api):
        resp = {
            "data": {
                "coinswitchx": {
                    "BTC": {
                        "maker_fee": 0.0009,
                        "taker_fee": 0.0009,
                        "maker_fee_after_discount": 0.0,
                        "taker_fee_after_discount": 0.0009,
                    }
                }
            }
        }
        mock_api.get(self._regex(CONSTANTS.TRADING_FEE_PATH_URL), body=json.dumps(resp))

        fees = await self.exchange._get_trading_fees()

        self.assertIn("BTC", fees)
        self.assertIsInstance(fees["BTC"], DeductedFromReturnsTradeFee)
        self.assertEqual(Decimal("0.0009"), fees["BTC"].percent)

    @aioresponses()
    async def test_update_trading_fees_populates_dict(self, mock_api):
        resp = {
            "data": {
                "coinswitchx": {
                    "BTC": {"taker_fee_after_discount": 0.0005},
                    "ETH": {"taker_fee_after_discount": 0.0005},
                }
            }
        }
        mock_api.get(self._regex(CONSTANTS.TRADING_FEE_PATH_URL), body=json.dumps(resp))

        await self.exchange._update_trading_fees()

        self.assertIn("BTC", self.exchange._trading_fees)
        self.assertIn("ETH", self.exchange._trading_fees)

    @aioresponses()
    async def test_get_trading_fees_empty_response_returns_empty_dict(self, mock_api):
        mock_api.get(self._regex(CONSTANTS.TRADING_FEE_PATH_URL), body=json.dumps({}))

        fees = await self.exchange._get_trading_fees()

        self.assertEqual({}, fees)

    def test_get_fee_returns_deducted_from_returns(self):
        fee = self.exchange._get_fee(
            base_currency="BTC",
            quote_currency="INR",
            order_type=OrderType.LIMIT,
            order_side=TradeType.BUY,
            amount=Decimal("0.001"),
            price=Decimal("5000000"),
        )
        self.assertIsInstance(fee, DeductedFromReturnsTradeFee)

    def test_get_fee_limit_maker_uses_maker_rate(self):
        fee_maker = self.exchange._get_fee(
            base_currency="BTC",
            quote_currency="INR",
            order_type=OrderType.LIMIT_MAKER,
            order_side=TradeType.BUY,
            amount=Decimal("0.001"),
            price=Decimal("5000000"),
            is_maker=True,
        )
        fee_taker = self.exchange._get_fee(
            base_currency="BTC",
            quote_currency="INR",
            order_type=OrderType.LIMIT,
            order_side=TradeType.BUY,
            amount=Decimal("0.001"),
            price=Decimal("5000000"),
            is_maker=False,
        )
        self.assertLessEqual(fee_maker.percent, fee_taker.percent)

    def test_is_request_exception_related_to_time_synchronizer(self):
        ex = Exception("timestamp mismatch")
        self.assertTrue(self.exchange._is_request_exception_related_to_time_synchronizer(ex))

    def test_is_request_exception_unrelated_to_time_synchronizer(self):
        ex = Exception("order not found")
        self.assertFalse(self.exchange._is_request_exception_related_to_time_synchronizer(ex))

    def test_is_order_not_found_during_status_update(self):
        ex = Exception("order not found")
        self.assertTrue(self.exchange._is_order_not_found_during_status_update_error(ex))

    def test_is_order_not_found_during_cancelation(self):
        ex = Exception("does not exist")
        self.assertTrue(self.exchange._is_order_not_found_during_cancelation_error(ex))

    async def test_user_stream_listener_processes_balance_update(self):
        event = {
            "event": CONSTANTS.BALANCE_UPDATE_EVENT_TYPE,
            "data": [
                {"currency": "BTC", "main_balance": "3.0", "blocked_balance_order": "0.5"}
            ],
        }
        with patch.object(
            self.exchange,
            "_iter_user_event_queue",
            side_effect=lambda: self._async_gen([event]),
        ):
            task = asyncio.create_task(self.exchange._user_stream_event_listener())
            await asyncio.sleep(0.05)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        self.assertEqual(Decimal("3.5"), self.exchange._account_balances.get("BTC", Decimal("0")))
        self.assertEqual(Decimal("3.0"), self.exchange._account_available_balances.get("BTC", Decimal("0")))

    async def test_user_stream_listener_processes_order_update(self):
        order = self._make_in_flight_order("x-CS-ws001", "ex_ws001")
        self.exchange._order_tracker._in_flight_orders["x-CS-ws001"] = order

        event = {
            "event": CONSTANTS.ORDER_UPDATE_EVENT_TYPE,
            "data": [
                {
                    "client_order_id": "x-CS-ws001",
                    "order_id": "ex_ws001",
                    "status": "EXECUTED",
                    "updated_time": 1640000001000,
                }
            ],
        }
        with patch.object(
            self.exchange,
            "_iter_user_event_queue",
            side_effect=lambda: self._async_gen([event]),
        ):
            task = asyncio.create_task(self.exchange._user_stream_event_listener())
            await asyncio.sleep(0.05)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def _make_in_flight_order(self, client_id: str, exchange_id: str) -> InFlightOrder:
        return InFlightOrder(
            client_order_id=client_id,
            exchange_order_id=exchange_id,
            trading_pair=self.trading_pair,
            order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY,
            price=Decimal("5000000"),
            amount=Decimal("0.001"),
            creation_timestamp=1640000000.0,
        )

    @staticmethod
    async def _async_gen(items):
        for item in items:
            yield item


class CoinswitchReviewFixTests(IsolatedAsyncioWrapperTestCase):
    """
    Regression cover for the PR #34 review findings on the CoinSwitch websocket
    path. The /orderupdates frame is the ONLY fill source for this venue, so every
    one of these is a silent accounting bug rather than a cosmetic issue.
    """

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.trading_pair = "BTC-INR"
        self.exchange = _make_exchange(trading_pairs=[self.trading_pair])
        self.exchange._set_trading_pair_symbol_map(bidict({"BTC/INR": self.trading_pair}))

    def _order(self, client_id="x-CS-1", exchange_id="ex-1", amount="1.0", price="100") -> InFlightOrder:
        order = InFlightOrder(
            client_order_id=client_id, exchange_order_id=exchange_id,
            trading_pair=self.trading_pair, order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY, price=Decimal(price),
            amount=Decimal(amount), creation_timestamp=1_700_000_000.0,
        )
        self.exchange._order_tracker.start_tracking_order(order)
        return order

    @staticmethod
    def _frame(order_id="ex-1", status="PARTIALLY_EXECUTED", z="0.5", v="100"):
        return {"event": CONSTANTS.ORDER_UPDATE_EVENT_TYPE, "X": status,
                "i": order_id, "z": z, "v": v, "O": 1_700_000_001_000}

    # ── Finding 1: a frame that beats the placement response ──────────────────
    async def test_order_frame_before_exchange_id_is_deferred_not_dropped(self):
        # No order is tracked under ex-9 yet: the /orderupdates push beat the REST
        # place_order response. Dropping it loses the fill forever, because
        # CoinSwitch has no per-order trades endpoint to re-deliver it.
        frame = self._frame(order_id="ex-9", status="EXECUTED", z="1.0")
        self.assertFalse(self.exchange._process_order_frame(frame))
        self.exchange._defer_order_frame("ex-9", frame)
        self.assertIn("ex-9", self.exchange._deferred_order_frames)

        # The placement response lands and the order becomes tracked; the replay
        # then applies the fill that would otherwise have been lost.
        order = self._order(client_id="x-CS-9", exchange_id="ex-9")
        for pending in self.exchange._due_deferred_frames():
            self.assertTrue(self.exchange._process_order_frame(pending))
        self.assertEqual(Decimal("1.0"), order.executed_amount_base)
        self.assertNotIn("ex-9", self.exchange._deferred_order_frames)

    async def test_deferred_frame_expires_after_ttl(self):
        # A frame that never matches must not be retried forever.
        frame = self._frame(order_id="ex-gone")
        self.exchange._defer_order_frame("ex-gone", frame)
        self.exchange._deferred_order_frames["ex-gone"] = (time.time() - 1, frame)
        self.assertEqual([], self.exchange._due_deferred_frames())
        self.assertNotIn("ex-gone", self.exchange._deferred_order_frames)

    async def test_deferred_frame_is_replayed_when_the_placement_response_lands(self):
        # A marketable order can send its only /orderupdates frame before the REST
        # response; no later frame comes, so nothing else would replay it.
        self.exchange._defer_order_frame("ex-9", self._frame(order_id="ex-9", status="EXECUTED", z="1.0"))
        order = InFlightOrder(
            client_order_id="x-CS-9", trading_pair=self.trading_pair, order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY, price=Decimal("100"), amount=Decimal("1.0"),
            creation_timestamp=1_700_000_000.0,
        )
        self.exchange._order_tracker.start_tracking_order(order)
        self.exchange._place_order = AsyncMock(return_value=("ex-9", 1_700_000_000.5))

        await self.exchange._place_order_and_process_update(order)

        self.assertEqual(Decimal("1.0"), order.executed_amount_base)
        self.assertNotIn("ex-9", self.exchange._deferred_order_frames)

    async def test_frames_of_a_finished_order_are_not_held(self):
        # A repeated terminal frame for an order the tracker has already finished used
        # to be held, then logged as "Discarding ... never matched a tracked order".
        self._order(exchange_id="ex-4")
        self.exchange._order_tracker.stop_tracking_order("x-CS-1")  # finished: only in the cached orders now

        async def repeated_frame():
            yield self._frame(order_id="ex-4", status="EXECUTED", z="1.0")

        with patch.object(self.exchange, "_iter_user_event_queue", repeated_frame):
            await self.exchange._user_stream_event_listener()
        self.assertEqual({}, self.exchange._deferred_order_frames)

    # ── Finding 2: double-count against REST fills ────────────────────────────
    async def test_ws_stops_synthesizing_once_rest_returns_real_trades(self):
        # REST trades carry the venue's own trade_id, which can never dedup against
        # the WS's cumulative-keyed synthetic id — emitting both records the same
        # execution twice and over-fills the order.
        order = self._order(exchange_id="ex-2")
        self.exchange._rest_fill_order_ids.add("ex-2")
        self.exchange._process_order_frame(self._frame(order_id="ex-2", z="0.5"))
        self.assertEqual(Decimal("0"), order.executed_amount_base)

    async def test_ws_synthesizes_while_rest_returns_nothing(self):
        # The behaviour that must be preserved: REST is empty today, so the WS is
        # the only fill source and has to keep working.
        order = self._order(exchange_id="ex-3")
        self.exchange._process_order_frame(self._frame(order_id="ex-3", z="0.5"))
        self.assertEqual(Decimal("0.5"), order.executed_amount_base)

    # ── Finding 5: fee is modelled, not zero ──────────────────────────────────
    async def test_synthesized_fill_reports_a_non_zero_fee(self):
        # A bare new_spot_fee() with no percent_token and no flat_fees reports zero,
        # so cumulative_fee_paid stayed 0 for every order's whole lifetime and PnL
        # silently understated costs.
        order = self._order(exchange_id="ex-4")
        expected = self.exchange.estimate_fee_pct(False) * Decimal("1.0") * Decimal("100")
        self.assertGreater(expected, Decimal("0"), "fee percent not modelled")
        fee = self.exchange._synthetic_fill_fee(order)
        self.assertEqual("INR", fee.percent_token)
        # Charged once: a flat fee on top of the percent used to count it twice.
        self.assertEqual(expected, fee.fee_amount_in_token(self.trading_pair, Decimal("100"), Decimal("1.0"), "INR"))

        # ...and it reaches the order through the real WS path.
        self.exchange._process_order_frame(self._frame(order_id="ex-4", z="1.0", v="100"))
        self.assertEqual(expected, order.cumulative_fee_paid("INR"))

    # ── Finding 6: partial balance frame must not zero the cache ──────────────
    async def test_balance_frame_without_free_balance_leaves_cache_untouched(self):
        # Defaulting a missing key to 0 overwrites a real balance with zero, and the
        # bot then refuses to trade on a spurious "insufficient balance".
        self.exchange._account_available_balances["BTC"] = Decimal("5")
        self.exchange._account_balances["BTC"] = Decimal("5")
        event = {"event": CONSTANTS.BALANCE_UPDATE_EVENT_TYPE,
                 "btc": {"locked_balance": "1"}}  # no free_balance
        with patch.object(self.exchange, "_iter_user_event_queue",
                          side_effect=lambda: _agen([event])):
            await self.exchange._user_stream_event_listener()
        self.assertEqual(Decimal("5"), self.exchange._account_available_balances["BTC"])
        self.assertEqual(Decimal("5"), self.exchange._account_balances["BTC"])

    async def test_balance_frame_with_free_balance_still_updates(self):
        event = {"event": CONSTANTS.BALANCE_UPDATE_EVENT_TYPE,
                 "btc": {"free_balance": "2", "locked_balance": "1"}}
        with patch.object(self.exchange, "_iter_user_event_queue",
                          side_effect=lambda: _agen([event])):
            await self.exchange._user_stream_event_listener()
        self.assertEqual(Decimal("2"), self.exchange._account_available_balances["BTC"])
        self.assertEqual(Decimal("3"), self.exchange._account_balances["BTC"])

    # ── PR #29 review 6367551783 ──────────────────────────────────────────────
    @staticmethod
    def _rest_trades(qty="0.5", price="100"):
        return {"data": {"trades": [{"trade_id": "t-1", "qty": qty, "price": price,
                                     "time": 1_700_000_001_000, "fee": "0.02", "fee_asset": "INR"}]}}

    async def test_a_later_partial_fill_is_priced_from_the_average_not_at_it(self):
        # `v` averages everything filled so far: 1 @ 100 then 1 @ 110 sends v=105 on the
        # second frame, and the second fill was at 110, not 105.
        order = self._order(exchange_id="ex-5", amount="2.0", price="120")
        self.exchange._process_order_frame(self._frame(order_id="ex-5", z="1.0", v="100"))
        self.exchange._process_order_frame(self._frame(order_id="ex-5", status="EXECUTED", z="2.0", v="105"))
        self.assertEqual(Decimal("110"), order.order_fills["ex-5-2.0"].fill_price)
        self.assertEqual(Decimal("210"), order.executed_amount_quote)

    async def test_rest_trades_of_an_order_the_websocket_filled_are_not_counted_again(self):
        # The websocket recorded 0.5 under its cumulative-keyed id; REST then reports the same
        # execution under the venue's trade id, which the trade-id dedup can't match.
        order = self._order(exchange_id="ex-6")
        self.exchange._process_order_frame(self._frame(order_id="ex-6", z="0.5", v="100"))
        with patch.object(self.exchange, "_api_get", new=AsyncMock(return_value=self._rest_trades())):
            trades = await self.exchange._all_trade_updates_for_order(order)
        self.assertEqual(1, len(trades), "REST should still report what it says")
        for trade in trades:
            self.exchange._order_tracker.process_trade_update(trade)
        self.assertEqual(Decimal("0.5"), order.executed_amount_base)
        self.assertNotIn("ex-6", self.exchange._rest_fill_order_ids)

    async def test_a_frame_handled_before_the_open_update_task_still_matches(self):
        # The tracker applies the placement's OPEN update in a task of its own. A frame handled
        # before that task runs must still find the order, or it is held for a later frame that
        # a marketable order never sends.
        order = InFlightOrder(
            client_order_id="x-CS-7", trading_pair=self.trading_pair, order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY, price=Decimal("100"), amount=Decimal("1.0"),
            creation_timestamp=1_700_000_000.0,
        )
        self.exchange._order_tracker.start_tracking_order(order)
        self.exchange._place_order = AsyncMock(return_value=("ex-7", 1_700_000_000.5))
        await self.exchange._place_order_and_process_update(order)
        self.assertTrue(self.exchange._process_order_frame(self._frame(order_id="ex-7", status="EXECUTED", z="1.0")))
        self.assertEqual(Decimal("1.0"), order.executed_amount_base)

    async def test_held_frames_are_retried_on_the_status_poll(self):
        self.exchange._defer_order_frame("ex-8", self._frame(order_id="ex-8", status="EXECUTED", z="1.0"))
        order = self._order(client_id="x-CS-8", exchange_id="ex-8")
        with patch.object(ExchangePyBase, "_update_order_status", new=AsyncMock()):
            await self.exchange._update_order_status()
        self.assertEqual(Decimal("1.0"), order.executed_amount_base)

    async def test_frames_of_orders_this_connector_did_not_place_are_not_held(self):
        async def foreign_frame():
            yield self._frame(order_id="ex-foreign", status="EXECUTED", z="1.0")

        with patch.object(self.exchange, "_iter_user_event_queue", foreign_frame):
            await self.exchange._user_stream_event_listener()
        self.assertEqual({}, self.exchange._deferred_order_frames)

        # While an order of ours waits for its placement response, the frame may be its own.
        self.exchange._order_tracker.start_tracking_order(InFlightOrder(
            client_order_id="x-CS-10", trading_pair=self.trading_pair, order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY, price=Decimal("100"), amount=Decimal("1.0"),
            creation_timestamp=1_700_000_000.0,
        ))
        with patch.object(self.exchange, "_iter_user_event_queue", foreign_frame):
            await self.exchange._user_stream_event_listener()
        self.assertIn("ex-foreign", self.exchange._deferred_order_frames)

    async def test_fill_source_sets_forget_orders_no_longer_tracked(self):
        self.exchange._rest_fill_order_ids.add("ex-gone")
        order = self._order(exchange_id="ex-11")
        with patch.object(self.exchange, "_api_get", new=AsyncMock(return_value=self._rest_trades())):
            await self.exchange._all_trade_updates_for_order(order)
        self.assertEqual({"ex-11"}, self.exchange._rest_fill_order_ids)


async def _agen(items):
    for item in items:
        yield item


if __name__ == "__main__":
    import unittest
    unittest.main()
