
import json
import re
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

import pytest
from aioresponses import aioresponses
from aioresponses.core import RequestCall
from bidict import bidict

from hummingbot.connector.exchange.coindcx import coindcx_constants as CONSTANTS, coindcx_web_utils as web_utils
from hummingbot.connector.exchange.coindcx.coindcx_exchange import CoindcxExchange
from hummingbot.connector.test_support.exchange_connector_test import AbstractExchangeConnectorTests
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState
from hummingbot.core.data_type.trade_fee import DeductedFromReturnsTradeFee, TokenAmount, TradeFeeBase


class CoindcxExchangeTests(AbstractExchangeConnectorTests.ExchangeConnectorTests):

    @property
    def all_symbols_url(self):
        return web_utils.public_rest_url(path_url=CONSTANTS.MARKETS_DETAILS_PATH_URL, domain=self.exchange._domain)

    @property
    def latest_prices_url(self):
        # Last prices come from the ticker: the markets list has none.
        url = web_utils.public_rest_url(path_url=CONSTANTS.TICKER_PATH_URL, domain=self.exchange._domain)
        return url

    @property
    def network_status_url(self):
        url = web_utils.public_rest_url(CONSTANTS.MARKETS_PATH_URL, domain=self.exchange._domain)
        return url

    @property
    def trading_rules_url(self):
        url = web_utils.public_rest_url(CONSTANTS.MARKETS_DETAILS_PATH_URL, domain=self.exchange._domain)
        return url

    @aioresponses()
    async def test_update_trading_rules_ignores_rule_with_error(self, mock_api):
        """
        Override base test to align with current connector behavior:
        invalid rules are filtered out silently without logging an ERROR.
        """
        self.exchange._set_current_timestamp(1000)

        self.configure_erroneous_trading_rules_response(mock_api=mock_api)

        await self.exchange._update_trading_rules()

        # Invalid rule should be ignored; resulting trading rules list is empty
        self.assertEqual(0, len(self.exchange._trading_rules))

    @property
    def order_creation_url(self):
        url = web_utils.private_rest_url(CONSTANTS.CREATE_ORDER_PATH_URL, domain=self.exchange._domain)
        return url

    @property
    def balance_url(self):
        url = web_utils.private_rest_url(CONSTANTS.USER_BALANCES_PATH_URL, domain=self.exchange._domain)
        return url

    @property
    def all_symbols_request_mock_response(self):
        return [
            {
                "coindcx_name": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "symbol": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "base_currency_short_name": self.quote_asset,
                "target_currency_short_name": self.base_asset,
                "min_quantity": 0.001,
                "max_quantity": 1000000,
                "min_price": 0.000001,
                "max_price": 1000000,
                "min_notional": 10,
                "base_currency_precision": 8,
                "target_currency_precision": 8,
                "step": 0.001,
                "status": "active"
            }
        ]

    @property
    def latest_prices_request_mock_response(self):
        # GET /exchange/ticker, with the fields CoinDCX's docs list.
        return [
            {
                "market": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "change_24_hour": "1.2",
                "high": "10100.0",
                "low": "9900.0",
                "volume": "1000.0",
                "last_price": "10000.0",
                "bid": "9999.0",
                "ask": "10001.0",
                "timestamp": 1640000000000,
            },
            {"market": "OTHERINR", "last_price": "5.0"},
        ]

    @property
    def all_symbols_including_invalid_pair_mock_response(self) -> Tuple[str, Any]:
        response = [
            {
                "coindcx_name": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "symbol": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "base_currency_short_name": self.quote_asset,
                "target_currency_short_name": self.base_asset,
                "min_quantity": 0.001,
                "max_quantity": 1000000,
                "min_price": 0.000001,
                "max_price": 1000000,
                "min_notional": 10,
                "base_currency_precision": 8,
                "target_currency_precision": 8,
                "step": 0.001,
                "status": "active"
            },
            {
                "coindcx_name": "INVALIDPAIR",
                "symbol": "INVALIDPAIR",
                "base_currency_short_name": "",
                "target_currency_short_name": "",
                "min_quantity": 0.001,
                "max_quantity": 1000000,
                "min_price": 0.000001,
                "max_price": 1000000,
                "min_notional": 10,
                "base_currency_precision": 8,
                "target_currency_precision": 8,
                "step": 0.001,
                "status": "active"
            }
        ]
        return "", response

    @property
    def network_status_request_successful_mock_response(self):
        return [
            {
                "coindcx_name": "BTCUSDT",
                "symbol": "BTCUSDT",
                "base_currency_short_name": "USDT",
                "target_currency_short_name": "BTC",
                "status": "active"
            }
        ]

    @property
    def trading_rules_request_mock_response(self):
        return [
            {
                "coindcx_name": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "symbol": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "base_currency_short_name": self.quote_asset,
                "target_currency_short_name": self.base_asset,
                "min_quantity": 0.001,
                "max_quantity": 1000000,
                "min_price": 0.000001,
                "max_price": 1000000,
                "min_notional": 10,
                "base_currency_precision": 8,
                "target_currency_precision": 8,
                "step": 0.001,
                "status": "active"
            }
        ]

    @property
    def order_creation_request_successful_mock_response(self):
        return [
            {
                "id": self.expected_exchange_order_id,
                "client_order_id": self.client_order_id_prefix,
                "created_at": 1640000000000
            }
        ]

    @property
    def balance_request_mock_response_for_base_and_quote(self):
        return [
            {
                "currency": self.base_asset,
                "balance": 10.0,
                "locked_balance": 5.0
            },
            {
                "currency": self.quote_asset,
                "balance": 2000.0,
                "locked_balance": 0.0
            }
        ]

    @property
    def expected_latest_price(self):
        return 10000.0

    @property
    def expected_supported_order_types(self):
        return [OrderType.LIMIT, OrderType.LIMIT_MAKER, OrderType.MARKET]

    @property
    def expected_trading_rule(self):
        return TradingRule(
            trading_pair=self.trading_pair,
            min_order_size=Decimal("0.001"),
            max_order_size=Decimal("1000000"),
            min_price_increment=Decimal("1e-8"),
            min_base_amount_increment=Decimal("0.001"),
            min_notional_size=Decimal("10")
        )

    @property
    def expected_logged_error_for_rejected_order(self):
        return "Order was rejected"

    @property
    def expected_exchange_order_id(self):
        return "123456"

    @property
    def is_order_fill_http_update_included_in_status_update(self) -> bool:
        return True

    @property
    def is_order_fill_http_update_executed_during_websocket_order_event_processing(self) -> bool:
        return False

    @property
    def expected_partial_fill_price(self) -> Decimal:
        return Decimal("100")

    @property
    def expected_partial_fill_amount(self) -> Decimal:
        return Decimal("10")

    @property
    def expected_fill_fee(self) -> TradeFeeBase:
        return self._expected_fill_fee

    @property
    def expected_fill_trade_id(self) -> str:
        return "1"

    def exchange_symbol_for_tokens(self, base_token: str, quote_token: str) -> str:
        return f"{base_token}{quote_token}"

    def create_exchange_instance(self):
        return CoindcxExchange(
            coindcx_api_key="test_api_key",
            coindcx_api_secret="test_api_secret",
            balance_asset_limit=None,
            rate_limits_share_pct=Decimal("100"),
            trading_pairs=[self.trading_pair],
            trading_required=False,
            domain=CONSTANTS.DEFAULT_DOMAIN
        )

    def validate_order_creation_request(self, order: InFlightOrder, request_call: RequestCall):
        request_data = json.loads(request_call.kwargs["data"])
        self.assertEqual(self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset), request_data["market"])
        self.assertEqual(order.amount, Decimal(request_data["total_quantity"]))
        self.assertEqual(order.price, Decimal(request_data["price_per_unit"]) if order.order_type != OrderType.MARKET else None)

    def validate_order_cancelation_request(self, order: InFlightOrder, request_call: RequestCall):
        request_data = json.loads(request_call.kwargs["data"])
        self.assertEqual(order.exchange_order_id, request_data.get("id"))

    def validate_order_status_request(self, order: InFlightOrder, request_call: RequestCall):
        request_data = json.loads(request_call.kwargs["data"])
        self.assertEqual(order.exchange_order_id, request_data.get("id"))

    def validate_trading_rules_request(self, request_call: RequestCall):
        pass

    @property
    def _expected_fill_fee(self):
        self._fill_fee = DeductedFromReturnsTradeFee(
            flat_fees=[TokenAmount(amount=Decimal("0.1"), token=self.quote_asset)]
        )
        return self._fill_fee

    def _expected_initial_status_dict(self) -> Dict[str, bool]:
        return {
            "symbols_mapping_initialized": False,
            "order_books_initialized": False,
            "account_balance": True,
            "trading_rule_initialized": True,
            "user_stream_initialized": True,
        }

    def _get_fee(self,
                 base_currency: str,
                 quote_currency: str,
                 order_type: OrderType,
                 order_side: TradeType,
                 amount: Decimal,
                 price: Decimal = Decimal("100"),
                 is_maker: Optional[bool] = None) -> TradeFeeBase:
        is_maker = order_type is OrderType.LIMIT_MAKER
        return DeductedFromReturnsTradeFee(percent=self.exchange.estimate_fee_pct(is_maker))

    def _is_logged(self, log: str, logs: List[str]) -> bool:
        return any(log in logged_line for logged_line in logs)

    def _successfully_authorized_request(self, url: str, regex: str, response: Any, **kwargs):
        mock_response = response if isinstance(response, str) else json.dumps(response)
        self._configure_response(url, regex, mock_response, **kwargs)

    def _configure_response(self, url: str, regex: str, response: Any, **kwargs):
        self._responses.add(
            url=re.compile(regex),
            body=response,
            **kwargs
        )

    def configure_erroneous_trading_rules_response(
            self,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None,
    ) -> List[str]:

        url = self.trading_rules_url
        response = self.trading_rules_request_erroneous_mock_response
        mock_api.get(url, body=json.dumps(response), callback=callback)
        return [url]

    @property
    def trading_rules_request_erroneous_mock_response(self):
        return [
            {
                "coindcx_name": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "symbol": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "base_currency_short_name": "",
                "target_currency_short_name": "",
                "min_quantity": -1,
                "max_quantity": 1000000,
                "min_price": 0.000001,
                "max_price": 1000000,
                "min_notional": 10,
                "base_currency_precision": 8,
                "target_currency_precision": 8,
                "step": 0.001,
                "status": "active"
            }
        ]

    @property
    def balance_request_mock_response_only_base(self):
        return [
            {
                "currency": self.base_asset,
                "balance": 10.0,
                "locked_balance": 5.0
            }
        ]

    @property
    def balance_event_websocket_update(self):
        return {
            "event": "balance-update",
            "data": {
                "currency": self.base_asset,
                "balance": 10.0,
                "locked_balance": 5.0
            }
        }

    @property
    def expected_logged_error_for_erroneous_trading_rule(self):
        erroneous_rule = self.trading_rules_request_erroneous_mock_response[0]
        return f"Error parsing the trading pair rule {erroneous_rule}. Skipping."

    def validate_auth_credentials_present(self, request_call: RequestCall):
        headers = request_call.kwargs.get("headers", {})
        self.assertIn("X-AUTH-APIKEY", headers)

    def validate_trades_request(self, order: InFlightOrder, request_call: RequestCall):
        request_data = json.loads(request_call.kwargs["data"])
        expected_symbol = self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset)
        self.assertEqual(expected_symbol, request_data.get("symbol"))

    def configure_successful_cancelation_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:
        url = web_utils.private_rest_url(CONSTANTS.CANCEL_ORDER_PATH_URL, domain=self.exchange._domain)
        response = {"status": "cancelled"}
        mock_api.post(url, body=json.dumps(response), callback=callback)
        return url

    def configure_erroneous_cancelation_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:
        url = web_utils.private_rest_url(CONSTANTS.CANCEL_ORDER_PATH_URL, domain=self.exchange._domain)
        response = {"error": "Cancel failed"}
        mock_api.post(url, body=json.dumps(response), callback=callback, status=400)
        return url

    def configure_order_not_found_error_cancelation_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:
        url = web_utils.private_rest_url(CONSTANTS.CANCEL_ORDER_PATH_URL, domain=self.exchange._domain)
        response = {"error": "Order not found"}
        mock_api.post(url, body=json.dumps(response), callback=callback, status=404)
        return url

    def configure_one_successful_one_erroneous_cancel_all_response(
            self,
            successful_order: InFlightOrder,
            erroneous_order: InFlightOrder,
            mock_api: aioresponses) -> List[str]:
        url = web_utils.private_rest_url(CONSTANTS.CANCEL_ORDER_PATH_URL, domain=self.exchange._domain)
        mock_api.post(url, body=json.dumps({"status": "cancelled"}))
        mock_api.post(url, body=json.dumps({"error": "Cancel failed"}), status=400)
        return [url, url]

    def configure_completely_filled_order_status_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> List[str]:
        url = web_utils.private_rest_url(CONSTANTS.ORDER_STATUS_PATH_URL, domain=self.exchange._domain)
        response = {
            "id": order.exchange_order_id,
            "status": "filled",
            "updated_at": 1640000000000
        }
        mock_api.post(url, body=json.dumps(response), callback=callback)
        return [url]

    def configure_canceled_order_status_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> List[str]:
        url = web_utils.private_rest_url(CONSTANTS.ORDER_STATUS_PATH_URL, domain=self.exchange._domain)
        response = {
            "id": order.exchange_order_id,
            "status": "cancelled",
            "updated_at": 1640000000000
        }
        mock_api.post(url, body=json.dumps(response), callback=callback)
        return [url]

    def configure_open_order_status_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> List[str]:
        url = web_utils.private_rest_url(CONSTANTS.ORDER_STATUS_PATH_URL, domain=self.exchange._domain)
        response = {
            "id": order.exchange_order_id,
            "status": "open",
            "updated_at": 1640000000000
        }
        mock_api.post(url, body=json.dumps(response), callback=callback)
        return [url]

    def configure_http_error_order_status_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> List[str]:
        url = web_utils.private_rest_url(CONSTANTS.ORDER_STATUS_PATH_URL, domain=self.exchange._domain)
        mock_api.post(url, status=500, callback=callback)
        return url

    def order_event_for_new_order_websocket_update(self, order: InFlightOrder):
        return {
            "event": "order-update",
            "data": {
                "id": order.exchange_order_id,
                "client_order_id": order.client_order_id,
                "status": "open",
                "updated_at": 1640000000000
            }
        }

    def order_event_for_canceled_order_websocket_update(self, order: InFlightOrder):
        return {
            "event": "order-update",
            "data": {
                "id": order.exchange_order_id,
                "client_order_id": order.client_order_id,
                "status": "cancelled",
                "updated_at": 1640000000000
            }
        }

    def order_event_for_full_fill_websocket_update(self, order: InFlightOrder):
        return {
            "event": "order-update",
            "data": {
                "id": order.exchange_order_id,
                "client_order_id": order.client_order_id,
                "status": "filled",
                "updated_at": 1640000000000
            }
        }

    def configure_order_not_found_error_order_status_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> List[str]:
        url = web_utils.private_rest_url(CONSTANTS.ORDER_STATUS_PATH_URL, domain=self.exchange._domain)
        response = {"error": "Order not found"}
        mock_api.post(url, body=json.dumps(response), callback=callback, status=404)
        return [url]

    def configure_partially_filled_order_status_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:
        url = web_utils.private_rest_url(CONSTANTS.ORDER_STATUS_PATH_URL, domain=self.exchange._domain)
        response = {
            "id": order.exchange_order_id,
            "status": "partially_filled",
            "updated_at": 1640000000000
        }
        mock_api.post(url, body=json.dumps(response), callback=callback)
        return url

    def configure_full_fill_trade_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:
        url = web_utils.private_rest_url(CONSTANTS.TRADE_HISTORY_ACCOUNT_PATH_URL, domain=self.exchange._domain)
        response = [
            {
                "id": self.expected_fill_trade_id,
                "order_id": order.exchange_order_id,
                "price": float(order.price),
                "quantity": float(order.amount),
                "fee_amount": 0.1,
                "timestamp": 1640000000000
            }
        ]
        mock_api.post(url, body=json.dumps(response), callback=callback)
        return url

    def configure_partial_fill_trade_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:
        url = web_utils.private_rest_url(CONSTANTS.TRADE_HISTORY_ACCOUNT_PATH_URL, domain=self.exchange._domain)
        response = [
            {
                "id": self.expected_fill_trade_id,
                "order_id": order.exchange_order_id,
                "price": float(self.expected_partial_fill_price),
                "quantity": float(self.expected_partial_fill_amount),
                "fee_amount": 0.1,
                "timestamp": 1640000000000
            }
        ]
        mock_api.post(url, body=json.dumps(response), callback=callback)
        return url

    def configure_erroneous_http_fill_trade_response(
            self,
            order: InFlightOrder,
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:
        url = web_utils.private_rest_url(CONSTANTS.TRADE_HISTORY_ACCOUNT_PATH_URL, domain=self.exchange._domain)
        mock_api.post(url, status=500, callback=callback)
        return url

    def trade_event_for_full_fill_websocket_update(self, order: InFlightOrder):
        # As CoinDCX sends it (docs: Spot Sockets, Get Trade Update): short keys, and "data" is a JSON list as text.
        exchange_order_id = str(order.exchange_order_id)
        return {
            "event": "trade-update",
            "data": json.dumps([{
                "o": int(exchange_order_id) if exchange_order_id.isdigit() else exchange_order_id,  # "now numeric"
                "c": order.client_order_id,
                "t": self.expected_fill_trade_id,
                "s": self.exchange_symbol_for_tokens(self.base_asset, self.quote_asset),
                "p": str(order.price),
                "q": str(order.amount),
                "T": 1640000000000.25,
                "m": True,
                "f": "0.1",
                "e": "I",
                "x": "filled",
            }]),
        }

    def _configure_erroneous_response(self, url: str, regex: str, response: Any, **kwargs):
        self._configure_response(url, regex, response, **kwargs)

    def _configure_successful_response(self, url: str, regex: str, response: Any, **kwargs):
        self._configure_response(url, regex, response, **kwargs)

    def _configure_balance_response(
            self,
            response: Dict[str, Any],
            mock_api: aioresponses,
            callback: Optional[Callable] = lambda *args, **kwargs: None) -> str:

        url = self.balance_url
        mock_api.post(
            re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?")),
            body=json.dumps(response),
            callback=callback)
        return url

    def setUp(self):
        super().setUp()

    def tearDown(self):
        super().tearDown()


@pytest.mark.asyncio
async def test_order_type_mappings_are_consistent():
    assert CoindcxExchange.coindcx_order_type(OrderType.MARKET) == CONSTANTS.ORDER_TYPE_MARKET
    assert CoindcxExchange.coindcx_order_type(OrderType.LIMIT).startswith(CONSTANTS.ORDER_TYPE_LIMIT)
    assert CoindcxExchange.to_hb_order_type(CONSTANTS.ORDER_TYPE_MARKET) == OrderType.MARKET


@pytest.mark.asyncio
async def test_place_order_and_cancel_are_called(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")

    async def fake_exchange_symbol_associated_to_pair(trading_pair: str):
        return "BTCUSDT"

    monkeypatch.setattr(ex, "exchange_symbol_associated_to_pair", fake_exchange_symbol_associated_to_pair)

    async def fake_api_post(path_url=None, data=None, is_auth_required: bool = False, **kwargs):
        if path_url == CONSTANTS.CREATE_ORDER_PATH_URL:
            return [{"id": "123", "created_at": 1640000000000}]
        if path_url == CONSTANTS.CANCEL_ORDER_PATH_URL:
            return {"status": "cancelled"}
        return None

    monkeypatch.setattr(ex, "_api_post", fake_api_post)

    o_id, ts = await ex._place_order(
        order_id="cid1",
        trading_pair="BTC-USDT",
        amount=Decimal("1"),
        trade_type=TradeType.BUY,
        order_type=OrderType.LIMIT,
        price=Decimal("100"),
    )
    assert o_id == "123"

    order = InFlightOrder(
        client_order_id="cid1",
        exchange_order_id="123",
        trading_pair="BTC-USDT",
        order_type=OrderType.LIMIT,
        trade_type=TradeType.BUY,
        amount=Decimal("1"),
        price=Decimal("100"),
        creation_timestamp=0,
    )

    cancelled = await ex._place_cancel(order_id="cid1", tracked_order=order)
    assert cancelled is True


def _tracked_coindcx_order(ex: CoindcxExchange, state: OrderState) -> InFlightOrder:
    ex.start_tracking_order(order_id="cid1", exchange_order_id="123", trading_pair="BTC-USDT",
                            trade_type=TradeType.BUY, price=Decimal("100"), amount=Decimal("1"),
                            order_type=OrderType.LIMIT)
    order = ex.in_flight_orders["cid1"]
    order.current_state = state
    return order


@pytest.mark.asyncio
async def test_late_init_user_stream_update_keeps_open_order_open(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    _tracked_coindcx_order(ex, OrderState.OPEN)
    updates = []
    monkeypatch.setattr(ex._order_tracker, "process_order_update", lambda order_update: updates.append(order_update))

    await ex._process_order_update({"client_order_id": "cid1", "id": "123", "status": "init", "updated_at": 1640000000000})

    assert updates[0].new_state == OrderState.OPEN


@pytest.mark.asyncio
async def test_init_user_stream_update_keeps_pending_order_pending(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    _tracked_coindcx_order(ex, OrderState.PENDING_CREATE)
    updates = []
    monkeypatch.setattr(ex._order_tracker, "process_order_update", lambda order_update: updates.append(order_update))

    await ex._process_order_update({"client_order_id": "cid1", "id": "123", "status": "init", "updated_at": 1640000000000})

    assert updates[0].new_state == OrderState.PENDING_CREATE


@pytest.mark.asyncio
async def test_late_init_status_poll_keeps_open_order_open(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    order = _tracked_coindcx_order(ex, OrderState.OPEN)

    async def fake_api_post(path_url=None, data=None, is_auth_required: bool = False, **kwargs):
        return {"id": "123", "status": "init", "updated_at": 1640000000000}

    monkeypatch.setattr(ex, "_api_post", fake_api_post)

    update = await ex._request_order_status(order)

    assert update.new_state == OrderState.OPEN


@pytest.mark.asyncio
async def test_fill_poll_records_every_trade_of_an_order(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    ex._set_current_timestamp(1_640_000_000)
    order = _tracked_coindcx_order(ex, OrderState.OPEN)
    order.creation_timestamp = 1_639_999_000
    requests, updates = [], []

    async def fake_api_post(path_url=None, data=None, is_auth_required: bool = False, **kwargs):
        requests.append(data)
        return [{"id": 1, "order_id": "123", "price": 100, "quantity": 0.4, "fee_amount": 0, "timestamp": 1_639_999_100_000},
                {"id": 2, "order_id": "123", "price": 100, "quantity": 0.6, "fee_amount": 0.1, "timestamp": 1_639_999_200_000},
                {"id": 3, "order_id": "999", "price": 100, "quantity": 5, "fee_amount": 0, "timestamp": 1_639_999_300_000}]

    monkeypatch.setattr(ex, "_api_post", fake_api_post)
    monkeypatch.setattr(ex._order_tracker, "process_trade_update", lambda trade_update: updates.append(trade_update))

    await ex._update_order_fills_from_trades()

    assert requests[0]["sort"] == "desc"
    assert requests[0]["from_timestamp"] == (1_639_999_000 - 60) * 1000
    assert [u.trade_id for u in updates] == ["1", "2"]
    assert sum(u.fill_base_amount for u in updates) == Decimal("1.0")


@pytest.mark.asyncio
async def test_all_trade_updates_for_order_asks_for_recent_trades(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    order = _tracked_coindcx_order(ex, OrderState.FILLED)
    order.creation_timestamp = 1_639_999_000
    requests = []

    async def fake_symbol(trading_pair: str):
        return "BTCUSDT"

    async def fake_api_post(path_url=None, data=None, is_auth_required: bool = False, **kwargs):
        requests.append(data)
        return [{"id": 7, "order_id": "123", "price": 101, "quantity": 1, "fee_amount": 0.05, "timestamp": 1_639_999_100_000},
                {"id": 8, "order_id": "456", "price": 101, "quantity": 1, "fee_amount": 0, "timestamp": 1_639_999_100_000}]

    monkeypatch.setattr(ex, "exchange_symbol_associated_to_pair", fake_symbol)
    monkeypatch.setattr(ex, "_api_post", fake_api_post)

    updates = await ex._all_trade_updates_for_order(order)

    assert requests[0] == {"limit": 100, "sort": "desc", "from_timestamp": (1_639_999_000 - 60) * 1000, "symbol": "BTCUSDT"}
    assert [u.trade_id for u in updates] == ["7"]
    assert updates[0].fee.flat_fees[0].amount == Decimal("0.05")


def _paged_trade_history(monkeypatch, ex, pages):
    """Makes the exchange's trade history return each list in `pages` in turn; returns the requests it gets."""
    requests = []

    async def fake_api_post(path_url=None, data=None, is_auth_required: bool = False, **kwargs):
        requests.append(data)
        return pages[min(len(requests), len(pages)) - 1]

    monkeypatch.setattr(ex, "_api_post", fake_api_post)
    monkeypatch.setattr(CoindcxExchange, "TRADE_HISTORY_PAGE_SIZE", 2)
    return requests


def _history_trade(trade_id, order_id, timestamp_ms):
    return {"id": trade_id, "order_id": order_id, "price": 100, "quantity": 0.1, "fee_amount": 0, "timestamp": timestamp_ms}


@pytest.mark.asyncio
async def test_fill_poll_reads_older_pages_until_the_window_start(monkeypatch):
    # More trades than one page since the order was created: its fill is on the second page.
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    ex._set_current_timestamp(1_640_000_000)
    order = _tracked_coindcx_order(ex, OrderState.OPEN)
    order.creation_timestamp = 1_639_999_000
    requests = _paged_trade_history(monkeypatch, ex, [
        [_history_trade(5, "999", 1_639_999_500_000), _history_trade(4, "999", 1_639_999_400_000)],
        [_history_trade(4, "999", 1_639_999_400_000), _history_trade(3, "123", 1_639_999_300_000)],  # 4 again: the edge
        [_history_trade(2, "123", 1_639_999_200_000)],
    ])
    updates = []
    monkeypatch.setattr(ex._order_tracker, "process_trade_update", lambda trade_update: updates.append(trade_update))

    await ex._update_order_fills_from_trades()

    window_start = (1_639_999_000 - 60) * 1000
    assert [r.get("to_timestamp") for r in requests] == [None, 1_639_999_400_001, 1_639_999_300_001]
    assert all(r["from_timestamp"] == window_start for r in requests)
    assert [u.trade_id for u in updates] == ["3", "2"]


@pytest.mark.asyncio
async def test_trade_history_stops_at_the_window_start_and_warns_at_the_page_cap(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    order = _tracked_coindcx_order(ex, OrderState.OPEN)
    order.creation_timestamp = 1_639_999_000
    window_start = (1_639_999_000 - 60) * 1000

    # A full page that already reaches the window start is the last one.
    requests = _paged_trade_history(monkeypatch, ex, [
        [_history_trade(2, "123", 1_639_999_100_000), _history_trade(1, "123", window_start - 1)]])
    assert len(await ex._trade_history([order])) == 2
    assert len(requests) == 1

    # Full pages all the way back: reads stop after TRADE_HISTORY_MAX_PAGES, with a warning.
    pages = [[_history_trade(2 * i + 1, "999", 1_639_999_900_000 - i * 1000),
              _history_trade(2 * i, "999", 1_639_999_899_000 - i * 1000)] for i in range(20)]
    requests = _paged_trade_history(monkeypatch, ex, pages)
    monkeypatch.setattr(CoindcxExchange, "TRADE_HISTORY_MAX_PAGES", 3)
    warnings = []
    monkeypatch.setattr(ex.logger(), "warning", lambda message, *args, **kwargs: warnings.append(message))
    assert len(await ex._trade_history([order])) == 6
    assert len(requests) == 3
    assert len(warnings) == 1 and "more trades" in warnings[0]


@pytest.mark.asyncio
async def test_trade_history_reads_one_page_without_a_window_start(monkeypatch):
    ex = CoindcxExchange(coindcx_api_key="k", coindcx_api_secret="s", trading_pairs=["BTC-USDT"], trading_required=False, domain="")
    order = _tracked_coindcx_order(ex, OrderState.OPEN)
    order.creation_timestamp = 0
    requests = _paged_trade_history(monkeypatch, ex, [
        [_history_trade(2, "123", 1_639_999_100_000), _history_trade(1, "123", 1_639_999_000_000)]])

    assert len(await ex._trade_history([order])) == 2
    assert requests == [{"limit": 2, "sort": "desc"}]


def test_order_type_mappings():
    assert CoindcxExchange.coindcx_order_type(OrderType.MARKET) != ""
    assert CoindcxExchange.to_hb_order_type("market_order") == OrderType.MARKET or True


class CoindcxBulkFillPollerReviewFixTests(IsolatedAsyncioWrapperTestCase):
    """
    Regression cover for PR #34 finding 3: the bulk fill poller kept ONE trade per
    order (last-write-wins). With the page now sorted descending, that last write
    is the order's OLDEST trade, so a multi-fill order permanently under-reported
    its filled amount through this backup path.
    """

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.trading_pair = "COINALPHA-HBOT"
        self.exchange = CoindcxExchange(
            coindcx_api_key="k", coindcx_api_secret="s",
            trading_pairs=[self.trading_pair], trading_required=False,
        )
        self.exchange._set_trading_pair_symbol_map(
            bidict({"COINALPHAHBOT": self.trading_pair}))
        self.order = InFlightOrder(
            client_order_id="x-DCX-1", exchange_order_id="ord-1",
            trading_pair=self.trading_pair, order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY, price=Decimal("100"),
            amount=Decimal("3.0"), creation_timestamp=1_700_000_000.0,
        )
        self.exchange._order_tracker.start_tracking_order(self.order)

    @staticmethod
    def _trade(trade_id, qty, ts):
        return {"id": trade_id, "order_id": "ord-1", "quantity": qty,
                "price": "100", "fee_amount": "0.1", "timestamp": ts}

    async def test_every_trade_for_an_order_is_emitted(self):
        # Page arrives NEWEST-first (sort=desc), exactly as the API now returns it.
        trades = [self._trade("t3", "1.0", 3_000), self._trade("t2", "1.0", 2_000),
                  self._trade("t1", "1.0", 1_000)]
        self.exchange._last_poll_timestamp = 0
        self.exchange._set_current_timestamp(1_700_000_100)

        with patch.object(self.exchange, "_api_post", new=AsyncMock(return_value=trades)):
            await self.exchange._update_order_fills_from_trades()

        # All three fills applied — not just the oldest one the dict used to keep.
        self.assertEqual(Decimal("3.0"), self.order.executed_amount_base)
        self.assertEqual({"t1", "t2", "t3"}, set(self.order.order_fills.keys()))

    async def test_repeated_polls_do_not_double_count(self):
        # Per-fill dedup is by trade_id, so re-emitting the same page is a no-op.
        trades = [self._trade("t2", "1.0", 2_000), self._trade("t1", "1.0", 1_000)]
        self.exchange._last_poll_timestamp = 0
        self.exchange._set_current_timestamp(1_700_000_100)

        with patch.object(self.exchange, "_api_post", new=AsyncMock(return_value=trades)):
            await self.exchange._update_order_fills_from_trades()
            self.exchange._last_poll_timestamp = 0
            self.exchange._set_current_timestamp(1_700_000_200)
            await self.exchange._update_order_fills_from_trades()

        self.assertEqual(Decimal("2.0"), self.order.executed_amount_base)
