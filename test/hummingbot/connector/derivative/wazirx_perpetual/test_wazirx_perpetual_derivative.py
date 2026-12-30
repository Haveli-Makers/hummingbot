import asyncio
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp

from hummingbot.connector.derivative.position import Position
from hummingbot.connector.derivative.wazirx_perpetual import wazirx_perpetual_constants as CONSTANTS
from hummingbot.connector.derivative.wazirx_perpetual.wazirx_perpetual_derivative import WazirxPerpetualDerivative
from hummingbot.core.data_type.common import OrderType, PositionAction, PositionMode, PositionSide, TradeType
from hummingbot.core.data_type.funding_info import FundingInfo
from hummingbot.core.data_type.in_flight_order import OrderState
from hummingbot.core.event.event_logger import EventLogger
from hummingbot.core.event.events import MarketEvent

BTCINR = {
    "symbol": "BTCINR", "contractType": "PERPETUAL", "contractName": "Bitcoin", "baseAsset": "BTC",
    "quoteAsset": "INR", "marginAsset": "INR", "orderTypes": ["MARKET", "LIMIT"], "maxLeverage": "150",
    "pricePrecision": "0", "quantityPrecision": "3",
    "filters": [
        {"maxQty": "50", "minQty": "0.001", "filterType": "limit_qty_size"},
        {"maxQty": "25", "minQty": "0.001", "filterType": "market_qty_size"},
        {"filterType": "max_num_orders", "limit": "200"},
        {"filterType": "min_notional", "notional": "10999.75"},
    ],
}
# USDT-quoted, but margined from the INR wallet like every live contract.
BTCUSDT = {
    **BTCINR, "symbol": "BTCUSDT", "quoteAsset": "USDT", "pricePrecision": "1",
    "filters": [
        {"maxQty": "50", "minQty": "0.001", "filterType": "limit_qty_size"},
        {"maxQty": "25", "minQty": "0.001", "filterType": "market_qty_size"},
        {"filterType": "max_num_orders", "limit": "200"},
        {"filterType": "min_notional", "notional": "115"},
    ],
}
DOGEINR = {
    **BTCINR, "symbol": "DOGEINR", "baseAsset": "DOGE", "maxLeverage": "75", "pricePrecision": "3",
    "quantityPrecision": "0",
    "filters": [
        {"maxQty": "1000000", "minQty": "1", "filterType": "limit_qty_size"},
        {"filterType": "min_notional", "notional": "546.25"},
    ],
}
EXCHANGE_INFO = {
    "timeZone": "UTC",
    "serverTime": 1791362744805,
    "assets": [{"asset": "INR", "precision": 2}, {"asset": "USDT", "precision": 4}],
    "conversionRates": {"INR_MARGIN_INR": 1, "INR_MARGIN_USDT": 102, "USDT_MARGIN_USDT": 1},
    "symbols": [BTCINR, BTCUSDT, DOGEINR, {**BTCINR, "symbol": "OLDINR", "baseAsset": "OLD",
                                           "contractType": "QUARTERLY"}],
}


UNKNOWN_REQUEST_ID = IOError(
    'Error executing request GET x. HTTP status is 400. Error: {"code":3020,"message":"Unknown requestId."}')
BAD_GATEWAY = IOError("Error executing request POST x. HTTP status is 502. Error: N/A")


def _order_payload(**overrides):
    payload = {
        "id": 1234567, "symbol": "BTCINR", "status": "INIT", "requestId": "haveliBBIR1",
        "price": "5700000.00", "avgPrice": "0.00000000", "origQty": "0.010", "executedQty": "0.000",
        "type": "LIMIT", "side": "BUY", "leverage": 10, "linkId": "", "linkType": "ORDER", "subType": "PRIMARY",
        "createdTime": 1781891824866, "updatedTime": 1781891824866,
    }
    payload.update(overrides)
    return payload


class WazirxPerpetualDerivativeTests(IsolatedAsyncioWrapperTestCase):
    def setUp(self):
        super().setUp()
        self.trading_pair = "BTC-INR"
        self.exchange = self._make_exchange([self.trading_pair])
        delays = patch.object(CONSTANTS, "CREATE_LOOKUP_DELAYS", (0, 0, 0))
        delays.start()
        self.addCleanup(delays.stop)

    def _make_exchange(self, trading_pairs):
        exchange = WazirxPerpetualDerivative(
            wazirx_perpetual_api_key="key",
            wazirx_perpetual_api_secret="secret",
            trading_pairs=trading_pairs,
            trading_required=False,
        )
        exchange._initialize_trading_pair_symbols_from_exchange_info(EXCHANGE_INFO)
        return exchange

    async def _load_rules(self, exchange=None):
        exchange = exchange or self.exchange
        rules = await exchange._format_trading_rules(EXCHANGE_INFO)
        exchange._trading_rules = {rule.trading_pair: rule for rule in rules}
        return rules

    def _track(self, order_id="haveliBBIR1", exchange_order_id=None, trade_type=TradeType.BUY,
               order_type=OrderType.LIMIT, amount=Decimal("0.010"), position_action=PositionAction.OPEN,
               trading_pair=None):
        self.exchange.start_tracking_order(
            order_id=order_id,
            exchange_order_id=exchange_order_id,
            trading_pair=trading_pair or self.trading_pair,
            trade_type=trade_type,
            price=Decimal("5700000"),
            amount=amount,
            order_type=order_type,
            position_action=position_action,
        )
        return self.exchange._order_tracker.fetch_order(order_id)

    def _open_position(self, side=PositionSide.LONG, amount=Decimal("0.015"), leverage=Decimal("10"),
                       position_id=12345):
        self.exchange._perpetual_trading.set_position(self.trading_pair, Position(
            trading_pair=self.trading_pair, position_side=side, unrealized_pnl=Decimal("0"),
            entry_price=Decimal("5600000"), amount=amount if side is PositionSide.LONG else -amount,
            leverage=leverage))
        self.exchange._position_ids[self.trading_pair] = position_id

    @staticmethod
    async def _settle():
        for _ in range(5):
            await asyncio.sleep(0)

    # ---- CLI wiring -----------------------------------------------------------

    def test_connector_class_resolves_the_way_the_cli_loads_it(self):
        import importlib

        from hummingbot.client.settings import AllConnectorSettings

        setting = AllConnectorSettings.get_connector_settings()["wazirx_perpetual"]
        self.assertEqual("WazirxPerpetualDerivative", setting.class_name())
        self.assertEqual("Derivative", setting.type.name)
        module = importlib.import_module(setting.module_path())
        self.assertIs(WazirxPerpetualDerivative, getattr(module, setting.class_name()))

    def test_cli_can_build_a_default_connector_instance(self):
        from hummingbot.client.settings import AllConnectorSettings

        setting = AllConnectorSettings.get_connector_settings()["wazirx_perpetual"]
        connector = setting.non_trading_connector_instance_with_default_configuration(
            trading_pairs=[self.trading_pair])
        self.assertIsInstance(connector, WazirxPerpetualDerivative)
        self.assertEqual("wazirx_perpetual", connector.name)

    def test_registered_with_both_oracles(self):
        from hummingbot.core.rate_oracle.rate_oracle import RATE_ORACLE_SOURCES
        from hummingbot.core.volume_oracle.volume_oracle import VOLUME_ORACLE_SOURCES

        self.assertIn("wazirx_perpetual", RATE_ORACLE_SOURCES)
        self.assertIn("wazirx_perpetual", VOLUME_ORACLE_SOURCES)

    # ---- static ---------------------------------------------------------------

    def test_supported_order_types_and_modes(self):
        self.assertEqual([OrderType.LIMIT, OrderType.MARKET], self.exchange.supported_order_types())
        self.assertNotIn(OrderType.LIMIT_MAKER, self.exchange.supported_order_types())
        self.assertEqual([PositionMode.ONEWAY], self.exchange.supported_position_modes())

    def test_cancel_ack_is_not_treated_as_terminal(self):
        self.assertFalse(self.exchange.is_cancel_request_in_exchange_synchronous)

    def test_client_order_ids_are_valid_request_ids(self):
        from hummingbot.connector.utils import get_new_client_order_id

        for pair in ("BTC-INR", "1000PEPE-USDT", "1MBABYDOGE-INR"):
            order_id = get_new_client_order_id(True, pair, self.exchange.client_order_id_prefix,
                                               self.exchange.client_order_id_max_length)
            self.assertTrue(order_id.isalnum(), order_id)
            self.assertLessEqual(len(order_id), 64)

    # ---- exchange info ----------------------------------------------------------

    async def test_symbol_map_skips_non_perpetuals(self):
        self.assertEqual("BTCINR", await self.exchange.exchange_symbol_associated_to_pair("BTC-INR"))
        self.assertEqual("BTCUSDT", await self.exchange.exchange_symbol_associated_to_pair("BTC-USDT"))
        self.assertEqual("DOGE-INR", await self.exchange.trading_pair_associated_to_exchange_symbol("DOGEINR"))
        symbol_map = await self.exchange.trading_pair_symbol_map()
        self.assertNotIn("OLDINR", symbol_map)

    async def test_trading_rules_from_exchange_info(self):
        rules = {rule.trading_pair: rule for rule in await self._load_rules()}
        self.assertEqual({"BTC-INR", "BTC-USDT", "DOGE-INR"}, set(rules))

        btc_inr = rules["BTC-INR"]
        self.assertEqual(Decimal("0.001"), btc_inr.min_order_size)
        self.assertEqual(Decimal("50"), btc_inr.max_order_size)
        self.assertEqual(Decimal("1"), btc_inr.min_price_increment)
        self.assertEqual(Decimal("0.001"), btc_inr.min_base_amount_increment)
        self.assertEqual(Decimal("10999.75"), btc_inr.min_notional_size)
        self.assertEqual("INR", btc_inr.buy_order_collateral_token)

        self.assertEqual(Decimal("0.1"), rules["BTC-USDT"].min_price_increment)
        self.assertEqual("USDT", rules["BTC-USDT"].sell_order_collateral_token)
        self.assertEqual(Decimal("0.001"), rules["DOGE-INR"].min_price_increment)
        self.assertEqual(Decimal("1"), rules["DOGE-INR"].min_base_amount_increment)

    async def test_collateral_is_the_contract_quote(self):
        await self._load_rules()
        self.assertEqual("INR", self.exchange.get_buy_collateral_token("BTC-INR"))
        self.assertEqual("USDT", self.exchange.get_buy_collateral_token("BTC-USDT"))
        # Before rules load it still falls back to the quote.
        fresh = self._make_exchange(["ETH-USDT"])
        self.assertEqual("USDT", fresh.get_sell_collateral_token("ETH-USDT"))

    def test_conversion_rate_and_max_leverage(self):
        self.assertEqual(Decimal("102"), self.exchange.margin_conversion_rate("USDT", "INR"))
        self.assertEqual(Decimal("1"), self.exchange.margin_conversion_rate("INR", "INR"))
        self.assertIsNone(self.exchange.margin_conversion_rate("EUR", "INR"))
        self.assertEqual(150, self.exchange.max_leverage("BTC-INR"))
        self.assertEqual(75, self.exchange.max_leverage("DOGE-INR"))
        self.assertIsNone(self.exchange.max_leverage("XYZ-INR"))

    # ---- placing orders ---------------------------------------------------------

    async def test_place_limit_open_order(self):
        self.exchange.set_leverage(self.trading_pair, 5)
        await self._settle()
        self.exchange._api_post = AsyncMock(return_value=_order_payload())

        exchange_order_id, ts = await self.exchange._place_order(
            order_id="haveliBBIR1", trading_pair=self.trading_pair, amount=Decimal("0.010"),
            trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5700000"),
            position_action=PositionAction.OPEN)

        self.assertEqual("1234567", exchange_order_id)
        self.assertAlmostEqual(1781891824.866, ts, places=3)
        kwargs = self.exchange._api_post.call_args.kwargs
        self.assertEqual(CONSTANTS.ORDER_PATH_URL, kwargs["path_url"])
        self.assertEqual(CONSTANTS.CREATE_ORDER_LIMIT_ID, kwargs["limit_id"])
        self.assertTrue(kwargs["is_auth_required"])
        self.assertEqual({
            "requestId": "haveliBBIR1", "symbol": "BTCINR", "side": "BUY", "type": "LIMIT",
            "quantity": "0.010", "price": "5700000", "leverage": 5,
        }, kwargs["data"])

    async def test_place_market_order_has_no_price_and_no_exponent(self):
        self.exchange._api_post = AsyncMock(return_value=_order_payload(type="MARKET", status="DONE"))
        await self.exchange._place_order(
            order_id="haveliSBIR2", trading_pair=self.trading_pair, amount=Decimal("1E+1"),
            trade_type=TradeType.SELL, order_type=OrderType.MARKET, price=Decimal("NaN"),
            position_action=PositionAction.OPEN)
        data = self.exchange._api_post.call_args.kwargs["data"]
        self.assertNotIn("price", data)
        self.assertEqual("10", data["quantity"])
        self.assertEqual("SELL", data["side"])
        self.assertEqual("MARKET", data["type"])
        self.assertEqual(1, data["leverage"])

    async def test_open_order_uses_the_open_positions_leverage(self):
        # WazirX rejects a different leverage while a position is open (3113).
        self.exchange.set_leverage(self.trading_pair, 20)
        await self._settle()
        self._open_position(leverage=Decimal("10"))
        self.exchange._api_post = AsyncMock(return_value=_order_payload())
        await self.exchange._place_order(
            order_id="haveliBBIR1", trading_pair=self.trading_pair, amount=Decimal("0.01"),
            trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5700000"),
            position_action=PositionAction.OPEN)
        self.assertEqual(10, self.exchange._api_post.call_args.kwargs["data"]["leverage"])

    async def test_close_order_names_the_position_and_sends_no_leverage(self):
        self._open_position(side=PositionSide.LONG)
        self.exchange._api_post = AsyncMock(return_value=_order_payload(side="SELL"))
        await self.exchange._place_order(
            order_id="haveliSBIR3", trading_pair=self.trading_pair, amount=Decimal("0.015"),
            trade_type=TradeType.SELL, order_type=OrderType.MARKET, price=Decimal("NaN"),
            position_action=PositionAction.CLOSE)
        data = self.exchange._api_post.call_args.kwargs["data"]
        self.assertEqual(12345, data["positionId"])
        self.assertNotIn("leverage", data)

    async def test_close_with_the_wrong_side_is_refused(self):
        # positionId makes WazirX ignore the side; a BUY "close" of a long would
        # actually sell, while Hummingbot booked a buy.
        self._open_position(side=PositionSide.LONG)
        self.exchange._api_post = AsyncMock()
        with self.assertRaises(ValueError):
            await self.exchange._place_order(
                order_id="haveliBBIR4", trading_pair=self.trading_pair, amount=Decimal("0.015"),
                trade_type=TradeType.BUY, order_type=OrderType.MARKET, price=Decimal("NaN"),
                position_action=PositionAction.CLOSE)
        self.exchange._api_post.assert_not_called()

    async def test_close_fetches_the_position_when_unknown_and_refuses_when_flat(self):
        self.exchange._api_get = AsyncMock(return_value=[])
        self.exchange._api_post = AsyncMock()
        with self.assertRaises(ValueError):
            await self.exchange._place_order(
                order_id="haveliSBIR5", trading_pair=self.trading_pair, amount=Decimal("0.015"),
                trade_type=TradeType.SELL, order_type=OrderType.MARKET, price=Decimal("NaN"),
                position_action=PositionAction.CLOSE)
        self.assertEqual({"symbol": "BTCINR"}, self.exchange._api_get.call_args.kwargs["params"])
        self.exchange._api_post.assert_not_called()

    async def test_close_after_fetching_the_position(self):
        self.exchange._api_get = AsyncMock(return_value=[{
            "id": 777, "symbol": "BTCINR", "positionAmt": "0.015", "positionType": "SHORT",
            "entryPrice": "5600000", "markPrice": "5700000", "leverage": "10"}])
        self.exchange._api_post = AsyncMock(return_value=_order_payload(side="BUY"))
        await self.exchange._place_order(
            order_id="haveliBBIR6", trading_pair=self.trading_pair, amount=Decimal("0.015"),
            trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5650000"),
            position_action=PositionAction.CLOSE)
        self.assertEqual(777, self.exchange._api_post.call_args.kwargs["data"]["positionId"])

    async def test_unknown_create_outcome_is_resolved_by_request_id(self):
        self.exchange._api_post = AsyncMock(side_effect=IOError(
            "Error executing request POST https://api.wazirx.com/fapi/v1/order. HTTP status is 502. Error: N/A"))
        self.exchange._api_get = AsyncMock(return_value=_order_payload(id=999, status="WAIT"))

        exchange_order_id, _ = await self.exchange._place_order(
            order_id="haveliBBIR7", trading_pair=self.trading_pair, amount=Decimal("0.01"),
            trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5700000"),
            position_action=PositionAction.OPEN)

        self.assertEqual("999", exchange_order_id)
        self.assertEqual({"requestId": "haveliBBIR7"}, self.exchange._api_get.call_args.kwargs["params"])

    async def test_unknown_create_outcome_that_never_landed_still_fails(self):
        original = IOError("Error executing request POST x. HTTP status is 503. Error: N/A")
        self.exchange._api_post = AsyncMock(side_effect=original)
        self.exchange._api_get = AsyncMock(side_effect=UNKNOWN_REQUEST_ID)
        with self.assertRaises(IOError) as context:
            await self.exchange._place_order(
                order_id="haveliBBIR8", trading_pair=self.trading_pair, amount=Decimal("0.01"),
                trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5700000"),
                position_action=PositionAction.OPEN)
        self.assertIs(original, context.exception)
        # "Unknown requestId" straight after the failure is not taken as the answer.
        self.assertEqual(3, self.exchange._api_get.call_count)

    async def _create(self, order_id="haveliBBIR1", amount=Decimal("0.010"), order_type=OrderType.LIMIT):
        """The path a strategy's buy() takes, failure handling included."""
        if not self.exchange._trading_rules:
            await self._load_rules()
        await self.exchange._create_order(
            TradeType.BUY, order_id, self.trading_pair, amount, order_type, Decimal("5700000"),
            position_action=PositionAction.OPEN)
        await self._settle()

    def _state(self, order_id="haveliBBIR1"):
        return self.exchange._order_tracker.fetch_order(order_id).current_state

    async def test_order_listed_late_is_found(self):
        self.exchange._api_post = AsyncMock(side_effect=BAD_GATEWAY)
        self.exchange._api_get = AsyncMock(side_effect=[UNKNOWN_REQUEST_ID, BAD_GATEWAY, _order_payload(id=999)])
        await self._create()
        order = self.exchange.in_flight_orders["haveliBBIR1"]
        self.assertEqual("999", order.exchange_order_id)
        self.assertEqual(OrderState.OPEN, order.current_state)

    async def test_order_stays_pending_while_its_outcome_cannot_be_looked_up(self):
        self.exchange._api_post = AsyncMock(side_effect=BAD_GATEWAY)
        self.exchange._api_get = AsyncMock(side_effect=BAD_GATEWAY)
        await self._create()
        order = self.exchange.in_flight_orders["haveliBBIR1"]
        self.assertEqual(OrderState.PENDING_CREATE, order.current_state)

        # Still tracked, so the stream or the status poll can settle it.
        self.exchange._process_order_event({"c": "haveliBBIR1", "i": 8886774, "X": "wait", "z": "0"})
        await self._settle()
        self.assertEqual("8886774", order.exchange_order_id)
        self.assertEqual(OrderState.OPEN, order.current_state)

    async def test_order_the_stream_finds_first_is_not_looked_up_again(self):
        self.exchange._api_post = AsyncMock(side_effect=BAD_GATEWAY)

        async def stream_answers_first(**kwargs):
            self.exchange._process_order_event({"c": "haveliBBIR1", "i": 8886774, "X": "wait", "z": "0"})
            raise UNKNOWN_REQUEST_ID

        self.exchange._api_get = AsyncMock(side_effect=stream_answers_first)
        await self._create()
        self.assertEqual(1, self.exchange._api_get.call_count)
        self.assertEqual("8886774", self.exchange.in_flight_orders["haveliBBIR1"].exchange_order_id)

    async def test_status_poll_does_not_give_up_an_unconfirmed_order(self):
        order = self._track()
        self.exchange._api_get = AsyncMock(side_effect=UNKNOWN_REQUEST_ID)
        self.exchange._unconfirmed_orders.add(order.client_order_id)
        for _ in range(5):
            await self.exchange._update_orders()
        self.assertIn(order.client_order_id, self.exchange.in_flight_orders)

        self.exchange._unconfirmed_orders.clear()
        for _ in range(5):
            await self.exchange._update_orders()
        self.assertNotIn(order.client_order_id, self.exchange.in_flight_orders)

    def test_which_create_errors_leave_the_outcome_unknown(self):
        def proxy_error():
            from aiohttp_socks import ProxyConnectionError
            return ProxyConnectionError("Couldn't connect to proxy")

        not_connected = aiohttp.ClientConnectorError(None, OSError("refused"))
        for error in (BAD_GATEWAY, asyncio.TimeoutError(), aiohttp.ServerDisconnectedError(),
                      aiohttp.ClientPayloadError("Response payload is not completed"),
                      aiohttp.ContentTypeError(MagicMock(), (), message="unexpected mimetype: text/html"),
                      ValueError("Expecting value: line 1 column 1 (char 0)"),
                      IOError('HTTP status is 400. Error: {"code":3018,"message":"requestId already used."}')):
            self.assertTrue(self.exchange._is_outcome_unknown(error), repr(error))
        for error in (not_connected, proxy_error(),
                      IOError('HTTP status is 400. Error: {"code":3204,"message":"No balance."}'),
                      IOError('HTTP status is 429. Error: {"code":2136,"message":"Too many api request"}')):
            self.assertFalse(self.exchange._is_outcome_unknown(error), repr(error))

    async def test_create_with_a_cut_off_or_unreadable_reply_is_looked_up(self):
        for number, reply in enumerate((aiohttp.ClientPayloadError("Response payload is not completed"),
                                        ValueError("Expecting value"), [{}], [None])):
            order_id = f"haveliBBIR{number}"
            self.exchange._api_post = AsyncMock(side_effect=reply)
            self.exchange._api_get = AsyncMock(return_value=_order_payload(id=100 + number, status="WAIT"))
            await self._create(order_id)
            self.assertEqual(str(100 + number), self.exchange.in_flight_orders[order_id].exchange_order_id)

    async def test_market_order_above_the_market_limit_is_refused_before_sending(self):
        # exchangeInfo: 50 BTC for LIMIT orders, 25 for MARKET ones.
        self.assertEqual(Decimal("25"), self.exchange.max_market_order_size("BTC-INR"))
        self.assertIsNone(self.exchange.max_market_order_size("DOGE-INR"))
        self.exchange._api_post = AsyncMock(return_value=_order_payload())
        for amount, order_type, sent in (("30", OrderType.MARKET, False), ("25", OrderType.MARKET, True),
                                         ("30", OrderType.LIMIT, True)):
            self.exchange._api_post.reset_mock()
            place = self.exchange._place_order(
                order_id="haveliBBIR11", trading_pair=self.trading_pair, amount=Decimal(amount),
                trade_type=TradeType.BUY, order_type=order_type, price=Decimal("5700000"),
                position_action=PositionAction.OPEN)
            if sent:
                await place
            else:
                with self.assertRaisesRegex(ValueError, "maximum of 25"):
                    await place
            self.assertEqual(sent, self.exchange._api_post.called)

    async def test_client_errors_are_not_looked_up(self):
        self.exchange._api_post = AsyncMock(side_effect=IOError(
            'Error executing request POST x. HTTP status is 400. Error: {"code":3204,"message":"You don\'t have '
            'enough balance in your Futures wallet to place this order."}'))
        self.exchange._api_get = AsyncMock()
        with self.assertRaises(IOError):
            await self.exchange._place_order(
                order_id="haveliBBIR9", trading_pair=self.trading_pair, amount=Decimal("0.01"),
                trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5700000"),
                position_action=PositionAction.OPEN)
        self.exchange._api_get.assert_not_called()

    async def test_rejected_create_fails_the_order(self):
        self.exchange._api_post = AsyncMock(return_value=_order_payload(status="REJECT"))
        with self.assertRaises(IOError):
            await self.exchange._place_order(
                order_id="haveliBBIR10", trading_pair=self.trading_pair, amount=Decimal("0.01"),
                trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5700000"),
                position_action=PositionAction.OPEN)

    def _place_together(self, count):
        """Ask for `count` orders at the same moment, as a strategy quoting several levels does."""
        return [asyncio.create_task(self.exchange._place_order(
            order_id=f"haveliBBIR{n}", trading_pair=self.trading_pair, amount=Decimal("0.01"),
            trade_type=TradeType.BUY, order_type=OrderType.LIMIT, price=Decimal("5700000"),
            position_action=PositionAction.OPEN)) for n in range(count)]

    async def test_orders_placed_together_are_sent_one_at_a_time(self):
        # WazirX accepts one of several simultaneous creates and answers the others 409 / 3504.
        in_flight, sent = 0, []

        async def one_at_a_time(**kwargs):
            nonlocal in_flight
            if in_flight:
                raise IOError('HTTP status is 409. Error: {"message":"We couldn\'t confirm this request.","code":3504}')
            in_flight += 1
            sent.append(kwargs["data"]["requestId"])
            await asyncio.sleep(0.01)
            in_flight -= 1
            return _order_payload(id=len(sent))

        self.exchange._api_post = one_at_a_time
        results = await asyncio.gather(*self._place_together(4))

        self.assertEqual(["1", "2", "3", "4"], [exchange_order_id for exchange_order_id, _ in results])
        self.assertEqual([f"haveliBBIR{n}" for n in range(4)], sent)

    async def test_a_failed_create_does_not_hold_back_the_next_one(self):
        self.exchange._api_post = AsyncMock(side_effect=[
            IOError('HTTP status is 400. Error: {"code":3204,"message":"No balance."}'), _order_payload(id=2)])
        failed, placed = await asyncio.gather(*self._place_together(2), return_exceptions=True)
        self.assertIsInstance(failed, IOError)
        self.assertEqual("2", placed[0])
        self.assertFalse(self.exchange._create_order_lock.locked())

    async def test_a_hanging_create_holds_back_the_others_only_briefly(self):
        answer = asyncio.Event()

        async def first_one_hangs(**kwargs):
            if kwargs["data"]["requestId"] == "haveliBBIR0":
                await answer.wait()
            return _order_payload()

        self.exchange._api_post = first_one_hangs
        with patch.object(CONSTANTS, "CREATE_ORDER_MAX_HOLD", 0.05):
            hanging, *others = self._place_together(3)
            await asyncio.wait_for(asyncio.gather(*others), timeout=2)
            self.assertFalse(hanging.done())
            answer.set()
            await hanging  # its late reply must not release a turn that is no longer its own
        self.assertFalse(self.exchange._create_order_lock.locked())

    async def _queue_behind_a_slow_create(self, answer):
        """haveliBBIR0 has been sent and awaits `answer`; haveliBBIR1 waits for its turn. Returns the ids sent."""
        await self._load_rules()
        sent = []

        async def reply_later(**kwargs):
            sent.append(kwargs["data"]["requestId"])
            await answer.wait()
            return _order_payload(id=len(sent))

        self.exchange._api_post = reply_later
        self._creates = [asyncio.create_task(self._create(f"haveliBBIR{n}")) for n in range(2)]
        await self._settle()
        self.assertEqual(["haveliBBIR0"], sent)
        return sent

    async def test_order_cancelled_in_the_queue_is_never_sent(self):
        endings = EventLogger()
        self.exchange.add_listener(MarketEvent.OrderCancelled, endings)
        self.exchange.add_listener(MarketEvent.OrderFailure, endings)
        answer = asyncio.Event()
        sent = await self._queue_behind_a_slow_create(answer)
        self.exchange._api_delete = AsyncMock()

        self.assertEqual("haveliBBIR1", await self.exchange._execute_cancel(self.trading_pair, "haveliBBIR1"))
        self.assertEqual(OrderState.CANCELED, self._state())
        self.exchange._api_delete.assert_not_called()

        answer.set()
        await asyncio.gather(*self._creates)
        self.assertEqual(["haveliBBIR0"], sent)
        self.assertEqual(["haveliBBIR1"], [event.order_id for event in endings.event_log])  # one ending, not two

    async def test_queued_orders_are_not_sent_once_the_network_stops(self):
        answer = asyncio.Event()
        sent = await self._queue_behind_a_slow_create(answer)
        await self.exchange.stop_network()
        answer.set()
        await asyncio.gather(*self._creates)
        self.assertEqual(["haveliBBIR0"], sent)
        self.assertEqual(OrderState.FAILED, self._state())

    async def test_cancel_all_leaves_nothing_behind(self):
        # A bot stop: one create is on its way, so WazirX does not know its id yet, and one is queued.
        answer = asyncio.Event()
        sent = await self._queue_behind_a_slow_create(answer)
        self.exchange._api_delete = AsyncMock(side_effect=UNKNOWN_REQUEST_ID)
        results = await self.exchange.cancel_all(timeout_seconds=1)
        self.assertEqual({"haveliBBIR0": False, "haveliBBIR1": True}, {r.order_id: r.success for r in results})

        self.exchange._api_delete = AsyncMock(return_value=_order_payload(status="CANCEL"))
        answer.set()
        await asyncio.gather(*self._creates)
        self.assertEqual(["haveliBBIR0"], sent)
        self.exchange._api_delete.assert_called_once()  # sent as soon as the create was confirmed
        self.assertEqual(OrderState.PENDING_CANCEL, self._state("haveliBBIR0"))

    async def test_cancel_overtaken_by_the_create_reply_is_sent_again(self):
        order = self._track()
        self.exchange._unconfirmed_orders.add(order.client_order_id)

        async def confirmed_meanwhile(**kwargs):
            if order.client_order_id in self.exchange._unconfirmed_orders:
                self.exchange._unconfirmed_orders.discard(order.client_order_id)
                raise UNKNOWN_REQUEST_ID
            return _order_payload(status="CANCEL")

        self.exchange._api_delete = AsyncMock(side_effect=confirmed_meanwhile)
        self.assertTrue(await self.exchange._place_cancel(order.client_order_id, order))
        self.assertEqual(2, self.exchange._api_delete.call_count)

    # ---- cancel / status -----------------------------------------------------------

    async def test_cancel_by_exchange_id_leaves_the_order_pending(self):
        order = self._track(exchange_order_id="1234567")
        self.exchange._api_delete = AsyncMock(return_value=_order_payload(status="CANCEL"))

        cancelled = await self.exchange._execute_order_cancel_and_process_update(order)
        await self._settle()

        self.assertTrue(cancelled)
        self.assertEqual({"symbol": "BTCINR", "orderId": "1234567"},
                         self.exchange._api_delete.call_args.kwargs["data"])
        self.assertEqual(CONSTANTS.CANCEL_ORDER_LIMIT_ID, self.exchange._api_delete.call_args.kwargs["limit_id"])
        # Settled by the order stream / poll, not by the acknowledgement.
        self.assertEqual(OrderState.PENDING_CANCEL, order.current_state)

    async def test_cancel_by_request_id_before_the_exchange_id_is_known(self):
        order = self._track()
        self.exchange._api_delete = AsyncMock(return_value=_order_payload(status="CANCEL"))
        self.assertTrue(await self.exchange._place_cancel(order.client_order_id, order))
        self.assertEqual({"symbol": "BTCINR", "requestId": "haveliBBIR1"},
                         self.exchange._api_delete.call_args.kwargs["data"])

    async def test_cancel_with_unexpected_body_raises(self):
        order = self._track(exchange_order_id="1234567")
        self.exchange._api_delete = AsyncMock(return_value={"code": 2003, "message": "Failed to cancel order."})
        with self.assertRaises(IOError):
            await self.exchange._place_cancel(order.client_order_id, order)

    async def test_order_status_mapping(self):
        order = self._track(exchange_order_id="1234567")
        cases = [
            ("INIT", "0.000", OrderState.OPEN),
            ("WAIT", "0.000", OrderState.OPEN),
            ("WAIT", "0.004", OrderState.PARTIALLY_FILLED),
            ("DONE", "0.010", OrderState.FILLED),
            ("CANCEL", "0.004", OrderState.CANCELED),
            ("EXPIRE", "0.000", OrderState.CANCELED),
            ("REJECT", "0.000", OrderState.FAILED),
        ]
        for status, executed, expected in cases:
            self.exchange._api_get = AsyncMock(return_value=_order_payload(status=status, executedQty=executed))
            update = await self.exchange._request_order_status(order)
            self.assertEqual(expected, update.new_state, status)
            self.assertEqual("1234567", update.exchange_order_id)
        self.assertEqual({"orderId": "1234567"}, self.exchange._api_get.call_args.kwargs["params"])
        self.assertEqual(CONSTANTS.QUERY_ORDER_LIMIT_ID, self.exchange._api_get.call_args.kwargs["limit_id"])

    async def test_order_status_by_request_id_when_create_response_was_lost(self):
        order = self._track()
        self.exchange._api_get = AsyncMock(return_value=_order_payload(status="WAIT"))
        update = await self.exchange._request_order_status(order)
        self.assertEqual({"requestId": "haveliBBIR1"}, self.exchange._api_get.call_args.kwargs["params"])
        self.assertEqual("1234567", update.exchange_order_id)

    def test_error_classification(self):
        def err(code):
            return IOError(f'Error executing request. HTTP status is 400. Error: {{"code":{code},"message":"x"}}')

        self.assertTrue(self.exchange._is_order_not_found_during_status_update_error(err(2004)))
        self.assertTrue(self.exchange._is_order_not_found_during_status_update_error(err(3020)))
        self.assertTrue(self.exchange._is_order_not_found_during_cancelation_error(err(2004)))
        # "cannot be cancelled in the current state" is not proof the order is gone.
        self.assertFalse(self.exchange._is_order_not_found_during_cancelation_error(err(2194)))
        self.assertFalse(self.exchange._is_order_not_found_during_status_update_error(err(2000)))
        self.assertTrue(self.exchange._is_request_exception_related_to_time_synchronizer(err(2098)))
        self.assertFalse(self.exchange._is_request_exception_related_to_time_synchronizer(err(2005)))

    # ---- time sync ---------------------------------------------------------------------

    async def test_time_sync_runs_at_most_once_per_interval_even_after_a_failure(self):
        from unittest.mock import patch

        now = [1000.0]
        self.exchange._time = lambda: now[0]
        target = "hummingbot.connector.exchange_py_base.ExchangePyBase._update_time_synchronizer"
        with patch(target, new=AsyncMock(side_effect=IOError("HTTP status is 429"))) as base_sync:
            with self.assertRaises(IOError):
                await self.exchange._update_time_synchronizer()
            # The status loop retries ~0.5s later; that must not hit /fapi/v1/time again.
            now[0] += 0.5
            await self.exchange._update_time_synchronizer()
            self.assertEqual(1, base_sync.call_count)

            base_sync.side_effect = None
            now[0] += CONSTANTS.TIME_SYNC_INTERVAL
            await self.exchange._update_time_synchronizer()
            self.assertEqual(2, base_sync.call_count)

    async def test_recv_window_rejection_forces_a_resync(self):
        from unittest.mock import patch

        now = [1000.0]
        self.exchange._time = lambda: now[0]
        target = "hummingbot.connector.exchange_py_base.ExchangePyBase._update_time_synchronizer"
        with patch(target, new=AsyncMock()) as base_sync:
            await self.exchange._update_time_synchronizer()
            now[0] += 1
            error = IOError('HTTP status is 400. Error: {"code":2098,"message":"Request out of receiving window."}')
            self.assertTrue(self.exchange._is_request_exception_related_to_time_synchronizer(error))
            await self.exchange._update_time_synchronizer()
            self.assertEqual(2, base_sync.call_count)

    def test_recv_window_rejection_drops_the_old_clock_samples(self):
        # The offset averages the last samples; keeping the one that caused the 2098
        # made the immediate retry fail as well.
        synchronizer = self.exchange._time_synchronizer
        synchronizer.add_time_offset_ms_sample(1500.0)
        other = IOError('HTTP status is 400. Error: {"code":2005,"message":"Signature is incorrect."}')
        self.assertFalse(self.exchange._is_request_exception_related_to_time_synchronizer(other))
        self.assertEqual(1, len(synchronizer._time_offset_ms))

        error = IOError('HTTP status is 400. Error: {"code":2098,"message":"Request out of receiving window."}')
        self.assertTrue(self.exchange._is_request_exception_related_to_time_synchronizer(error))
        self.assertEqual(0, len(synchronizer._time_offset_ms))

    # ---- fills -----------------------------------------------------------------------

    async def test_trade_updates_from_user_trades(self):
        order = self._track(exchange_order_id="1234567")
        self.exchange._api_get = AsyncMock(return_value=[
            {"symbol": "BTCINR", "id": 88001, "orderId": 1234567, "side": "BUY", "price": "5700000.00",
             "qty": "0.004", "realizedPnl": "0", "quoteQty": "22800.00", "commission": "9.12",
             "commissionAsset": "INR", "createdTime": 1781891824866, "buyer": True, "maker": True},
            {"symbol": "BTCINR", "id": 88002, "orderId": 7654321, "side": "BUY", "price": "1", "qty": "1",
             "commission": "0", "commissionAsset": "INR", "createdTime": 1781891824866},
        ])
        updates = await self.exchange._all_trade_updates_for_order(order)

        self.assertEqual(1, len(updates))
        update = updates[0]
        self.assertEqual("88001", update.trade_id)
        self.assertEqual(Decimal("0.004"), update.fill_base_amount)
        self.assertEqual(Decimal("22800.000"), update.fill_quote_amount)
        self.assertEqual("INR", update.fee.flat_fees[0].token)
        self.assertEqual(Decimal("9.12"), update.fee.flat_fees[0].amount)
        self.assertEqual({"symbol": "BTCINR", "orderId": "1234567", "limit": 1000},
                         self.exchange._api_get.call_args.kwargs["params"])

    async def test_no_fill_lookup_without_exchange_id(self):
        order = self._track()
        self.exchange._api_get = AsyncMock()
        self.assertEqual([], await self.exchange._all_trade_updates_for_order(order))
        self.exchange._api_get.assert_not_called()

    # ---- balances ---------------------------------------------------------------------

    async def test_balances_from_the_futures_wallet(self):
        self.exchange._account_balances["OLD"] = Decimal("1")
        self.exchange._account_available_balances["OLD"] = Decimal("1")
        self.exchange._api_get = AsyncMock(return_value={"futures": [
            {"asset": "inr", "free": "5000.00", "locked": "250.50"}]})

        await self.exchange._update_balances()

        self.assertEqual({"wallets": "futures"}, self.exchange._api_get.call_args.kwargs["params"])
        self.assertEqual(Decimal("5000.00"), self.exchange.available_balances["INR"])
        self.assertEqual(Decimal("5250.50"), self.exchange.get_all_balances()["INR"])
        self.assertNotIn("OLD", self.exchange.get_all_balances())
        # No USDT-quoted pair configured, so no derived row.
        self.assertNotIn("USDT", self.exchange.get_all_balances())

    async def test_usdt_quoted_pair_gets_the_inr_wallet_at_the_margin_rate(self):
        exchange = self._make_exchange(["BTC-USDT"])
        exchange._api_get = AsyncMock(return_value={"futures": [
            {"asset": "inr", "free": "10200", "locked": "1020"}]})

        await exchange._update_balances()

        self.assertEqual(Decimal("10200"), exchange.available_balances["INR"])
        self.assertEqual(Decimal("100"), exchange.available_balances["USDT"])
        self.assertEqual(Decimal("110"), exchange.get_all_balances()["USDT"])

    async def test_missing_futures_wallet_raises(self):
        self.exchange._api_get = AsyncMock(return_value={"spot": []})
        with self.assertRaises(IOError):
            await self.exchange._update_balances()

    async def test_balance_stream_frame_is_partial(self):
        exchange = self._make_exchange(["BTC-USDT"])
        exchange._api_get = AsyncMock(return_value={"futures": [
            {"asset": "inr", "free": "10200", "locked": "0"}, {"asset": "btc", "free": "1", "locked": "0"}]})
        await exchange._update_balances()

        exchange._apply_wallet_rows([{"a": "inr", "b": "5100", "l": "5100"}], full_snapshot=False)

        self.assertEqual(Decimal("5100"), exchange.available_balances["INR"])
        self.assertEqual(Decimal("10200"), exchange.get_all_balances()["INR"])
        self.assertIn("BTC", exchange.get_all_balances())
        self.assertEqual(Decimal("50"), exchange.available_balances["USDT"])

    async def test_stream_frame_does_not_replace_a_native_balance_by_a_derived_one(self):
        exchange = self._make_exchange(["BTC-USDT"])
        inr_frame = [{"a": "inr", "b": "5100", "l": "0"}]
        for native, expected in (("7", ("7", "7")), ("0", ("100", "50"))):
            exchange._api_get = AsyncMock(return_value={"futures": [
                {"asset": "inr", "free": "10200", "locked": "0"}, {"asset": "usdt", "free": native, "locked": "0"}]})
            await exchange._update_balances()
            after_read = exchange.available_balances["USDT"]
            exchange._apply_wallet_rows(inr_frame, full_snapshot=False)
            self.assertEqual(tuple(map(Decimal, expected)), (after_read, exchange.available_balances["USDT"]))

    # ---- positions --------------------------------------------------------------------

    async def test_update_positions(self):
        exchange = self._make_exchange(["BTC-INR", "DOGE-INR"])
        exchange._perpetual_trading.set_position("ETH-INR", Position(
            trading_pair="ETH-INR", position_side=PositionSide.LONG, unrealized_pnl=Decimal("0"),
            entry_price=Decimal("1"), amount=Decimal("1"), leverage=Decimal("1")))
        exchange._api_get = AsyncMock(return_value=[
            {"id": 12345, "symbol": "BTCINR", "positionAmt": "0.015", "positionType": "LONG",
             "entryPrice": "5600000.00", "markPrice": "5750000.50", "liquidationPrice": "5100000.00",
             "leverage": "10", "marginType": "ISOLATED", "margin": "8400.00", "marginAsset": "INR"},
            {"id": 12346, "symbol": "DOGEINR", "positionAmt": "100", "positionType": "SHORT",
             "entryPrice": "9.000", "markPrice": "8.500", "leverage": "5"},
        ])

        await exchange._update_positions()

        positions = exchange.account_positions
        self.assertEqual({"BTC-INR", "DOGE-INR"}, set(positions))
        long = positions["BTC-INR"]
        self.assertEqual(PositionSide.LONG, long.position_side)
        self.assertEqual(Decimal("0.015"), long.amount)
        self.assertEqual(Decimal("0.015") * Decimal("150000.50"), long.unrealized_pnl)
        self.assertEqual(Decimal("10"), long.leverage)
        short = positions["DOGE-INR"]
        self.assertEqual(Decimal("-100"), short.amount)
        self.assertEqual(Decimal("50.000"), short.unrealized_pnl)
        self.assertEqual({"BTC-INR": 12345, "DOGE-INR": 12346}, exchange._position_ids)

    async def test_position_stream_open_then_closed(self):
        self.exchange._perpetual_trading.initialize_funding_info(FundingInfo(
            trading_pair=self.trading_pair, index_price=Decimal("5700000"), mark_price=Decimal("5700000"),
            next_funding_utc_timestamp=0, rate=Decimal("0")))
        event = {"e": "positionUpdate", "E": 1568879465651, "s": "btcinr", "ep": "5600000.00", "l": 10,
                 "lp": "5100000.00", "m": "8400.00", "ma": "inr", "i": 12345, "X": "open", "ps": "long",
                 "rp": "0", "q": "0.015", "S": "0.015", "atu": False}

        await self.exchange._process_position_event(event)
        position = self.exchange.account_positions[self.trading_pair]
        self.assertEqual(Decimal("0.015"), position.amount)
        self.assertEqual(Decimal("1500.000"), position.unrealized_pnl)
        self.assertEqual(12345, self.exchange._position_ids[self.trading_pair])

        await self.exchange._process_position_event({**event, "X": "closed", "q": "0"})
        self.assertNotIn(self.trading_pair, self.exchange.account_positions)
        self.assertNotIn(self.trading_pair, self.exchange._position_ids)

    async def _update_positions_with_event_in_flight(self, reply, event):
        """The stream reports `event` after positionRisk was asked and before it answers with `reply`."""
        async def stream_overtakes(**kwargs):
            await self.exchange._process_position_event(event)
            return reply

        self.exchange._api_get = stream_overtakes
        await self.exchange._update_positions()

    async def test_older_position_reply_does_not_undo_the_stream(self):
        opened = {"s": "btcinr", "ep": "5600000", "l": 10, "i": 12345, "X": "open", "ps": "long", "q": "0.015"}
        old_row = {"id": 12345, "symbol": "BTCINR", "positionAmt": "0.005", "positionType": "LONG",
                   "entryPrice": "5600000", "markPrice": "5600000", "leverage": "10"}

        # Opened, then grown, while the request was out.
        for reply in ([], [old_row]):
            await self._update_positions_with_event_in_flight(reply, opened)
            self.assertEqual(Decimal("0.015"), self.exchange.account_positions[self.trading_pair].amount)
            self.assertEqual(12345, self.exchange._position_ids[self.trading_pair])

        # Closed while the request was out.
        await self._update_positions_with_event_in_flight([old_row], {**opened, "X": "closed", "q": "0"})
        self.assertNotIn(self.trading_pair, self.exchange.account_positions)

        # The next poll started after the stream's last word, so it counts again.
        self.exchange._api_get = AsyncMock(return_value=[old_row])
        await self.exchange._update_positions()
        self.assertEqual(Decimal("0.005"), self.exchange.account_positions[self.trading_pair].amount)
        self.exchange._api_get = AsyncMock(return_value=[])
        await self.exchange._update_positions()
        self.assertNotIn(self.trading_pair, self.exchange.account_positions)

    async def test_leverage_is_validated_locally(self):
        self.assertEqual((True, ""), await self.exchange._set_trading_pair_leverage("BTC-INR", 20))
        success, message = await self.exchange._set_trading_pair_leverage("DOGE-INR", 100)
        self.assertFalse(success)
        self.assertIn("75x", message)
        self.assertFalse((await self.exchange._set_trading_pair_leverage("BTC-INR", 0))[0])

    async def test_only_oneway_mode(self):
        self.assertEqual((True, ""), await self.exchange._trading_pair_position_mode_set(
            PositionMode.ONEWAY, self.trading_pair))
        self.assertFalse((await self.exchange._trading_pair_position_mode_set(
            PositionMode.HEDGE, self.trading_pair))[0])

    # ---- user stream ------------------------------------------------------------------

    async def test_order_stream_matches_by_client_id_and_records_the_exchange_id(self):
        order = self._track()
        frame = {"e": "orderUpdate", "E": 1568879465651, "s": "btcinr", "S": "buy", "o": "limit", "q": "0.010",
                 "p": "5700000", "ap": "5700000", "X": "wait", "i": 8886774, "c": "haveliBBIR1", "z": "0.004",
                 "rq": "0.006", "pi": 12345, "lv": 10, "st": "primary"}

        self.exchange._process_order_event(frame)
        # Recorded synchronously so a fill keyed by exchange id can match at once.
        self.assertEqual("8886774", order.exchange_order_id)
        await self._settle()
        self.assertEqual(OrderState.PARTIALLY_FILLED, order.current_state)
        self.assertEqual(12345, self.exchange._position_ids[self.trading_pair])

    async def test_order_stream_ignores_foreign_orders(self):
        self._track()
        self.exchange._process_order_event({"X": "wait", "i": 1, "c": "someoneElse"})
        await self._settle()
        self.assertEqual(OrderState.PENDING_CREATE,
                         self.exchange._order_tracker.fetch_order("haveliBBIR1").current_state)

    async def test_own_trade_stream_books_the_fill(self):
        order = self._track(exchange_order_id="8886774")
        self.exchange._process_trade_event({
            "e": "ownTrade", "E": 1568879465651, "i": 778, "t": 1568879465650, "s": "btcinr", "S": "buy",
            "p": "5700000", "q": "0.004", "f": "9.12", "rp": "0", "o": 8886774, "m": True, "pi": "12345",
            "T": "limit", "fc": "inr", "r": "maker", "dt": "Limit"})
        self.assertEqual(Decimal("0.004"), order.executed_amount_base)
        fill = order.order_fills["778"]
        self.assertEqual("INR", fill.fee.flat_fees[0].token)
        self.assertEqual(Decimal("9.12"), fill.fee.flat_fees[0].amount)

    async def test_fill_before_its_order_id_is_known_is_replayed(self):
        order = self._track()
        self.exchange._process_trade_event({
            "i": 779, "t": 1568879465650, "p": "5700000", "q": "0.010", "f": "22.8", "fc": "inr", "o": 8886775})
        self.assertEqual(1, len(self.exchange._pending_trade_events))
        self.assertEqual(Decimal("0"), order.executed_amount_base)

        self.exchange._process_order_event({"X": "wait", "i": 8886775, "c": "haveliBBIR1", "z": "0"})
        for _ in range(20):
            await asyncio.sleep(CONSTANTS.PENDING_TRADE_EVENT_RETRY_INTERVAL / 4)
            if not self.exchange._pending_trade_events:
                break

        self.assertEqual(Decimal("0.010"), order.executed_amount_base)
        self.assertEqual([], self.exchange._pending_trade_events)

    async def test_fill_for_an_unrelated_order_is_not_buffered(self):
        self._track(exchange_order_id="1")
        self.exchange._process_trade_event({"i": 1, "p": "1", "q": "1", "o": 999})
        self.assertEqual([], self.exchange._pending_trade_events)

    async def test_user_stream_dispatch(self):
        exchange = self._make_exchange(["BTC-USDT"])
        exchange._account_balances["INR"] = Decimal("0")
        events = [
            {"stream": "outboundAccountPosition",
             "data": {"e": "outboundAccountPosition", "E": 1, "B": [{"a": "inr", "b": "1020", "l": "0"}]}},
            {"stream": "positionUpdate",
             "data": {"s": "btcusdt", "ep": "84000", "l": 5, "i": 5, "X": "open", "ps": "short", "q": "0.002"}},
        ]

        async def _iter():
            for event in events:
                yield event

        exchange._iter_user_event_queue = _iter
        await exchange._user_stream_event_listener()

        self.assertEqual(Decimal("1020"), exchange.available_balances["INR"])
        self.assertEqual(Decimal("10"), exchange.available_balances["USDT"])
        self.assertEqual(Decimal("-0.002"), exchange.account_positions["BTC-USDT"].amount)

    # ---- funding / prices -------------------------------------------------------------

    async def test_build_funding_info(self):
        self.exchange._api_get = AsyncMock(return_value={
            "E": 1, "T": 1, "symbol": "BTCINR", "markPrice": "8031148", "indexPrice": "8035595",
            "estimatedSettlePrice": "8038642", "lastFundingRate": "-0.000042003", "nextFundingTime": 1791388800000,
            "time": 1})
        info = await self.exchange.build_funding_info(self.trading_pair)
        self.assertEqual(Decimal("8031148"), info.mark_price)
        self.assertEqual(Decimal("8035595"), info.index_price)
        self.assertEqual(Decimal("-0.000042003"), info.rate)
        self.assertEqual(1791388800, info.next_funding_utc_timestamp)
        self.assertEqual({"symbol": "BTCINR"}, self.exchange._api_get.call_args.kwargs["params"])

    async def test_funding_info_without_mark_price_raises(self):
        self.exchange._api_get = AsyncMock(return_value={"symbol": "BTCINR", "markPrice": "0"})
        with self.assertRaises(ValueError):
            await self.exchange.build_funding_info(self.trading_pair)

    async def test_last_funding_payment(self):
        self.exchange._api_get = AsyncMock(return_value=[])
        self.assertEqual((0, Decimal("-1"), Decimal("-1")),
                         await self.exchange._fetch_last_fee_payment(self.trading_pair))
        self.assertEqual({"symbol": "BTCINR", "incomeType": "FUNDING_FEE", "limit": 1},
                         self.exchange._api_get.call_args.kwargs["params"])

        self.exchange._perpetual_trading.initialize_funding_info(FundingInfo(
            trading_pair=self.trading_pair, index_price=Decimal("1"), mark_price=Decimal("1"),
            next_funding_utc_timestamp=0, rate=Decimal("0.0001")))
        self.exchange._api_get = AsyncMock(return_value=[
            {"id": 5012, "time": 1781891824866, "amount": "-0.52", "asset": "inr", "symbol": "BTCINR",
             "type": "FUNDING_FEE", "contractType": "PERPETUAL", "positionId": "pos-123"}])
        timestamp, rate, amount = await self.exchange._fetch_last_fee_payment(self.trading_pair)
        self.assertAlmostEqual(1781891824.866, timestamp, places=3)
        self.assertEqual(Decimal("0.0001"), rate)
        self.assertEqual(Decimal("-0.52"), amount)

    async def test_last_traded_prices_use_one_call(self):
        self.exchange._api_get = AsyncMock(return_value=[
            {"symbol": "BTCINR", "lastPrice": "8030248", "volume": "1176846891522"},
            {"symbol": "DOGEINR", "lastPrice": "8.605", "volume": "51244703646.894"},
            {"symbol": "UNLISTEDINR", "lastPrice": "1"},
        ])
        prices = await self.exchange.get_last_traded_prices(["BTC-INR", "DOGE-INR"])
        self.assertEqual({"BTC-INR": 8030248.0, "DOGE-INR": 8.605}, prices)
        self.assertEqual(1, self.exchange._api_get.call_count)

    async def test_last_traded_price_for_one_pair(self):
        self.exchange._api_get = AsyncMock(return_value={"symbol": "BTCINR", "lastPrice": "8030248"})
        self.assertEqual(8030248.0, await self.exchange._get_last_traded_price(self.trading_pair))
        self.exchange._api_get = AsyncMock(return_value={"symbol": "BTCINR"})
        with self.assertRaises(ValueError):
            await self.exchange._get_last_traded_price(self.trading_pair)
