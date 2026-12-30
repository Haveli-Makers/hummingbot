import asyncio
import logging
import time
from decimal import Decimal
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

from bidict import bidict

from hummingbot.connector.client_order_tracker import ClientOrderTracker
from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.exchange.coinswitch import (
    coinswitch_constants as CONSTANTS,
    coinswitch_web_utils as web_utils,
)
from hummingbot.connector.exchange.coinswitch.coinswitch_api_order_book_data_source import (
    CoinswitchAPIOrderBookDataSource,
)
from hummingbot.connector.exchange.coinswitch.coinswitch_api_user_stream_data_source import (
    CoinswitchAPIUserStreamDataSource,
)
from hummingbot.connector.exchange.coinswitch.coinswitch_auth import CoinswitchAuth
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.connector.utils import combine_to_hb_trading_pair
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderUpdate, TradeUpdate
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.trade_fee import DeductedFromReturnsTradeFee, TokenAmount, TradeFeeBase
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory

_logger = logging.getLogger(__name__)


class CoinswitchOrderTracker(ClientOrderTracker):
    """
    Keeps one fill source per order. The /orderupdates socket and the REST order endpoint report the same
    executions under different ids (a cumulative-keyed synthetic id against the venue's trade_id), which the
    trade-id dedup can't match. Once the socket has recorded a fill for an order, its REST trades are dropped
    here, and the socket's cumulative ``z`` reports the rest of the order. Every REST path applies trades through
    ``process_trade_update``: the status poll, and any direct caller of _all_trade_updates_for_order, which itself
    still reports what REST says. The socket path uses ``process_websocket_trade_update``.
    """

    def __init__(self, connector, websocket_fill_order_ids: set):
        super().__init__(connector=connector)
        self._websocket_fill_order_ids = websocket_fill_order_ids

    def process_trade_update(self, trade_update: TradeUpdate):
        if trade_update.exchange_order_id in self._websocket_fill_order_ids:
            return
        super().process_trade_update(trade_update)

    def process_websocket_trade_update(self, trade_update: TradeUpdate):
        super().process_trade_update(trade_update)


class CoinswitchExchange(ExchangePyBase):
    UPDATE_ORDER_STATUS_MIN_INTERVAL = 10.0
    web_utils = web_utils
    # How long an unmatched order frame is held waiting for its placement response.
    DEFERRED_ORDER_FRAME_TTL = 15.0

    def __init__(self,
                 coinswitch_api_key: str,
                 coinswitch_api_secret: str,
                 balance_asset_limit: Optional[Dict[str, Dict[str, Decimal]]] = None,
                 rate_limits_share_pct: Decimal = Decimal("100"),
                 trading_pairs: Optional[List[str]] = None,
                 trading_required: bool = True,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN,
                 exchange: str = CONSTANTS.DEFAULT_EXCHANGE,
                 ):
        """
        Initialize the CoinSwitch exchange connector.

        Args:
            coinswitch_api_key: API key for CoinSwitch
            coinswitch_api_secret: API secret for CoinSwitch
            balance_asset_limit: Optional balance limits
            rate_limits_share_pct: Rate limit percentage
            trading_pairs: List of trading pairs
            trading_required: Whether trading is required
            domain: API domain (default: com)
            exchange: Exchange to use (coinswitchx, wazirx, c2c1, c2c2)
        """
        self.api_key = coinswitch_api_key
        self.secret_key = coinswitch_api_secret
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs
        self._exchange = exchange
        self._last_trades_poll_timestamp = 1.0
        # Order frames whose exchange_order_id was not yet tracked when they arrived.
        # A marketable order can be executed and pushed on /orderupdates BEFORE the
        # REST place_order response returns and sets exchange_order_id, and CoinSwitch
        # has no per-order trades endpoint to re-deliver that fill — so the frame is
        # held here and replayed rather than dropped. {exchange_order_id: (deadline, frame)}
        self._deferred_order_frames: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        # The fill source of each order, by exchange order id. The socket and REST report the same
        # execution under two id spaces that can't dedup, so each order keeps whichever recorded its
        # first fill: REST (the socket then stops synthesizing for it) or the socket (the order
        # tracker then drops its REST trades). Set before super().__init__, which creates the tracker.
        self._rest_fill_order_ids: set = set()
        self._websocket_fill_order_ids: set = set()

        super().__init__(balance_asset_limit, rate_limits_share_pct)

    @staticmethod
    def coinswitch_order_type(order_type: OrderType) -> str:
        """Convert Hummingbot OrderType to CoinSwitch order type string."""
        return CONSTANTS.ORDER_TYPE_LIMIT

    @staticmethod
    def to_hb_order_type(coinswitch_type: str) -> OrderType:
        """Convert CoinSwitch order type string to Hummingbot OrderType."""
        return OrderType.LIMIT

    async def get_all_pairs_prices(self) -> Dict[str, Any]:
        """
        Get all trading pairs prices from CoinSwitch.
        Returns:
            Dictionary with ticker data
        """
        params = {"exchange": self._exchange}
        response = await self._api_get(
            path_url=CONSTANTS.TICKER_ALL_PATH_URL,
            params=params,
            is_auth_required=True,
        )
        return response

    async def get_all_24h_volume_tickers(self, trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetch 24h volume ticker data from CoinSwitch.
        """
        params = {"exchange": self._exchange}
        results: List[Dict[str, Any]] = []

        response = await self._api_get(
            path_url=CONSTANTS.TICKER_ALL_PATH_URL,
            params=params,
            is_auth_required=True,
        )
        if response and "data" in response:
            if trading_pairs:
                requested = {f"{tp.split('-', 1)[0]}/{tp.split('-', 1)[1]}".upper() for tp in trading_pairs}
                found = {symbol.upper() for symbol in response["data"]}
                for sym in requested:
                    if sym not in found:
                        self.logger().warning(f"Skipping {sym}: symbol not found on {self.name}")
                for symbol, ticker in response["data"].items():
                    if symbol.upper() in requested:
                        ticker["symbol"] = symbol
                        results.append(ticker)
            else:
                for symbol, ticker in response["data"].items():
                    ticker["symbol"] = symbol
                    results.append(ticker)

        return results

    @property
    def authenticator(self):
        """Get the authenticator for API requests."""
        return CoinswitchAuth(
            api_key=self.api_key,
            secret_key=self.secret_key,
            time_provider=self._time_synchronizer
        )

    @property
    def name(self) -> str:
        """Get the connector name."""
        return "coinswitch"

    @property
    def rate_limits_rules(self):
        """Get the rate limits rules."""
        return CONSTANTS.RATE_LIMITS

    @property
    def domain(self):
        """Get the API domain."""
        return self._domain

    @property
    def client_order_id_max_length(self):
        """Get the maximum client order ID length."""
        return CONSTANTS.MAX_ORDER_ID_LEN

    @property
    def client_order_id_prefix(self):
        """Get the client order ID prefix."""
        return CONSTANTS.HBOT_ORDER_ID_PREFIX

    @property
    def trading_rules_request_path(self):
        """Get the trading rules request path."""
        return CONSTANTS.TRADE_INFO_PATH_URL

    @property
    def trading_pairs_request_path(self):
        """Get the trading pairs request path."""
        return CONSTANTS.ACTIVE_COINS_PATH_URL

    @property
    def check_network_request_path(self):
        """Get the check network request path."""
        return CONSTANTS.PING_PATH_URL

    @property
    def trading_pairs(self) -> List[str]:
        """Get the list of trading pairs."""
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        """Whether cancel requests are synchronous in the exchange."""
        return True

    @property
    def is_trading_required(self) -> bool:
        """Whether trading is required."""
        return self._trading_required

    def supported_order_types(self) -> List[OrderType]:
        """Get supported order types. LIMIT_MAKER is treated as LIMIT on CoinSwitch."""
        return [OrderType.LIMIT, OrderType.LIMIT_MAKER]

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception) -> bool:
        """Check if exception is related to time synchronizer."""
        error_description = str(request_exception)
        is_time_synchronizer_related = "timestamp" in error_description.lower()
        return is_time_synchronizer_related

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        """Check if error is due to order not found during status update."""
        return "not found" in str(status_update_exception).lower() or "does not exist" in str(status_update_exception).lower()

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        """Check if error is due to order not found during cancellation."""
        return "not found" in str(cancelation_exception).lower() or "does not exist" in str(cancelation_exception).lower()

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        """Create web assistants factory."""
        return web_utils.build_api_factory(
            throttler=self._throttler,
            time_synchronizer=self._time_synchronizer,
            domain=self._domain,
            auth=self._auth)

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        """Create order book data source."""
        return CoinswitchAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,
            domain=self._domain,
            api_factory=self._web_assistants_factory,
            exchange=self._exchange,
        )

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        """Create user stream data source."""
        return CoinswitchAPIUserStreamDataSource(
            auth=self._auth,
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
        )

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info: Dict[str, Any]):
        """Initialize trading pair symbols from exchange info (ticker data)."""
        mapping = bidict()
        try:
            tickers_data = exchange_info.get("data", {})

            if isinstance(tickers_data, dict):
                for symbol in tickers_data.keys():
                    try:
                        if "/" in symbol:
                            parts = symbol.split("/")
                        elif "-" in symbol:
                            parts = symbol.split("-")
                        else:
                            continue

                        if len(parts) == 2:
                            base, quote = parts
                            hb_pair = combine_to_hb_trading_pair(base=base, quote=quote)
                            mapping[symbol] = hb_pair
                    except Exception as e:
                        self.logger().debug(f"Error parsing symbol {symbol}: {e}")

        except Exception as e:
            self.logger().error(f"Error initializing trading pair symbols: {e}")

        self._set_trading_pair_symbol_map(mapping)

    async def _make_trading_pairs_request(self) -> Any:
        params = {"exchange": self._exchange}
        exchange_info = await self._api_get(
            path_url=CONSTANTS.TICKER_ALL_PATH_URL,
            params=params,
            is_auth_required=True,
        )
        return exchange_info

    async def _make_trading_rules_request(self) -> Any:
        params = {"exchange": self._exchange}
        exchange_info = await self._api_get(
            path_url=CONSTANTS.TRADE_INFO_PATH_URL,
            params=params,
            is_auth_required=True,
        )
        return exchange_info

    async def _import_trading_pairs(self):
        """Import trading pairs from the exchange."""
        return []

    async def _get_trading_pairs(self) -> List[str]:
        """
        Get list of trading pairs from the exchange.
        Returns:
            List of trading pairs
        """
        try:
            params = {"exchange": self._exchange}

            response = await self._api_get(
                path_url=CONSTANTS.ACTIVE_COINS_PATH_URL,
                params=params,
                is_auth_required=True,
            )

            if response and "data" in response:
                coins = response.get("data", {}).get(self._exchange.lower(), [])
                return coins

        except Exception as e:
            self.logger().error(f"Error fetching trading pairs: {e}")

        return []

    async def _get_last_traded_prices(self, trading_pairs: List[str]) -> Dict[str, float]:
        """
        Get last traded prices for trading pairs.
        Args:
            trading_pairs: List of trading pairs
        Returns:
            Dictionary mapping trading pair to price
        """
        prices = {}

        # TODO: Optimize this by fetching all tickers and extracting prices for requested trading pairs instead of making individual requests for each pair
        for trading_pair in trading_pairs:
            try:
                try:
                    symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
                except KeyError:
                    symbol = trading_pair.replace("-", "/")
                params = {
                    "exchange": self._exchange,
                    "symbol": symbol
                }

                response = await self._api_get(
                    path_url=CONSTANTS.TICKER_PATH_URL,
                    params=params,
                    is_auth_required=True,
                )

                if response and "data" in response:
                    ticker_data = response.get("data", {})
                    ticker_key = symbol.upper()
                    if ticker_key in ticker_data:
                        ticker = ticker_data[ticker_key]
                        price = float(ticker.get("lastPrice", 0))
                        prices[trading_pair] = price

            except Exception as e:
                self.logger().warning(f"Error fetching price for {trading_pair}: {e}")

        return prices

    async def _place_order(self, order_id: str, trading_pair: str, amount: Decimal, trade_type: TradeType, order_type: OrderType, price: Decimal, **kwargs) -> Tuple[str, float]:
        """
        Place an order on the exchange.

        Args:
            order_id: Client order ID
            trading_pair: Trading pair
            amount: Order amount
            trade_type: Buy or sell
            order_type: Order type
            price: Order price

        Returns:
            Tuple of (exchange_order_id, timestamp)
        """
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)

        payload = {
            "side": CONSTANTS.SIDE_BUY if trade_type == TradeType.BUY else CONSTANTS.SIDE_SELL,
            "symbol": symbol,
            "type": CONSTANTS.ORDER_TYPE_LIMIT,
            "price": float(price),
            "quantity": float(amount),
            "exchange": self._exchange,
            "client_order_id": order_id,
        }

        order_result = await self._api_post(
            path_url=CONSTANTS.CREATE_ORDER_PATH_URL,
            data=payload,
            is_auth_required=True,
        )

        exchange_order_id = str(order_result.get("data", {}).get("order_id", order_result.get("order_id", "")))
        transact_time = float(order_result.get("data", {}).get("created_time", 0)) / 1000.0
        if transact_time == 0:
            transact_time = self._time_synchronizer.time()

        return exchange_order_id, transact_time

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder):
        """
        Cancel an order on the exchange.
        Args:
            order_id: Client order ID
            tracked_order: The tracked in-flight order
        Returns:
            True if cancelled successfully, False otherwise
        """
        cancel_data = {
            "order_id": tracked_order.exchange_order_id,
        }

        cancel_result = await self._api_delete(
            path_url=CONSTANTS.CANCEL_ORDER_PATH_URL,
            data=cancel_data,
            is_auth_required=True,
        )

        if cancel_result.get("success") or cancel_result.get("data", {}).get("status") == "CANCELLED":
            return True
        return False

    async def _get_trading_fees(self) -> Dict[str, TradeFeeBase]:
        """
        Get trading fees from the exchange.

        Returns:
            Dictionary of trading fees
        """
        trading_fees = {}

        try:
            params = {"exchange": self._exchange}

            response = await self._api_get(
                path_url=CONSTANTS.TRADING_FEE_PATH_URL,
                params=params,
                is_auth_required=True,
            )

            if response and "data" in response:
                fee_data = response.get("data", {}).get(self._exchange.lower(), {})

                for asset, fee_info in fee_data.items():
                    taker_fee = Decimal(str(fee_info.get("taker_fee_after_discount", 0)))

                    trading_fees[asset] = DeductedFromReturnsTradeFee(
                        percent=taker_fee,
                    )

        except Exception as e:
            self.logger().error(f"Error fetching trading fees: {e}")

        return trading_fees

    def _get_fee(self,
                 base_currency: str,
                 quote_currency: str,
                 order_type: OrderType,
                 order_side: TradeType,
                 amount: Decimal,
                 price: Decimal = s_decimal_NaN,
                 is_maker: Optional[bool] = None) -> TradeFeeBase:
        """
        Get fee for a trade.
        Args:
            base_currency: Base asset
            quote_currency: Quote asset
            order_type: Order type
            order_side: Buy or sell
            amount: Order amount
            price: Order price
            is_maker: Whether this is a maker order

        Returns:
            Trade fee
        """
        is_maker = is_maker or (order_type is OrderType.LIMIT_MAKER)
        return DeductedFromReturnsTradeFee(percent=self.estimate_fee_pct(is_maker))

    async def _update_balances(self) -> None:
        """Update account balances from the exchange."""
        local_asset_names = set(self._account_balances.keys())
        remote_asset_names = set()

        try:
            response = await self._api_get(
                path_url=CONSTANTS.GET_PORTFOLIO_PATH_URL,
                is_auth_required=True,
            )

            if response and "data" in response:
                balance_data = response.get("data", [])

                if isinstance(balance_data, dict):
                    balance_data = [{"currency": k, **v} if isinstance(v, dict) else {"currency": k, "main_balance": v}
                                    for k, v in balance_data.items()]

                for asset_data in balance_data:
                    if isinstance(asset_data, dict):
                        asset = asset_data.get("currency", asset_data.get("coin", "")).upper()
                        free = Decimal(str(asset_data.get("main_balance", asset_data.get("free", asset_data.get("available", 0)))))
                        locked = Decimal(str(asset_data.get("blocked_balance_order", asset_data.get("locked", asset_data.get("blocked", 0)))))
                        total = free + locked

                        if asset:
                            self._account_balances[asset] = total
                            self._account_available_balances[asset] = free
                            remote_asset_names.add(asset)

            asset_names_to_remove = local_asset_names.difference(remote_asset_names)
            for asset_name in asset_names_to_remove:
                del self._account_available_balances[asset_name]
                del self._account_balances[asset_name]

        except Exception as e:
            self.logger().error(f"Error updating balances: {e}", exc_info=True)

    async def _update_trading_fees(self):
        """
        Update trading fees from the exchange.
        """
        self._trading_fees = await self._get_trading_fees()

    async def _user_stream_event_listener(self):
        """
        Listen to user stream events and process them.
        This functions runs in background continuously processing the events received from the exchange.
        """
        async for event_message in self._iter_user_event_queue():
            try:
                event_type = event_message.get("event")

                if event_type == CONSTANTS.BALANCE_UPDATE_EVENT_TYPE:
                    # FETCH_BALANCE_UPDATES pushes a dict keyed by lowercase asset:
                    #   {"btc": {"free_balance": .., "locked_balance": ..}, "inr": {..}}
                    # (the subscribe-ack frame {"success", "message"} is skipped by
                    # the isinstance check below).
                    for asset_key, asset_val in event_message.items():
                        if asset_key == "event" or not isinstance(asset_val, dict):
                            continue
                        # Require the field to be PRESENT before writing. Defaulting a
                        # missing key to 0 means a partial frame, an envelope key, or a
                        # future rename overwrites a real cached balance with zero, and
                        # the bot then refuses to trade on a spurious "insufficient
                        # balance" until the next REST poll. Degrade to "no update".
                        if "free_balance" not in asset_val:
                            self.logger().debug(
                                f"Skipping CoinSwitch balance entry '{asset_key}': no "
                                f"free_balance field (keys={sorted(asset_val)})."
                            )
                            continue
                        asset = asset_key.upper()
                        free = Decimal(str(asset_val.get("free_balance") or "0"))
                        locked = Decimal(str(asset_val.get("locked_balance") or "0"))
                        self._account_available_balances[asset] = free
                        self._account_balances[asset] = free + locked

                elif event_type == CONSTANTS.ORDER_UPDATE_EVENT_TYPE:
                    # FETCH_ORDER_UPDATES pushes a SINGLE order frame (not a list,
                    # no "data" wrapper, no client id): X=status, i=orderId,
                    # z=cumulative filled base, v=avg exec price, p=limit price,
                    # O=updated time, E=event time.
                    status = event_message.get("X")
                    exchange_order_id = str(event_message.get("i", ""))
                    new_state = CONSTANTS.ORDER_STATE.get(status) if status else None
                    if new_state is None or not exchange_order_id:
                        continue  # subscribe ack / unknown status

                    # Replay any frames that arrived before their order was tracked,
                    # then handle this one. The status poll retries them too.
                    self._replay_deferred_frames()

                    if not self._process_order_frame(event_message):
                        # An order that has already finished is still in the fillable
                        # map: its late or repeated frames have nothing to retry.
                        if exchange_order_id in self._order_tracker.all_fillable_orders_by_exchange_order_id:
                            continue
                        # Only an order still waiting for its placement response can be
                        # missing its exchange id. With none waiting, the frame is for an
                        # order this connector didn't place (a manual order, or another
                        # bot on the same key): holding it would only retry it on every
                        # frame and warn about it 15 s later.
                        if not self._has_order_awaiting_exchange_id():
                            self.logger().debug(
                                f"Ignoring CoinSwitch order frame for {exchange_order_id}: "
                                f"not an order this connector placed.")
                            continue
                        # Not tracked yet: the /orderupdates push beat the REST
                        # place_order response that assigns exchange_order_id. Hold
                        # the frame briefly instead of dropping it — CoinSwitch has
                        # no per-order trades endpoint, so nothing would ever
                        # re-deliver this fill and the order would complete with
                        # executed_amount_base == 0. _place_order_and_process_update
                        # replays it as soon as that response lands.
                        self._defer_order_frame(exchange_order_id, event_message)

            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error("Unexpected error in user stream listener loop.", exc_info=True)
                await self._sleep(5.0)

    # ── Order-frame handling ───────────────────────────────────────────────────

    async def _place_order_and_process_update(self, order: InFlightOrder, **kwargs) -> str:
        """
        Places the order, then applies its /orderupdates frame if that frame beat this REST response and was
        deferred: a marketable order can send its only frame first, and then no later frame comes to replay it.
        """
        exchange_order_id = await super()._place_order_and_process_update(order, **kwargs)
        # The tracker applies the OPEN update above in a task of its own, so the order doesn't have its exchange
        # id yet. Give it now, before anything else runs: a frame handled before that task would otherwise not
        # match the order and be held, waiting for a later frame that a marketable order never sends.
        order.update_exchange_order_id(str(exchange_order_id))
        deferred = self._deferred_order_frames.get(str(exchange_order_id))
        if deferred is not None:
            self._process_order_frame(deferred[1])
        return exchange_order_id

    async def _update_order_status(self):
        # Held frames are retried here as well as on the next order frame, which may never come.
        self._replay_deferred_frames()
        await super()._update_order_status()

    def _replay_deferred_frames(self) -> None:
        for frame in self._due_deferred_frames():
            self._process_order_frame(frame)

    def _has_order_awaiting_exchange_id(self) -> bool:
        return any(order.exchange_order_id is None for order in self._order_tracker.active_orders.values())

    def _create_order_tracker(self) -> ClientOrderTracker:
        return CoinswitchOrderTracker(connector=self, websocket_fill_order_ids=self._websocket_fill_order_ids)

    def _remember_fill_source(self, order_ids: set, exchange_order_id: str) -> None:
        """Adds an order to a fill-source set, first forgetting orders no longer tracked: no trade can reach them."""
        order_ids.intersection_update(self._order_tracker.all_fillable_orders_by_exchange_order_id)
        order_ids.add(exchange_order_id)

    def _defer_order_frame(self, exchange_order_id: str, frame: Dict[str, Any]) -> None:
        """Hold an unmatched order frame for a short retry window (latest wins)."""
        self._deferred_order_frames[exchange_order_id] = (
            time.time() + self.DEFERRED_ORDER_FRAME_TTL, frame)

    def _due_deferred_frames(self) -> List[Dict[str, Any]]:
        """Pop deferred frames worth retrying, discarding any past their TTL."""
        now = time.time()
        due, expired = [], []
        for oid, (deadline, frame) in list(self._deferred_order_frames.items()):
            if now > deadline:
                expired.append(oid)
            else:
                due.append(frame)
        for oid in expired:
            self._deferred_order_frames.pop(oid, None)
            self.logger().warning(
                f"Discarding CoinSwitch order frame for {oid}: never matched a tracked "
                f"order within {self.DEFERRED_ORDER_FRAME_TTL}s."
            )
        return due

    def _process_order_frame(self, event_message: Dict[str, Any]) -> bool:
        """
        Apply one /orderupdates frame. Returns False if the order is not tracked yet,
        so the caller can defer and retry.
        """
        status = event_message.get("X")
        exchange_order_id = str(event_message.get("i", ""))
        new_state = CONSTANTS.ORDER_STATE.get(status) if status else None
        if new_state is None or not exchange_order_id:
            return True  # nothing actionable; do not defer

        # WS carries no client order id — match by exchange order id. The tracker
        # already maintains this map pre-indexed, which is cheaper and clearer than
        # a hand-rolled linear scan over all_updatable_orders.
        tracked_order = self._order_tracker.all_updatable_orders_by_exchange_order_id.get(
            exchange_order_id)
        if tracked_order is None:
            return False

        self._deferred_order_frames.pop(exchange_order_id, None)
        update_ts = float(event_message.get("O") or event_message.get("E") or 0) / 1000.0

        # CoinSwitch has no separate trade stream — synthesize the fill from the
        # cumulative executed qty (z), emitting only the new delta vs what's already
        # recorded. Process the fill BEFORE the order state so a terminal (EXECUTED)
        # update isn't completed with "incomplete information".
        filled_total = Decimal(str(event_message.get("z") or "0"))
        delta = filled_total - tracked_order.executed_amount_base
        # Skip synthesis once REST has proven it returns real trades for this order:
        # those carry the venue's own trade_id, which can never dedup against a
        # cumulative-keyed synthetic id, so emitting both records one execution twice.
        if delta > Decimal("0") and exchange_order_id not in self._rest_fill_order_ids:
            fill_price = self._websocket_fill_price(tracked_order, event_message, filled_total, delta)
            fee = self._synthetic_fill_fee(tracked_order)
            trade_update = TradeUpdate(
                trade_id=f"{exchange_order_id}-{filled_total}",
                client_order_id=tracked_order.client_order_id,
                exchange_order_id=exchange_order_id,
                trading_pair=tracked_order.trading_pair,
                fee=fee,
                fill_base_amount=delta,
                fill_quote_amount=delta * fill_price,
                fill_price=fill_price,
                fill_timestamp=update_ts,
            )
            self._remember_fill_source(self._websocket_fill_order_ids, exchange_order_id)
            self._order_tracker.process_websocket_trade_update(trade_update)

        order_update = OrderUpdate(
            trading_pair=tracked_order.trading_pair,
            update_timestamp=update_ts,
            new_state=new_state,
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=exchange_order_id,
        )
        self._order_tracker.process_order_update(order_update=order_update)
        return True

    @staticmethod
    def _websocket_fill_price(order: InFlightOrder, frame: Dict[str, Any],
                              filled_total: Decimal, delta: Decimal) -> Decimal:
        """
        Price of the newly filled ``delta``. ``v`` is the order's average over everything filled so far, not the
        price of the latest fill, so once part of the order is recorded the new part's price is what that average
        implies for it: (z × v − quote already recorded) / delta. That falls back to ``v`` where it can't be a
        real fill price (not positive, or past the limit), and a frame without ``v`` is priced at its limit ``p``.
        """
        average = Decimal(str(frame.get("v") or "0"))
        if average <= 0:
            return Decimal(str(frame.get("p") or "0"))
        if order.executed_amount_base <= 0:
            return average
        price = (filled_total * average - order.executed_amount_quote) / delta
        limit = order.price
        if limit.is_finite() and limit > 0:
            past_limit = price > limit if order.trade_type is TradeType.BUY else price < limit
        else:
            past_limit = False
        return average if price <= 0 or past_limit else price

    def _synthetic_fill_fee(self, order: InFlightOrder) -> TradeFeeBase:
        """
        Fee for a websocket-synthesized fill.

        The /orderupdates frame carries no commission field, so the fee is MODELLED
        from the connector's fee schema rather than left empty. Emitting a bare
        ``new_spot_fee`` with no percent and no flat_fees reports zero, which
        keeps ``order.cumulative_fee_paid`` at 0 for the whole lifetime of every
        order and silently understates costs in PnL and performance reporting —
        CoinSwitch's websocket is the only fill source, so nothing else corrects it.
        The percent alone is enough: hummingbot charges price × amount × percent for
        it, so adding the same amount as a flat fee as well would count it twice.
        """
        fee_pct = self.estimate_fee_pct(order.order_type is OrderType.LIMIT_MAKER)
        return TradeFeeBase.new_spot_fee(
            fee_schema=self.trade_fee_schema(),
            trade_type=order.trade_type,
            percent=fee_pct,
            percent_token=order.quote_asset,
        )

    async def _format_trading_rules(self, exchange_info_dict: Dict[str, Any]) -> List[TradingRule]:
        """
        Format trading rules from tradeInfo data.
        Args:
            exchange_info_dict: tradeInfo data dictionary from TRADE_INFO_PATH_URL
        Returns:
            List of trading rules
        """
        trading_rules = []
        try:
            exchange_data = exchange_info_dict.get("data", {}).get(self._exchange.lower(), {})

            for symbol, info in exchange_data.items():
                try:
                    if "/" in symbol:
                        base, quote = symbol.split("/")
                    elif "-" in symbol:
                        base, quote = symbol.split("-")
                    else:
                        continue

                    trading_pair = f"{base}-{quote}"

                    precision = info.get("precision", {})
                    quote_limits = info.get("quote", {})

                    base_precision = int(precision.get("base", 8))
                    quote_precision = int(precision.get("quote", 2))

                    step_size = Decimal(10) ** -base_precision
                    tick_size = Decimal(10) ** -quote_precision
                    min_notional = Decimal(str(quote_limits.get("min", "1")))

                    trading_rules.append(
                        TradingRule(
                            trading_pair=trading_pair,
                            min_order_size=step_size,
                            min_price_increment=tick_size,
                            min_base_amount_increment=step_size,
                            min_notional_size=min_notional,
                        )
                    )
                except Exception as e:
                    self.logger().debug(f"Error parsing trading rule for {symbol}: {e}")

        except Exception as e:
            self.logger().error(f"Error formatting trading rules: {e}")

        return trading_rules

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        """
        Get all trade updates for an order.
        """
        trade_updates = []

        if order.exchange_order_id is not None:
            try:
                params = {
                    "order_id": order.exchange_order_id,
                }

                response = await self._api_get(
                    path_url=CONSTANTS.GET_ORDER_PATH_URL,
                    params=params,
                    is_auth_required=True,
                )

                if response and "data" in response:
                    order_data = response.get("data", {})
                    trades = order_data.get("trades", [])

                    oid = str(order.exchange_order_id)
                    if (trades and oid not in self._rest_fill_order_ids
                            and oid not in self._websocket_fill_order_ids):
                        # REST returned real trades before the websocket recorded any
                        # fill for this order, so REST is its fill source from here on and
                        # the websocket stops synthesizing for it. The two id spaces
                        # cannot dedup against each other, so using both would record the
                        # same execution twice. An order the websocket already filled
                        # keeps the websocket: the order tracker drops these trades, and
                        # they are still returned as REST reports them. Today this
                        # endpoint returns nothing for CoinSwitch spot; the guard is here
                        # so a venue fix cannot silently corrupt fill accounting.
                        self.logger().info(
                            f"CoinSwitch REST trades are now available for order {oid}; using "
                            f"them as its fill source and stopping websocket fill synthesis for it."
                        )
                        self._remember_fill_source(self._rest_fill_order_ids, oid)

                    for trade in trades:
                        fee = TradeFeeBase.new_spot_fee(
                            fee_schema=self.trade_fee_schema(),
                            trade_type=order.trade_type,
                            percent_token=trade.get("fee_asset", ""),
                            flat_fees=[TokenAmount(
                                amount=Decimal(str(trade.get("fee", 0))),
                                token=trade.get("fee_asset", "")
                            )]
                        )
                        trade_update = TradeUpdate(
                            trade_id=str(trade.get("trade_id", "")),
                            client_order_id=order.client_order_id,
                            exchange_order_id=str(order.exchange_order_id),
                            trading_pair=order.trading_pair,
                            fee=fee,
                            fill_base_amount=Decimal(str(trade.get("qty", 0))),
                            fill_quote_amount=Decimal(str(trade.get("qty", 0))) * Decimal(str(trade.get("price", 0))),
                            fill_price=Decimal(str(trade.get("price", 0))),
                            fill_timestamp=float(trade.get("time", 0)) / 1000.0,
                        )
                        trade_updates.append(trade_update)

            except Exception as e:
                self.logger().error(f"Error fetching trade updates for order {order.exchange_order_id}: {e}")

        return trade_updates

    ORDERS_PAGE_SIZE = 500

    async def get_all_account_trades(self, start_time: Optional[int] = None,
                                     end_time: Optional[int] = None,
                                     limit: int = 100,
                                     trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches the fills of this account's latest ``limit`` filled orders (including partly
        filled, then cancelled ones) from CoinSwitch's account-wide closed-orders endpoint. Orders
        closed without a fill don't count towards ``limit``.

        An order that lists its ``trades`` gives one entry per trade, with the trade's id and fee.
        CoinSwitch documents neither: an order without them gives a single entry, with the order id
        as its trade id and the average price. ``fee`` is then None, which means unknown, not zero.

        CoinSwitch only serves the latest 500 closed orders. Returns an empty list on an error,
        rather than only the newest part of the history.
        """
        trades: List[Dict[str, Any]] = []
        filled_orders = 0
        try:
            async for order_data in self._iter_orders(open_orders=False, from_time=start_time, to_time=end_time):
                try:
                    executed_qty = float(order_data.get("executed_qty") or 0)
                except (TypeError, ValueError):
                    continue
                if executed_qty <= 0:
                    continue  # cancelled without any fill

                symbol = str(order_data.get("symbol", ""))
                try:
                    trading_pair = await self.trading_pair_associated_to_exchange_symbol(symbol=symbol)
                except KeyError:
                    trading_pair = symbol.replace("/", "-")

                order_entry = {
                    "order_id": order_data.get("order_id"),
                    "trade_id": order_data.get("order_id"),
                    "trading_pair": trading_pair,
                    "side": str(order_data.get("side", "")).upper(),
                    "price": order_data.get("average_price") or order_data.get("price"),
                    "quantity": executed_qty,
                    "fee": order_data.get("fee"),
                    "fee_asset": order_data.get("fee_asset"),
                    "status": order_data.get("status", "EXECUTED"),
                    "timestamp": order_data.get("updated_time") or order_data.get("created_time"),
                    "exchange": order_data.get("exchange"),
                }
                fills = [trade for trade in order_data.get("trades") or [] if isinstance(trade, dict)]
                if not fills:
                    trades.append(order_entry)
                for index, fill in enumerate(fills):
                    trades.append({
                        **order_entry,
                        "trade_id": fill.get("trade_id") or f"{order_entry['order_id']}-{index}",
                        "price": fill.get("price") or order_entry["price"],
                        "quantity": float(fill.get("qty") or 0),
                        "fee": fill.get("fee"),
                        "fee_asset": fill.get("fee_asset"),
                        "timestamp": fill.get("time") or order_entry["timestamp"],
                    })

                filled_orders += 1
                if filled_orders >= limit:
                    break
        except Exception as e:
            self.logger().error(f"Error fetching account-wide trade history: {e}")
            return []

        return trades

    async def _iter_orders(self,
                           open_orders: bool,
                           from_time: Optional[int] = None,
                           to_time: Optional[int] = None,
                           extra_params: Optional[Dict[str, Any]] = None) -> AsyncIterator[Dict[str, Any]]:
        """
        Yields the account's orders, a page at a time. The endpoint has no page parameter, so each
        page ends at the oldest creation time of the previous one, and orders repeated at the
        boundary are dropped by id.
        """
        seen = set()
        while True:
            params: Dict[str, Any] = {
                "count": self.ORDERS_PAGE_SIZE,
                "open": "true" if open_orders else "false",
                **(extra_params or {}),
            }
            if from_time is not None:
                params["from_time"] = from_time
            if to_time is not None:
                params["to_time"] = to_time
            response = await self._api_get(
                path_url=CONSTANTS.OPEN_ORDERS_PATH_URL if open_orders else CONSTANTS.CLOSED_ORDERS_PATH_URL,
                params=params,
                is_auth_required=True,
            )
            if not isinstance(response, dict) or "data" not in response:
                raise IOError(f"Unexpected CoinSwitch orders response: {response}")
            data = response["data"]
            page = (data.get("orders") if isinstance(data, dict) else data) or []

            known = len(seen)
            for order in page:
                order_id = str(order["order_id"])
                if order_id not in seen:
                    seen.add(order_id)
                    yield order

            if len(page) < self.ORDERS_PAGE_SIZE:
                return
            if len(seen) == known:
                raise IOError("CoinSwitch orders can't be paged further; some may be missing.")
            to_time = min(int(order["created_time"]) for order in page)

    supports_all_open_orders_without_pair = True

    async def get_all_open_orders(self, trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches every open limit order on the exchange for this account, including orders placed
        outside Hummingbot (e.g. on the CoinSwitch website). CoinSwitch filters on the order type,
        LIMIT by default, so other types are left out.

        When ``trading_pairs`` is empty, all open orders are returned; otherwise the result is
        narrowed to the requested pairs via the ``symbols`` filter.

        Raises if any request fails, so an empty list always means there are no open orders.
        """
        extra_params: Dict[str, Any] = {"exchanges": self._exchange}
        wanted_symbols = {}
        for trading_pair in trading_pairs or []:
            try:
                symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
            except KeyError:
                symbol = trading_pair.replace("-", "/")
            wanted_symbols[symbol.upper()] = trading_pair
        if wanted_symbols:
            extra_params["symbols"] = ",".join(wanted_symbols)

        open_orders: List[Dict[str, Any]] = []
        async for order in self._iter_orders(open_orders=True, extra_params=extra_params):
            symbol = str(order.get("symbol", "")).upper()
            if wanted_symbols and symbol not in wanted_symbols:
                continue
            trading_pair = wanted_symbols.get(symbol)
            if trading_pair is None:
                try:
                    trading_pair = await self.trading_pair_associated_to_exchange_symbol(symbol=symbol)
                except KeyError:
                    trading_pair = symbol.replace("/", "-")
            open_orders.append({
                "exchange_order_id": str(order.get("order_id", "")),
                "client_order_id": order.get("client_order_id") or None,
                "trading_pair": trading_pair,
                "trade_type": str(order.get("side", "")).upper(),
                "order_type": str(order.get("type", "limit")).upper(),
                "price": float(order.get("price") or 0),
                "amount": float(order.get("orig_qty") or 0),
                "filled_amount": float(order.get("executed_qty") or 0),
                "status": str(order.get("status", "OPEN")).upper(),
                "created_at": order.get("created_time"),
            })

        return open_orders

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        """
        Request order status from the exchange.
        """
        try:
            params = {"order_id": tracked_order.exchange_order_id}

            response = await self._api_get(
                path_url=CONSTANTS.GET_ORDER_PATH_URL,
                params=params,
                is_auth_required=True,
            )
            if not response or "data" not in response:
                raise ValueError(
                    f"Unexpected order status response for {tracked_order.exchange_order_id}: {response}")
            order_data = response.get("data", {})
            status_str = order_data.get("status", "")
            new_state = CONSTANTS.ORDER_STATE.get(status_str)
            if new_state is None:
                raise ValueError(
                    f"Unknown order status '{status_str}' for {tracked_order.exchange_order_id}"
                )
            order_update = OrderUpdate(
                client_order_id=tracked_order.client_order_id,
                exchange_order_id=str(tracked_order.exchange_order_id),
                trading_pair=tracked_order.trading_pair,
                update_timestamp=float(order_data.get("updated_time", 0)) / 1000.0,
                new_state=new_state,
            )
            return order_update
        except Exception as e:
            self.logger().error(f"Error requesting order status for {tracked_order.exchange_order_id}: {e}")
            raise

    async def _get_last_traded_price(self, trading_pair: str) -> float:
        """
        Get the last traded price for a trading pair.
        """
        try:
            try:
                symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
            except KeyError:
                symbol = trading_pair.replace("-", "/")
            params = {
                "exchange": self._exchange,
                "symbol": symbol
            }

            response = await self._api_get(
                path_url=CONSTANTS.TICKER_PATH_URL,
                params=params,
                is_auth_required=True,
            )

            if response and "data" in response:
                ticker_data = response.get("data", {})
                if symbol.upper() in ticker_data:
                    ticker = ticker_data[symbol.upper()]
                    return float(ticker.get("lastPrice", 0))

        except Exception as e:
            self.logger().error(f"Error fetching last traded price for {trading_pair}: {e}")

        return 0.0
