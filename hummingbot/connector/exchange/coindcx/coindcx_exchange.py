import asyncio
import json
import math
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from bidict import bidict

from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.exchange.coindcx import (
    coindcx_constants as CONSTANTS,
    coindcx_utils,
    coindcx_web_utils as web_utils,
)
from hummingbot.connector.exchange.coindcx.coindcx_api_order_book_data_source import CoinDCXAPIOrderBookDataSource
from hummingbot.connector.exchange.coindcx.coindcx_api_user_stream_data_source import CoinDCXAPIUserStreamDataSource
from hummingbot.connector.exchange.coindcx.coindcx_auth import CoinDCXAuth
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.connector.utils import combine_to_hb_trading_pair
from hummingbot.connector.wallet_transfer.wallet_transfer_data_types import (
    TransferOutcomeUnknownError,
    TransferRejectedError,
    TransferState,
    TransferType,
    TransferUpdate,
    WalletTransfer,
)
from hummingbot.connector.wallet_transfer.wallet_transfer_executor import WalletTransferExecutorMixin
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate, TradeUpdate
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.trade_fee import DeductedFromReturnsTradeFee, TokenAmount, TradeFeeBase
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.network_iterator import NetworkStatus
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


def _field(data: Dict[str, Any], short_key: str, long_key: str) -> Any:
    """A message field under its short stream key ("p") or, if that is missing, its long REST name ("price")."""
    value = data.get(short_key)
    return value if value is not None else data.get(long_key)


class CoindcxExchange(WalletTransferExecutorMixin, ExchangePyBase):
    """
    CoinDCX exchange connector implementation.
    Supports spot trading on CoinDCX exchange.
    """

    UPDATE_ORDER_STATUS_MIN_INTERVAL = 10.0
    # A fill is recorded once per trade id, so it must be recorded with its fee the first time. The stream host this
    # connector uses (CONSTANTS.WSS_URL) sends the fee ("f") in its trade updates; the older host sent only "T", "c",
    # "m", "o", "p", "q", "s" and "t" (both seen live on 28 Nov 2026). A fill the stream reports without a fee is read
    # from REST right away, which has it. If REST doesn't have the trade yet, it is read again after
    # STREAM_FILL_REST_DELAY seconds, then twice as long, up to STREAM_FILL_REST_ATTEMPTS reads; after that the
    # stream's fill is recorded with the estimated fee. A fill without a trade id ("t") is never recorded from the
    # stream, as it couldn't be told apart from the same fill read from REST: REST is read for it the same way.
    STREAM_FILL_REST_ATTEMPTS = 3
    STREAM_FILL_REST_DELAY = 0.5
    # A trade history read returns at most TRADE_HISTORY_PAGE_SIZE trades, the newest first. An account can make more
    # trades than that between two reads (while the user stream is up the fill check runs every 2 minutes), so the
    # older pages are read too, back to the start of the request's window, up to TRADE_HISTORY_MAX_PAGES pages.
    TRADE_HISTORY_PAGE_SIZE = 100
    TRADE_HISTORY_MAX_PAGES = 10
    # A failed network check (a REST call every 10 s) makes hummingbot stop and restart all of the connector's
    # networking: both streams, the order books and every polling loop. Through a proxy a single call can fail now and
    # then (28 Nov 2026: three restarts in three minutes), so while connected, a failure is reported only once this many
    # checks in a row have failed.
    NETWORK_CHECK_FAILURES_TO_REPORT = 2

    web_utils = web_utils

    # Wallet-transfer capabilities (see WalletTransferExecutorMixin)
    supports_sub_to_master_transfer = True
    supports_master_to_sub_transfer = True
    # The sub/master coindcx_id can be resolved from the configured credentials (users/info), so
    # callers may omit the sub id — no need to prompt for it.
    requires_explicit_sub_account = False
    supports_withdrawal = False  # CoinDCX does not expose an external withdrawal endpoint

    def __init__(self,
                 coindcx_api_key: str,
                 coindcx_api_secret: str,
                 coindcx_master_api_key: Optional[str] = None,
                 coindcx_master_api_secret: Optional[str] = None,
                 balance_asset_limit: Optional[Dict[str, Dict[str, Decimal]]] = None,
                 rate_limits_share_pct: Decimal = Decimal("100"),
                 trading_pairs: Optional[List[str]] = None,
                 trading_required: bool = True,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN,
                 coindcx_proxy_url: str = "",
                 ):
        self.api_key = coindcx_api_key
        self.secret_key = coindcx_api_secret
        self._master_api_key = coindcx_master_api_key or None
        self._master_api_secret = coindcx_master_api_secret or None
        self._master_account_id: Optional[str] = None
        self._own_account_id: Optional[str] = None  # this (primary/sub) account's coindcx_id
        self._master_web_assistants_factory: Optional[WebAssistantsFactory] = None
        # Optional proxy for API keys bound to a whitelisted IP: REST and both Socket.IO streams go through it.
        # Set before super().__init__(), which builds the web assistants factory and the data sources.
        self._proxy_url = coindcx_proxy_url or ""
        # The CoinDCX candles feed goes through the same proxy (see coindcx_web_utils.connector_proxy_url).
        web_utils.set_connector_proxy_url(self._proxy_url)
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs
        self._last_trades_poll_coindcx_timestamp = 1.0
        # Each market's pair code ("I-ETH_INR", "B-BTC_USDT"), read with the symbol map: see exchange_pair_code.
        self._pair_code_for_trading_pair: Dict[str, str] = {}
        # Stream fills waiting to be recorded from REST: client order id -> trade id -> [the stream's fill, REST reads].
        self._stream_fills: Dict[str, Dict[str, list]] = {}
        self._stream_fill_tasks: Dict[str, asyncio.Task] = {}
        self._failed_network_checks = 0  # in a row: see NETWORK_CHECK_FAILURES_TO_REPORT
        super().__init__(balance_asset_limit, rate_limits_share_pct)

    @staticmethod
    def coindcx_order_type(order_type: OrderType) -> str:
        """
        Converts Hummingbot OrderType to CoinDCX order type string.
        """
        if order_type == OrderType.MARKET:
            return CONSTANTS.ORDER_TYPE_MARKET
        return CONSTANTS.ORDER_TYPE_LIMIT

    @staticmethod
    def coindcx_side(trade_type: TradeType) -> str:
        """
        Converts Hummingbot TradeType to CoinDCX side string.
        """
        return CONSTANTS.SIDE_BUY if trade_type is TradeType.BUY else CONSTANTS.SIDE_SELL

    @staticmethod
    def to_hb_order_type(coindcx_type: str) -> OrderType:
        """
        Converts CoinDCX order type string to Hummingbot OrderType.
        """
        if coindcx_type == CONSTANTS.ORDER_TYPE_MARKET:
            return OrderType.MARKET
        return OrderType.LIMIT

    @property
    def authenticator(self):
        """
        Get the authenticator instance for CoinDCX API.
        """
        return CoinDCXAuth(
            api_key=self.api_key,
            secret_key=self.secret_key,
            time_provider=self._time_synchronizer)

    @property
    def name(self) -> str:
        """
        Get the name of this connector.
        """
        return "coindcx"

    @property
    def rate_limits_rules(self):
        """
        Get the rate limit rules for CoinDCX API.
        """
        return CONSTANTS.RATE_LIMITS

    @property
    def domain(self):
        """
        Get the domain for this connector.
        """
        return self._domain

    @property
    def client_order_id_max_length(self):
        """
        Get the maximum length for client order IDs.
        """
        return CONSTANTS.MAX_ORDER_ID_LEN

    @property
    def client_order_id_prefix(self):
        """
        Get the prefix for client order IDs.
        """
        return CONSTANTS.HBOT_ORDER_ID_PREFIX

    @property
    def trading_rules_request_path(self):
        """
        Get the API path for trading rules request.
        """
        return CONSTANTS.MARKETS_DETAILS_PATH_URL

    @property
    def trading_pairs_request_path(self):
        """
        Get the API path for trading pairs request.
        """
        return CONSTANTS.MARKETS_DETAILS_PATH_URL

    @property
    def check_network_request_path(self):
        """
        Get the API path for checking network connectivity.
        """
        return CONSTANTS.MARKETS_PATH_URL

    @property
    def trading_pairs(self):
        """
        Get the list of trading pairs for this connector.
        """
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        """
        Check if cancel requests are synchronous on this exchange.
        """
        return True

    @property
    def is_trading_required(self) -> bool:
        """
        Check if trading functionality is required for this connector.
        """
        return self._trading_required

    @property
    def status_dict(self):
        """
        Override to add debug logging for connector ready state.
        """
        sd = {
            "symbols_mapping_initialized": self.trading_pair_symbol_map_ready(),
            "order_books_initialized": self.order_book_tracker.ready,
            "account_balance": not self.is_trading_required or len(self._account_balances) > 0,
            "trading_rule_initialized": len(self._trading_rules) > 0 if self.is_trading_required else True,
            "user_stream_initialized": self._is_user_stream_initialized(),
        }
        self.logger().debug(f"status_dict: {sd}")
        return sd

    def supported_order_types(self):
        """
        Get the list of order types supported by this connector.
        """
        return [OrderType.LIMIT, OrderType.LIMIT_MAKER, OrderType.MARKET]

    async def start_network(self):
        """
        Start all required tasks and perform initial balance fetch to ensure connector becomes ready.
        """
        await super().start_network()
        if self.is_trading_required:
            try:
                await self._update_balances()
            except Exception as e:
                self.logger().warning(f"Failed to fetch initial balances: {e}")

    async def get_all_pairs_prices(self) -> List[Dict[str, str]]:
        """
        Returns the prices for all trading pairs.
        """
        pairs_prices = await self._api_get(path_url=CONSTANTS.TICKER_PATH_URL)
        return pairs_prices

    async def get_all_24h_volume_tickers(self, trading_pairs: Optional[List[str]] = None) -> List[Dict[str, str]]:
        all_tickers = await self.get_all_pairs_prices()
        if not trading_pairs:
            return all_tickers
        filter_symbols = {tp.replace("-", "").upper() for tp in trading_pairs}
        found = {item.get("market", "").upper() for item in all_tickers if isinstance(item, dict)}
        for sym in filter_symbols:
            if sym not in found:
                self.logger().warning(f"Skipping {sym}: symbol not found on {self.name}")
        return [item for item in all_tickers if isinstance(item, dict) and item.get("market", "").upper() in filter_symbols]

    async def get_markets_details(self) -> List[Dict[str, Any]]:
        """
        Returns markets details (metadata) for all trading pairs.
        """
        markets = await self._api_get(path_url=CONSTANTS.MARKETS_DETAILS_PATH_URL)
        return markets

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception):
        """
        CoinDCX doesn't require strict time synchronization like Binance.
        """
        return False

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        return str(CONSTANTS.ORDER_NOT_EXIST_ERROR_CODE) in str(
            status_update_exception
        ) or CONSTANTS.ORDER_NOT_EXIST_MESSAGE in str(status_update_exception)

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        exc_str = str(cancelation_exception)
        return (
            str(CONSTANTS.ORDER_NOT_EXIST_ERROR_CODE) in exc_str
            or CONSTANTS.ORDER_NOT_EXIST_MESSAGE in exc_str
            or (str(CONSTANTS.INVALID_REQUEST_ERROR_CODE) in exc_str
                and CONSTANTS.INVALID_REQUEST_MESSAGE in exc_str)
        )

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        """
        Create a web assistants factory for making API requests.
        """
        return web_utils.build_api_factory(
            throttler=self._throttler,
            time_synchronizer=self._time_synchronizer,
            domain=self._domain,
            auth=self._auth,
            proxy_url=self._proxy_url or None)

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        """
        Create an order book data source for tracking order book updates.
        """
        return CoinDCXAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,
            domain=self.domain,
            api_factory=self._web_assistants_factory,
            proxy_url=self._proxy_url or None)

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        """
        Create a user stream data source for tracking account updates.
        """
        return CoinDCXAPIUserStreamDataSource(
            auth=self._auth,
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self.domain,
            proxy_url=self._proxy_url or None,
        )

    # ------------------------------------------------------------------
    # Wallet transfer support
    # ------------------------------------------------------------------
    @property
    def _master_authenticator(self) -> CoinDCXAuth:
        return CoinDCXAuth(
            api_key=self._master_api_key,
            secret_key=self._master_api_secret,
            time_provider=self._time_synchronizer,
        )

    @property
    def _master_web_factory(self) -> WebAssistantsFactory:
        if self._master_web_assistants_factory is None:
            self._master_web_assistants_factory = web_utils.build_api_factory(
                throttler=self._throttler,
                time_synchronizer=self._time_synchronizer,
                domain=self._domain,
                auth=self._master_authenticator,
                proxy_url=self._proxy_url or None,
            )
        return self._master_web_assistants_factory

    def _verify_master_credentials(self) -> None:
        if not self._master_api_key or not self._master_api_secret:
            raise ValueError(
                "CoinDCX master account API key and secret are required for sub-account to master "
                "transfers. Configure coindcx_master_api_key and coindcx_master_api_secret."
            )

    async def _master_post(self, path_url: str, data: Dict[str, Any]) -> Any:
        """POST to a private endpoint signed with the master-account credentials."""
        rest_assistant = await self._master_web_factory.get_rest_assistant()
        url = web_utils.private_rest_url(path_url, domain=self._domain)
        return await rest_assistant.execute_request(
            url=url,
            data=data,
            method=RESTMethod.POST,
            is_auth_required=True,
            throttler_limit_id=path_url,
        )

    async def get_user_info(self, use_master: bool = False) -> Dict[str, Any]:
        """
        Fetch the account profile from POST /exchange/v1/users/info
        (coindcx_id, first_name, last_name, email, mobile_number).

        :param use_master: sign with the master credentials instead of the primary ones
        """
        if use_master:
            self._verify_master_credentials()
            response = await self._master_post(CONSTANTS.USER_INFO_PATH_URL, data={})
        else:
            response = await self._api_post(
                path_url=CONSTANTS.USER_INFO_PATH_URL,
                data={},
                is_auth_required=True,
            )
        record = response[0] if isinstance(response, list) and response else response
        if not isinstance(record, dict) or not record:
            raise IOError(f"CoinDCX users/info returned no account record: {response!r}")
        return record

    async def get_balances(self, use_master: bool = False, non_zero_only: bool = True) -> List[Dict[str, Any]]:
        """
        Fetch wallet balances from POST /exchange/v1/users/balances as a raw list of
        ``{"currency", "balance", "locked_balance"}`` records.

        :param use_master: sign with the master credentials instead of the primary ones
        :param non_zero_only: drop assets whose free and locked balances are both zero
        """
        if use_master:
            self._verify_master_credentials()
            response = await self._master_post(CONSTANTS.USER_BALANCES_PATH_URL, data={})
        else:
            response = await self._api_post(
                path_url=CONSTANTS.USER_BALANCES_PATH_URL,
                data={},
                is_auth_required=True,
            )
        balances = response if isinstance(response, list) else response.get("balances", [])
        if non_zero_only:
            balances = [
                entry for entry in balances
                if Decimal(str(entry.get("balance", 0))) != 0 or Decimal(str(entry.get("locked_balance", 0))) != 0
            ]
        return balances

    @staticmethod
    def _coindcx_id_of(record: Dict[str, Any], whose: str) -> str:
        """The record's coindcx_id, refusing a missing one rather than sending the string "None"."""
        account_id = record.get("coindcx_id")
        if account_id is None or not str(account_id).strip():
            raise IOError(f"CoinDCX users/info for the {whose} account has no coindcx_id: {record}")
        return str(account_id).strip()

    async def _get_master_account_id(self) -> str:
        """Resolve the master account's coindcx_id via users/info signed with the master creds."""
        if self._master_account_id is None:
            record = await self.get_user_info(use_master=True)
            self._master_account_id = self._coindcx_id_of(record, "master")
        return self._master_account_id

    async def _get_own_account_id(self) -> str:
        """Resolve this (primary/sub) account's coindcx_id via users/info signed with its own creds."""
        if self._own_account_id is None:
            record = await self.get_user_info(use_master=False)
            self._own_account_id = self._coindcx_id_of(record, "configured")
        return self._own_account_id

    async def _resolve_internal_transfer_accounts(self, transfer: WalletTransfer) -> None:
        """
        CoinDCX identifies accounts by coindcx_id. Either side may be omitted: the master side
        defaults to the id resolved from the master creds (users/info), and the sub side defaults
        to this connector's own id resolved from its primary creds. Explicitly provided ids always
        take precedence.
        """
        if transfer.transfer_type == TransferType.MASTER_TO_SUB:
            transfer.source = transfer.source or await self._get_master_account_id()
            transfer.destination = transfer.destination or await self._get_own_account_id()
        else:  # SUB_TO_MASTER
            transfer.source = transfer.source or await self._get_own_account_id()
            transfer.destination = transfer.destination or await self._get_master_account_id()

    async def _place_internal_transfer(self, transfer: WalletTransfer, **kwargs) -> TransferUpdate:
        """
        Transfer funds between the master account and a sub-account (either direction) using
        master credentials. Accounts are resolved beforehand by
        :meth:`_resolve_internal_transfer_accounts`.
        """
        data = {
            "from_account_id": transfer.source,
            "to_account_id": transfer.destination,
            "currency_short_name": transfer.asset.upper(),
            # CoinDCX takes a JSON number; refuse amounts a float would round.
            "amount": self._amount_as_exact_float(transfer.amount),
        }
        transfer.request_sent = True
        resp = await self._master_post(CONSTANTS.SUB_ACCOUNT_TRANSFER_PATH_URL, data=data)

        # The docs describe {"status": "success", "message": 200} but the live API swaps the
        # fields ({"message": "success", "status": 200}), so accept "success" in either one,
        # or any 2xx numeric status/code. An explicit error status or code is a refusal; a body
        # with no recognisable marker at all cannot be read either way.
        body = resp if isinstance(resp, dict) else {}
        indicators = {str(body.get(key, "")).strip().lower() for key in ("status", "message")}
        numeric_codes = [
            int(value) for value in (body.get("status"), body.get("code"))
            if isinstance(value, int) or (isinstance(value, str) and value.isdigit())
        ]
        if not ("success" in indicators or any(200 <= code < 300 for code in numeric_codes)):
            status = body.get("status")
            explicit_error = (
                (isinstance(status, str) and status.strip() and not status.strip().isdigit())
                or any(not 200 <= code < 300 for code in numeric_codes)
            )
            if explicit_error:
                raise TransferRejectedError(f"CoinDCX rejected the transfer: {resp}")
            raise TransferOutcomeUnknownError(f"CoinDCX transfer response has no success marker: {resp}")

        return TransferUpdate(
            client_transfer_id=transfer.client_transfer_id,
            new_state=TransferState.COMPLETED,
            update_timestamp=self.current_timestamp,
        )

    async def stop_network(self):
        """
        Stop the network tasks, then close the proxy sessions this connector owns.
        """
        await super().stop_network()
        # A proxied factory owns its own aiohttp session. The default factory is a shared singleton and must be left
        # alone. The master-credentials factory is a second one, built only when transfers are used.
        if self._proxy_url:
            try:
                await self._web_assistants_factory.close()
            except Exception:
                self.logger().debug("Failed closing the CoinDCX proxy connections factory.", exc_info=True)
            if self._master_web_assistants_factory is not None:
                try:
                    await self._master_web_assistants_factory.close()
                except Exception:
                    self.logger().debug("Failed closing the CoinDCX master proxy connections factory.",
                                        exc_info=True)

    async def check_network(self) -> NetworkStatus:
        """
        Hummingbot's network check (a REST call), but a single failure while connected isn't reported: see
        NETWORK_CHECK_FAILURES_TO_REPORT. The call gets a second less than hummingbot allows the whole check, so that a
        slow call counts as a failure here instead of timing the check out.
        """
        try:
            await asyncio.wait_for(self._make_network_check_request(),
                                   timeout=max(1.0, self.check_network_timeout - 1.0))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._failed_network_checks += 1
            if (self.network_status is NetworkStatus.CONNECTED
                    and self._failed_network_checks < self.NETWORK_CHECK_FAILURES_TO_REPORT):
                self.logger().info(f"CoinDCX network check failed ({str(e) or type(e).__name__}); staying connected "
                                   f"unless the next check fails too.")
                return NetworkStatus.CONNECTED
            return NetworkStatus.NOT_CONNECTED
        self._failed_network_checks = 0
        return NetworkStatus.CONNECTED

    def _get_fee(self,
                 base_currency: str,
                 quote_currency: str,
                 order_type: OrderType,
                 order_side: TradeType,
                 amount: Decimal,
                 price: Decimal = s_decimal_NaN,
                 is_maker: Optional[bool] = None) -> TradeFeeBase:
        """
        Calculate the trading fee for an order.
        """
        is_maker = order_type is OrderType.LIMIT_MAKER
        return DeductedFromReturnsTradeFee(percent=self.estimate_fee_pct(is_maker))

    async def _place_order(self,
                           order_id: str,
                           trading_pair: str,
                           amount: Decimal,
                           trade_type: TradeType,
                           order_type: OrderType,
                           price: Decimal,
                           **kwargs) -> Tuple[str, float]:
        """
        Places an order on CoinDCX.

        CoinDCX order creation format:
        {
            "side": "buy",
            "order_type": "limit_order",
            "market": "SNTBTC",
            "price_per_unit": 0.03244,
            "total_quantity": 400,
            "timestamp": timeStamp,
            "client_order_id": "2022.02.14-btcinr_1"
        }
        """
        order_result = None
        type_str = CoindcxExchange.coindcx_order_type(order_type)
        side_str = CoindcxExchange.coindcx_side(trade_type)
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)

        api_params = {
            "market": symbol,
            "side": side_str,
            "total_quantity": float(amount),
            "order_type": type_str,
            "client_order_id": order_id
        }

        if order_type in [OrderType.LIMIT, OrderType.LIMIT_MAKER]:
            api_params["price_per_unit"] = float(price)

        try:
            order_result = await self._api_post(
                path_url=CONSTANTS.CREATE_ORDER_PATH_URL,
                data=api_params,
                is_auth_required=True)

            if isinstance(order_result, dict) and "orders" in order_result:
                order_data = order_result["orders"][0]
            elif isinstance(order_result, list):
                order_data = order_result[0]
            else:
                order_data = order_result

            o_id = str(order_data.get("id", order_id))
            created_at = order_data.get("created_at", "")
            if isinstance(created_at, (int, float)):
                transact_time = created_at / 1e3
            else:
                transact_time = self._time_synchronizer.time()

        except IOError as e:
            error_description = str(e)
            is_server_overloaded = "status is 503" in error_description
            if is_server_overloaded:
                o_id = "UNKNOWN"
                transact_time = self._time_synchronizer.time()
            else:
                raise

        return o_id, transact_time

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder):
        """
        Cancels an order on CoinDCX.

        CoinDCX cancel order format:
        {
            "id": "ead19992-43fd-11e8-b027-bb815bcb14ed",
            "timestamp": timestamp
        }
        """
        api_params = {}

        if tracked_order.exchange_order_id:
            api_params["id"] = tracked_order.exchange_order_id
        else:
            api_params["client_order_id"] = order_id

        cancel_result = await self._api_post(
            path_url=CONSTANTS.CANCEL_ORDER_PATH_URL,
            data=api_params,
            is_auth_required=True)

        if cancel_result is not None:
            return True
        return False

    @property
    def is_edit_order_supported_by_exchange(self) -> bool:
        """CoinDCX supports native order price editing via POST /exchange/v1/orders/edit."""
        return True

    async def _place_edit(
        self,
        client_order_id: str,
        exchange_order_id: str,
        trading_pair: str,
        new_price: Decimal,
        new_amount: Decimal,
        **kwargs
    ) -> Tuple[str, str, float]:
        """
        Calls the CoinDCX native order-edit endpoint.

        Returns (new_client_order_id, new_exchange_order_id, update_timestamp).
        The client_order_id stays the same on CoinDCX native edits.
        """
        api_params = {
            "id": exchange_order_id,
            "price_per_unit": float(new_price),
        }
        edit_result = await self._api_post(
            path_url=CONSTANTS.ORDER_EDIT_PATH_URL,
            data=api_params,
            is_auth_required=True,
        )
        if isinstance(edit_result, list):
            order_data = edit_result[0]
        else:
            order_data = edit_result
        new_exchange_id = str(order_data.get("id", exchange_order_id))
        updated_at = order_data.get("updated_at", "")
        if isinstance(updated_at, (int, float)):
            timestamp = updated_at / 1e3
        else:
            timestamp = self._time_synchronizer.time()
        return client_order_id, new_exchange_id, timestamp

    async def _update_trading_rules(self):
        """Override to add logging for trading rules update."""
        exchange_info = await self._make_trading_rules_request()
        trading_rules_list = await self._format_trading_rules(exchange_info)
        self._trading_rules.clear()
        for trading_rule in trading_rules_list:
            self._trading_rules[trading_rule.trading_pair] = trading_rule
        self._initialize_trading_pair_symbols_from_exchange_info(exchange_info=exchange_info)

    async def _format_trading_rules(self, exchange_info_dict: Dict[str, Any]) -> List[TradingRule]:
        """
        Formats trading rules from CoinDCX markets_details response.

        CoinDCX market details format:
        {
            "coindcx_name": "SNMBTC",
            "base_currency_short_name": "BTC",
            "target_currency_short_name": "SNM",
            "min_quantity": 1,
            "max_quantity": 90000000,
            "min_price": 5.66e-7,
            "max_price": 0.0000566,
            "min_notional": 0.001,
            "base_currency_precision": 8,
            "target_currency_precision": 0,
            "step": 1,
            "status": "active"
        }
        """
        trading_pair_rules = exchange_info_dict if isinstance(exchange_info_dict, list) else [exchange_info_dict]
        retval = []

        for rule in filter(coindcx_utils.is_exchange_information_valid, trading_pair_rules):
            try:
                symbol = rule.get("symbol", rule.get("coindcx_name", ""))
                try:
                    trading_pair = await self.trading_pair_associated_to_exchange_symbol(symbol=symbol)
                except KeyError:
                    # A second market for a pair the symbol map gives to another market (see
                    # _initialize_trading_pair_symbols_from_exchange_info): its rules would replace the right ones.
                    continue
                except ValueError:
                    base = rule.get("base_currency_short_name", "")
                    target = rule.get("target_currency_short_name", "")
                    if base and target:
                        trading_pair = f"{target}-{base}"
                    else:
                        trading_pair = coindcx_utils.coindcx_pair_to_hb_pair(symbol)

                base_precision = int(rule.get("base_currency_precision", 8))
                price_increment = Decimal(10) ** (-base_precision)

                target_precision = int(rule.get("target_currency_precision", 8))
                quantity_increment = Decimal(10) ** (-target_precision)
                step_size = Decimal(str(rule.get("step", 1)))

                if quantity_increment <= 0:
                    quantity_increment = Decimal("1e-8")

                if step_size > 0:
                    quantity_increment = step_size
                elif step_size <= 0 and quantity_increment <= 0:
                    quantity_increment = Decimal("1e-8")

                min_order_size = Decimal(str(rule.get("min_quantity", 0)))
                max_order_size = Decimal(str(rule.get("max_quantity", 1e9)))
                min_notional = Decimal(str(rule.get("min_notional", 0)))

                if min_order_size <= 0:
                    min_order_size = quantity_increment if quantity_increment > 0 else Decimal("1e-8")

                retval.append(
                    TradingRule(
                        trading_pair,
                        min_order_size=min_order_size,
                        max_order_size=max_order_size,
                        min_price_increment=price_increment,
                        min_base_amount_increment=quantity_increment,
                        min_notional_size=min_notional
                    )
                )
            except Exception as e:
                self.logger().warning(f"Error parsing trading pair rule {rule.get('symbol', rule.get('coindcx_name', ''))}: {e}")

        return retval

    async def _status_polling_loop_fetch_updates(self):
        """
        Fetch account and order updates during status polling loop.
        """
        await self._update_order_fills_from_trades()
        await super()._status_polling_loop_fetch_updates()

    async def _update_trading_fees(self):
        """
        Update trading fees from the exchange.
        """
        pass

    async def _user_stream_event_listener(self):
        """
        Processes the events received from the exchange through the user stream.
        Events include balance updates, order updates, and trade events.
        """
        async for event_message in self._iter_user_event_queue():
            try:
                event_type = event_message.get("event")

                if event_type == CONSTANTS.ORDER_UPDATE_EVENT_TYPE:
                    if "data" not in event_message:
                        self.logger().warning(f"Order update event missing 'data' field: {event_message}")
                        continue
                    order_data = event_message.get("data")

                    if isinstance(order_data, str):
                        try:
                            order_data = json.loads(order_data)
                        except json.JSONDecodeError as e:
                            self.logger().warning(f"Failed to parse order update data: {e}")
                            continue

                    if isinstance(order_data, list):
                        for order in order_data:
                            await self._process_order_update(order)
                    else:
                        await self._process_order_update(order_data)

                elif event_type == CONSTANTS.TRADE_UPDATE_EVENT_TYPE:
                    if "data" not in event_message:
                        self.logger().warning(f"Trade update event missing 'data' field: {event_message}")
                        continue
                    trade_data = event_message.get("data")

                    if isinstance(trade_data, str):
                        try:
                            trade_data = json.loads(trade_data)
                        except json.JSONDecodeError as e:
                            self.logger().warning(f"Failed to parse trade update data: {e}")
                            continue

                    if isinstance(trade_data, list):
                        for trade in trade_data:
                            await self._process_trade_update(trade)
                    else:
                        await self._process_trade_update(trade_data)

                elif event_type == CONSTANTS.BALANCE_UPDATE_EVENT_TYPE:
                    if "data" not in event_message:
                        self.logger().warning(f"Balance update event missing 'data' field: {event_message}")
                        continue
                    balance_data = event_message.get("data")

                    if isinstance(balance_data, str):
                        try:
                            balance_data = json.loads(balance_data)
                        except json.JSONDecodeError as e:
                            self.logger().warning(f"Failed to parse balance update data: {e}")
                            continue

                    if isinstance(balance_data, list):
                        for balance in balance_data:
                            self._process_balance_update(balance)
                    else:
                        self._process_balance_update(balance_data)

            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error("Unexpected error in user stream listener loop.", exc_info=True)
                await self._sleep(5.0)

    @staticmethod
    def _order_state_from_status(status: str, tracked_order: InFlightOrder) -> OrderState:
        """
        Maps a CoinDCX order status to an OrderState, never moving an order back to PENDING_CREATE.

        The user stream can deliver an "init" update after the create request has already marked
        the order OPEN. Accepting it puts the order back in PENDING_CREATE, and the "open" update
        that follows fires a second order-created event (the markets recorder then fails with a
        duplicate Order.id).
        """
        new_state = CONSTANTS.ORDER_STATE.get(status, tracked_order.current_state)
        if new_state == OrderState.PENDING_CREATE and tracked_order.current_state != OrderState.PENDING_CREATE:
            return tracked_order.current_state
        return new_state

    async def _process_order_update(self, order_data: Dict[str, Any]):
        """
        Processes an order update message from the user stream.
        """
        if not isinstance(order_data, dict):
            return

        client_order_id = order_data.get("client_order_id", "")
        exchange_order_id = str(order_data.get("id", ""))

        tracked_order = self._order_tracker.all_updatable_orders.get(client_order_id)
        if tracked_order is None and exchange_order_id:
            tracked_order = self._order_tracker.all_updatable_orders_by_exchange_order_id.get(exchange_order_id)
        if tracked_order is not None:
            client_order_id = tracked_order.client_order_id
            status = order_data.get("status", "")
            new_state = self._order_state_from_status(status, tracked_order)
            # Milliseconds per CoinDCX's docs, which also show ISO text for the same field elsewhere.
            update_time = coindcx_utils.timestamp_in_seconds(order_data.get("updated_at"))

            order_update = OrderUpdate(
                trading_pair=tracked_order.trading_pair,
                update_timestamp=update_time or self._time_synchronizer.time(),
                new_state=new_state,
                client_order_id=client_order_id,
                exchange_order_id=exchange_order_id,
            )
            self._order_tracker.process_order_update(order_update=order_update)

    async def _process_trade_update(self, trade_data: Dict[str, Any]):
        """
        Processes a trade-update message from the user stream: a fill of an order.

        CoinDCX sends it with short keys: "o" order id, "c" client order id, "t" trade id, "s" symbol, "p" price,
        "q" quantity, "T" time in ms, "m" buyer is maker, and on the documented stream host also "f" fee, "e" exchange
        code and "x" status. The long names of the REST trade history ("order_id", "price", ...) are read too.
        A fill with a fee and a trade id is recorded at once; any other is recorded from REST (see
        STREAM_FILL_REST_ATTEMPTS). Fills of orders this connector doesn't track are ignored.
        """
        if not isinstance(trade_data, dict):
            return

        client_order_id = str(_field(trade_data, "c", "client_order_id") or "")
        exchange_order_id = str(_field(trade_data, "o", "order_id") or "")

        tracked_order = self._order_tracker.all_fillable_orders.get(client_order_id)
        if tracked_order is None and exchange_order_id:
            tracked_order = self._order_tracker.all_fillable_orders_by_exchange_order_id.get(exchange_order_id)
        if tracked_order is None:
            return

        trade_id = str(_field(trade_data, "t", "id") or "")
        fee_amount = _field(trade_data, "f", "fee_amount")
        if trade_id and fee_amount is not None:
            self._order_tracker.process_trade_update(
                self._trade_update_from_stream(tracked_order, trade_data, Decimal(str(fee_amount))))
            return
        if not trade_id:
            self.logger().warning(f"CoinDCX sent a fill of order {tracked_order.client_order_id} without a trade id; "
                                  f"taking the order's fills from its trade history instead.")
        elif trade_id in tracked_order.order_fills:
            return
        # Fills without a trade id share the key "": they are never recorded from the stream, only read from REST.
        self._stream_fills.setdefault(tracked_order.client_order_id, {})[trade_id] = [trade_data, 0]
        task = self._stream_fill_tasks.get(tracked_order.client_order_id)
        if task is None or task.done():
            self._stream_fill_tasks[tracked_order.client_order_id] = safe_ensure_future(
                self._record_stream_fills(tracked_order))

    async def _record_stream_fills(self, order: InFlightOrder):
        """
        Records from REST, with their fees, the fills the stream reported for this order without a fee or a trade id;
        see STREAM_FILL_REST_ATTEMPTS. Fills the stream reports while this runs are taken in as well.

        REST is read by the order's exchange id. A fill can arrive before the create-order response has given it (a
        market order, or a limit order that crosses), so the fill's own "o" is used then; with neither, this waits for
        the order's exchange id (see InFlightOrder.get_exchange_order_id).
        """
        pending = self._stream_fills.setdefault(order.client_order_id, {})
        delay = self.STREAM_FILL_REST_DELAY
        while pending:
            exchange_order_id = await self._exchange_order_id_for_stream_fills(order, pending)
            if exchange_order_id:
                for trade_update in await self._rest_trade_updates(order, exchange_order_id):
                    self._order_tracker.process_trade_update(trade_update)
            for trade_id, entry in list(pending.items()):
                entry[1] += 1
                if trade_id and trade_id in order.order_fills:
                    del pending[trade_id]
                elif entry[1] >= self.STREAM_FILL_REST_ATTEMPTS:
                    if trade_id:
                        self.logger().warning(
                            f"Fill {trade_id} of order {order.client_order_id} isn't in CoinDCX's trade history after "
                            f"{entry[1]} reads; recording it from the stream with an estimated fee.")
                        self._order_tracker.process_trade_update(self._trade_update_from_stream(order, entry[0], None))
                    del pending[trade_id]
            if pending:
                await self._sleep(delay)
                delay = min(delay * 2, 4 * self.STREAM_FILL_REST_DELAY)
        self._stream_fills.pop(order.client_order_id, None)
        self._stream_fill_tasks.pop(order.client_order_id, None)

    async def _exchange_order_id_for_stream_fills(self, order: InFlightOrder,
                                                  pending: Dict[str, list]) -> Optional[str]:
        """
        The exchange id to read the order's fills from REST by: the order's own, else the "o" of a fill the stream
        sent, else the order's own once the create-order response gives it. None if that doesn't come in time.
        """
        if order.exchange_order_id:
            return order.exchange_order_id
        for trade_data, _ in pending.values():
            exchange_order_id = str(_field(trade_data, "o", "order_id") or "")
            if exchange_order_id:
                return exchange_order_id
        try:
            return await order.get_exchange_order_id()
        except asyncio.TimeoutError:
            self.logger().warning(f"Order {order.client_order_id} still has no CoinDCX order id, so its fills can't be "
                                  f"read from REST yet.")
            return None

    def _quote_fee(self, order: InFlightOrder, fee_amount: Decimal) -> TradeFeeBase:
        """A fill's fee as CoinDCX reports it: in the quote currency (live, 28 Nov 2026: 0.05% of the INR value)."""
        return TradeFeeBase.new_spot_fee(
            fee_schema=self.trade_fee_schema(),
            trade_type=order.trade_type,
            flat_fees=[TokenAmount(amount=fee_amount, token=order.quote_asset)])

    def _trade_update_from_stream(self, order: InFlightOrder, trade_data: Dict[str, Any],
                                  fee_amount: Optional[Decimal]) -> TradeUpdate:
        """A trade-update message as a fill of the order; with the estimated fee if fee_amount is None."""
        price = Decimal(str(_field(trade_data, "p", "price") or 0))
        amount = Decimal(str(_field(trade_data, "q", "quantity") or 0))
        if fee_amount is None:
            fee = self._get_fee(order.base_asset, order.quote_asset, order.order_type, order.trade_type, amount, price)
        else:
            fee = self._quote_fee(order, fee_amount)
        fill_time = coindcx_utils.timestamp_in_seconds(_field(trade_data, "T", "timestamp"))
        return TradeUpdate(
            trade_id=str(_field(trade_data, "t", "id") or ""),
            client_order_id=order.client_order_id,
            exchange_order_id=str(_field(trade_data, "o", "order_id") or "") or order.exchange_order_id,
            trading_pair=order.trading_pair,
            fee=fee,
            fill_base_amount=amount,
            fill_quote_amount=amount * price,
            fill_price=price,
            fill_timestamp=fill_time or self._time_synchronizer.time(),
        )

    def _trade_update_from_rest(self, order: InFlightOrder, trade: Dict[str, Any]) -> TradeUpdate:
        """A trade from the REST trade history as a fill of the order."""
        price = Decimal(str(trade.get("price", 0)))
        amount = Decimal(str(trade.get("quantity", 0)))
        fill_time = coindcx_utils.timestamp_in_seconds(trade.get("timestamp"))
        return TradeUpdate(
            trade_id=str(trade.get("id", "")),
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id or str(trade.get("order_id") or "") or None,
            trading_pair=order.trading_pair,
            fee=self._quote_fee(order, Decimal(str(trade.get("fee_amount", 0)))),
            fill_base_amount=amount,
            fill_quote_amount=amount * price,
            fill_price=price,
            fill_timestamp=fill_time or self._time_synchronizer.time(),
        )

    @classmethod
    def _trade_history_request(cls, orders: List[InFlightOrder], symbol: Optional[str] = None) -> Dict[str, Any]:
        """
        A trade history request for these orders' fills: the newest first, from a minute before the oldest of them
        was created. CoinDCX returns the oldest trades first unless asked otherwise, so on an account with many trades
        a plain request never reaches the new ones.

        An order created before the connector's first tick has a NaN creation time (the clock reads NaN until then).
        Such a time is left out rather than failing the whole request; with no lower bound the newest trades still
        come first.
        """
        request: Dict[str, Any] = {"limit": cls.TRADE_HISTORY_PAGE_SIZE, "sort": "desc"}
        created = [order.creation_timestamp for order in orders
                   if order.creation_timestamp and math.isfinite(order.creation_timestamp)]
        if created:
            request["from_timestamp"] = int((min(created) - 60) * 1000)
        if symbol:
            request["symbol"] = symbol
        return request

    async def _trade_history(self, orders: List[InFlightOrder], symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        The account's trades that can be fills of these orders (see _trade_history_request), the newest first.

        A full page is followed by the next older one, read up to the oldest trade so far (to_timestamp), until a page
        is short or reaches the window's start; see TRADE_HISTORY_MAX_PAGES. A trade on the edge of two pages is kept
        once. Without a window start (no order has a creation time) only one page is read.
        """
        request = self._trade_history_request(orders, symbol)
        trades: List[Dict[str, Any]] = []
        seen_trade_ids = set()
        for _ in range(self.TRADE_HISTORY_MAX_PAGES):
            page = await self._api_post(
                path_url=CONSTANTS.TRADE_HISTORY_ACCOUNT_PATH_URL,
                data=dict(request),
                is_auth_required=True
            )
            page = page if isinstance(page, list) else []
            for trade in page:
                trade_id = str(trade.get("id", ""))
                if trade_id and trade_id in seen_trade_ids:
                    continue
                seen_trade_ids.add(trade_id)
                trades.append(trade)
            if len(page) < request["limit"] or "from_timestamp" not in request:
                return trades
            times = [coindcx_utils.timestamp_in_seconds(trade.get("timestamp")) for trade in page]
            if None in times:
                break
            oldest_ms = round(min(times) * 1000)
            if oldest_ms <= request["from_timestamp"]:
                return trades
            if "to_timestamp" in request and oldest_ms + 1 >= request["to_timestamp"]:
                break  # a whole page within one millisecond: the next read would return the same page
            request["to_timestamp"] = oldest_ms + 1
        self.logger().warning(
            f"CoinDCX has more trades{f' of {symbol}' if symbol else ''} since {request['from_timestamp']} (ms) than "
            f"this check reads ({len(trades)}); fills among the older ones are not read this time.")
        return trades

    async def _sync_after_user_stream_gap(self):
        """
        Reads over REST what the user stream may have missed while it reconnected: the balances, and the status and
        fills of the orders this connector tracks. CoinDCX doesn't resend stream messages, and while the stream is up
        the regular REST check runs only every couple of minutes.
        """
        try:
            await self._update_balances()
            await self._update_order_status()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.logger().warning(f"Could not read the account over REST after the user stream reconnected: {e}")

    def _process_balance_update(self, balance_data: Dict[str, Any]):
        """
        Processes a balance update message from the user stream.
        """
        if not isinstance(balance_data, dict):
            return

        asset_name = balance_data.get("currency_short_name", "") or balance_data.get("currency", "")
        free_balance = Decimal(str(balance_data.get("balance", 0)))
        locked_balance = Decimal(str(balance_data.get("locked_balance", 0)))
        total_balance = free_balance + locked_balance

        self._account_available_balances[asset_name] = free_balance
        self._account_balances[asset_name] = total_balance

    async def _update_order_fills_from_trades(self):
        """
        Backup measure to get filled events with trade ID for orders,
        in case CoinDCX's user stream events are not working.
        """
        small_interval_last_tick = self._last_poll_timestamp / self.UPDATE_ORDER_STATUS_MIN_INTERVAL
        small_interval_current_tick = self.current_timestamp / self.UPDATE_ORDER_STATUS_MIN_INTERVAL
        long_interval_last_tick = self._last_poll_timestamp / self.LONG_POLL_INTERVAL
        long_interval_current_tick = self.current_timestamp / self.LONG_POLL_INTERVAL

        fillable = list(self._order_tracker.all_fillable_orders.values())
        if fillable and (long_interval_current_tick > long_interval_last_tick
                         or (self.in_flight_orders and small_interval_current_tick > small_interval_last_tick)):

            self._last_trades_poll_coindcx_timestamp = self._time_synchronizer.time()

            try:
                trades = await self._trade_history(fillable)
                trades_by_order_id: Dict[str, List[Dict[str, Any]]] = {}
                for trade in trades:
                    trades_by_order_id.setdefault(str(trade.get("order_id", "")), []).append(trade)
                for tracked_order in fillable:
                    for trade in trades_by_order_id.get(tracked_order.exchange_order_id, []):
                        self._order_tracker.process_trade_update(self._trade_update_from_rest(tracked_order, trade))

            except Exception as e:
                self.logger().error(f"Error fetching trade history: {e}")

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        """
        The order's fills, from the REST trade history.
        """
        if order.exchange_order_id is None:
            return []
        return await self._rest_trade_updates(order, order.exchange_order_id)

    async def _rest_trade_updates(self, order: InFlightOrder, exchange_order_id: str) -> List[TradeUpdate]:
        """
        The fills of the order with this CoinDCX order id, from the REST trade history.
        """
        try:
            symbol = await self.exchange_symbol_associated_to_pair(trading_pair=order.trading_pair)
            trades = await self._trade_history([order], symbol)
        except Exception as e:
            self.logger().error(f"Error fetching trades for order: {e}")
            return []
        return [self._trade_update_from_rest(order, trade) for trade in trades
                if str(trade.get("order_id", "")) == exchange_order_id]

    async def get_all_account_trades(self, start_time: Optional[int] = None,
                                     end_time: Optional[int] = None,
                                     limit: int = 100,
                                     trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches raw fills for this account directly from CoinDCX's account-wide
        trade history endpoint.
        """
        params: Dict[str, Any] = {"limit": limit}
        if start_time is not None:
            params["from_timestamp"] = start_time
        if end_time is not None:
            params["to_timestamp"] = end_time

        try:
            trades = await self._api_post(
                path_url=CONSTANTS.TRADE_HISTORY_ACCOUNT_PATH_URL,
                data=params,
                is_auth_required=True,
            )
            return trades if isinstance(trades, list) else []
        except Exception as e:
            self.logger().error(f"Error fetching account-wide trade history: {e}")
            return []

    supports_all_open_orders_without_pair = False

    ACTIVE_ORDERS_PAGE_SIZE = 200  # the API's maximum

    async def get_all_open_orders(self, trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches every open order of the given trading pairs, including orders placed outside
        Hummingbot (e.g. on the CoinDCX website). CoinDCX requires a market, so ``trading_pairs``
        can't be empty.

        Raises if any request fails, so an empty list always means there are no open orders.
        """
        if not trading_pairs:
            raise ValueError("CoinDCX can't list open orders without trading pairs.")

        open_orders: List[Dict[str, Any]] = []
        for trading_pair in trading_pairs:
            symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
            for order in await self._fetch_active_orders(symbol):
                total = float(order.get("total_quantity") or 0)
                remaining = float(order.get("remaining_quantity", total) or 0)
                open_orders.append({
                    "exchange_order_id": str(order.get("id", "")),
                    "client_order_id": order.get("client_order_id") or None,
                    "trading_pair": trading_pair,
                    "trade_type": str(order.get("side", "")).upper(),
                    "order_type": str(order.get("order_type", "")).replace("_order", "").upper(),
                    "price": float(order.get("price_per_unit") or 0),
                    "amount": total,
                    "filled_amount": max(total - remaining, 0.0),
                    "status": str(order.get("status", "open")).upper(),
                    "created_at": order.get("created_at"),
                })
        return open_orders

    async def _fetch_active_orders(self, symbol: str) -> List[Dict[str, Any]]:
        """Reads every page of a market's active orders, dropping orders that repeat across pages."""
        orders: Dict[str, Dict[str, Any]] = {}
        page_number = 1
        while True:
            response = await self._api_post(
                path_url=CONSTANTS.ACTIVE_ORDERS_PATH_URL,
                data={"market": symbol, "page": page_number, "size": self.ACTIVE_ORDERS_PAGE_SIZE},
                is_auth_required=True,
            )
            page = response.get("orders") if isinstance(response, dict) else response
            if not isinstance(page, list):
                raise IOError(f"Unexpected CoinDCX active orders response for {symbol}: {response}")
            known = len(orders)
            for order in page:
                orders.setdefault(str(order["id"]), order)
            if len(page) < self.ACTIVE_ORDERS_PAGE_SIZE or len(orders) == known:
                return list(orders.values())
            page_number += 1

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        """
        Requests the status of an order from CoinDCX.

        CoinDCX order status request format:
        {
            "id": "ead19992-43fd-11e8-b027-bb815bcb14ed",
            "timestamp": timestamp
        }
        """
        api_params = {}

        if tracked_order.exchange_order_id:
            api_params["id"] = tracked_order.exchange_order_id
        else:
            api_params["client_order_id"] = tracked_order.client_order_id

        updated_order_data = await self._api_post(
            path_url=CONSTANTS.ORDER_STATUS_PATH_URL,
            data=api_params,
            is_auth_required=True)

        status = updated_order_data.get("status", "")
        new_state = self._order_state_from_status(status, tracked_order)
        update_time = coindcx_utils.timestamp_in_seconds(updated_order_data.get("updated_at"))

        order_update = OrderUpdate(
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=str(updated_order_data.get("id", "")),
            trading_pair=tracked_order.trading_pair,
            update_timestamp=update_time or self._time_synchronizer.time(),
            new_state=new_state,
        )

        return order_update

    async def _update_balances(self):
        """
        Fetches and updates account balances from CoinDCX.

        CoinDCX balances response format:
        [
            {
                "currency": "BTC",
                "balance": 1.167,
                "locked_balance": 2.1
            }
        ]
        """
        local_asset_names = set(self._account_balances.keys())
        remote_asset_names = set()

        account_info = await self._api_post(
            path_url=CONSTANTS.USER_BALANCES_PATH_URL,
            data={},
            is_auth_required=True)

        if isinstance(account_info, list):
            balances = account_info
        else:
            balances = account_info.get("balances", [])

        for balance_entry in balances:
            asset_name = balance_entry.get("currency", "")
            free_balance = Decimal(str(balance_entry.get("balance", 0)))
            locked_balance = Decimal(str(balance_entry.get("locked_balance", 0)))
            total_balance = free_balance + locked_balance

            self._account_available_balances[asset_name] = free_balance
            self._account_balances[asset_name] = total_balance
            remote_asset_names.add(asset_name)

        asset_names_to_remove = local_asset_names.difference(remote_asset_names)
        for asset_name in asset_names_to_remove:
            del self._account_available_balances[asset_name]
            del self._account_balances[asset_name]

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info: Dict[str, Any]):
        """
        Initializes the trading pair symbol map from exchange info.

        CoinDCX market details format:
        {
            "coindcx_name": "SNMBTC",
            "symbol": "SNMBTC",
            "base_currency_short_name": "BTC",
            "target_currency_short_name": "SNM",
            ...
        }

        CoinDCX can list one pair on two routes: on 27 Nov 2026, for example, ASR-USDT was both "ASRUSDT" (ecode B)
        and "ASR_USDT" (ecode G). A trading pair maps to one symbol only (a duplicate used to make the whole map
        fail, so the connector never got ready), so the plain BASEQUOTE symbol wins, otherwise the first one listed.

        Each chosen market's pair code (its "pair" field, e.g. "I-ETH_INR") is kept too: see exchange_pair_code.
        """
        symbol_for_pair: Dict[str, str] = {}
        pair_code_for_pair: Dict[str, str] = {}
        markets_list = exchange_info if isinstance(exchange_info, list) else [exchange_info]

        for symbol_data in filter(coindcx_utils.is_exchange_information_valid, markets_list):
            symbol = symbol_data.get("symbol", symbol_data.get("coindcx_name", ""))
            base = symbol_data.get("target_currency_short_name", "")
            quote = symbol_data.get("base_currency_short_name", "")

            if symbol and base and quote:
                trading_pair = combine_to_hb_trading_pair(base=base, quote=quote)
                chosen = symbol_for_pair.get(trading_pair)
                if chosen is None or (symbol == f"{base}{quote}" and chosen != f"{base}{quote}"):
                    symbol_for_pair[trading_pair] = symbol
                    pair_code_for_pair.pop(trading_pair, None)
                    if symbol_data.get("pair"):
                        pair_code_for_pair[trading_pair] = symbol_data["pair"]

        self._pair_code_for_trading_pair = pair_code_for_pair
        self._set_trading_pair_symbol_map(bidict({symbol: pair for pair, symbol in symbol_for_pair.items()}))

    async def exchange_pair_code(self, trading_pair: str) -> str:
        """
        CoinDCX's code for a pair's market, e.g. "I-ETH_INR" or "B-BTC_USDT": what its order book endpoint and its
        stream channels take. It is the market's "pair" field in markets_details, as CoinDCX's docs say to use. For a
        market without one, the usual code is guessed (coindcx_utils.default_pair_code).
        """
        await self.trading_pair_symbol_map()  # reads markets_details, pair codes included, if not done yet
        return self._pair_code_for_trading_pair.get(trading_pair) or coindcx_utils.default_pair_code(trading_pair)

    async def get_last_traded_prices(self, trading_pairs: List[str]) -> Dict[str, float]:
        """
        Each pair's last traded price, from one read of CoinDCX's ticker. A pair the ticker has no price for, or that
        isn't one of CoinDCX's markets, is left out. (The markets list, which this used to read, has no prices: it gave
        0 for every pair.)
        """
        tickers = await self.get_all_pairs_prices()
        last_price_for_symbol = {
            ticker.get("market"): ticker.get("last_price")
            for ticker in (tickers if isinstance(tickers, list) else []) if isinstance(ticker, dict)
        }
        prices: Dict[str, float] = {}
        for trading_pair in trading_pairs:
            try:
                symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
                prices[trading_pair] = float(last_price_for_symbol[symbol])
            except (KeyError, TypeError, ValueError):
                continue
        return prices

    async def _get_last_traded_price(self, trading_pair: str) -> float:
        """
        The pair's last traded price, from CoinDCX's ticker. Raises KeyError if the ticker has none for it.
        """
        return (await self.get_last_traded_prices([trading_pair]))[trading_pair]
