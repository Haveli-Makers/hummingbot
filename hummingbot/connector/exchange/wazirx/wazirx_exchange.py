import asyncio
import json
import logging
import time
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import urlencode

import aiohttp
from bidict import bidict

from hummingbot.connector.client_order_tracker import ClientOrderTracker
from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.exchange.wazirx import (
    wazirx_constants as CONSTANTS,
    wazirx_utils,
    wazirx_web_utils as web_utils,
)
from hummingbot.connector.exchange.wazirx.wazirx_api_key_pool import WazirxApiKeyPool
from hummingbot.connector.exchange.wazirx.wazirx_api_order_book_data_source import WazirxAPIOrderBookDataSource
from hummingbot.connector.exchange.wazirx.wazirx_api_user_stream_data_source import WazirxAPIUserStreamDataSource
from hummingbot.connector.exchange.wazirx.wazirx_auth import WazirxAuth, WazirxTimestampSequence
from hummingbot.connector.exchange.wazirx.wazirx_utils import exchange_time_seconds, stream_symbol
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.core.data_type.common import OpenOrder, OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate, TradeUpdate
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.trade_fee import DeductedFromReturnsTradeFee, TokenAmount, TradeFeeBase
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.web_assistant.connections.data_types import RESTMethod, RESTRequest
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


class WazirxAPIError(IOError):
    """A signed request that WazirX answered with an HTTP error status (and WazirX error code, if any)."""

    def __init__(self, message: str, status: int, code: Optional[int] = None):
        super().__init__(message)
        self.status = status
        self.code = code


class WazirxOrderTracker(ClientOrderTracker):
    """
    Drops the real trades of an order whose fill was recorded in full from its terminal orderUpdate (see
    WazirxExchange._record_outstanding_fill). They are the same execution under the venue's own trade id, which
    the trade-id dedup can't match. Every fill path applies trades through here: the reads the account stream asks
    for, the regular REST check, and any direct caller of _all_trade_updates_for_order, which itself still reports
    what REST says.
    """

    def __init__(self, connector, synthesized_fill_order_ids: set):
        super().__init__(connector=connector)
        self._synthesized_fill_order_ids = synthesized_fill_order_ids

    def process_trade_update(self, trade_update: TradeUpdate):
        if trade_update.client_order_id in self._synthesized_fill_order_ids:
            return
        super().process_trade_update(trade_update)


class WazirxExchange(ExchangePyBase):
    """
    WazirX exchange connector for spot trading.

    WazirX rate-limits each API key separately, so the connector accepts up to five
    comma-separated keys from one account and rotates signed requests across them.

    Order books, trades and the account come from WazirX's websocket streams; REST backs them up. While the account
    stream is up the account is read over REST every minute, and every 5 s while it is down.
    """

    UPDATE_ORDER_STATUS_MIN_INTERVAL = 10.0
    LONG_POLL_INTERVAL = CONSTANTS.REST_CHECK_INTERVAL
    # A stream message about an order this connector is still creating is kept this long (_hold_early_stream_message).
    EARLY_STREAM_MESSAGE_TTL = 30.0
    # How many times an order's fills are read over REST after the stream tells of new ones, while REST doesn't list
    # them all yet, and the seconds between the reads (_read_fills).
    FILL_READ_ATTEMPTS = 3
    FILL_READ_RETRY_DELAY = 1.0

    web_utils = web_utils

    def __init__(self,
                 wazirx_api_key: str,
                 wazirx_api_secret: str,
                 balance_asset_limit: Optional[Dict[str, Dict[str, Decimal]]] = None,
                 rate_limits_share_pct: Decimal = Decimal("100"),
                 trading_pairs: Optional[List[str]] = None,
                 trading_required: bool = True,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN,
                 ):
        """
        Initialize the WazirX exchange connector.

        ``wazirx_api_key`` and ``wazirx_api_secret`` each take one value, or up to five
        comma-separated values matched by position.
        """
        self._api_credentials = wazirx_utils.parse_api_credentials(
            wazirx_api_key, wazirx_api_secret, required=trading_required)
        self.api_key, self.secret_key = self._api_credentials[0]
        self._timestamp_sequence = WazirxTimestampSequence()
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs
        self._account_stream_listeners: List[Callable[[str, Dict[str, Any]], None]] = []
        # Stream messages about orders not known yet, by exchange order id: [(received at, stream, data)].
        self._early_stream_messages: Dict[str, List[Tuple[float, str, Dict[str, Any]]]] = {}
        # Per client order id: the running REST read of the order's fills, and whether it should read once more.
        self._fill_reads: Dict[str, asyncio.Future] = {}
        self._fill_reads_again: Set[str] = set()
        # Per client order id: what the stream said the order has filled, as the filled amount of its latest order
        # update ("z") and the amounts of its trades ("t" -> "q"), each rounded by _stream_amount.
        self._stream_filled: Dict[str, Decimal] = {}
        self._stream_trades: Dict[str, Dict[str, Decimal]] = {}
        # Per client order id: the stream order update applied last, while it waits for the order's fills.
        self._order_update_turns: Dict[str, asyncio.Future] = {}
        # Orders recorded in full from a terminal orderUpdate (see _record_outstanding_fill). Set before
        # super().__init__, which creates the order tracker that reads it.
        self._synthesized_fill_order_ids: set = set()
        super().__init__(balance_asset_limit, rate_limits_share_pct)
        self._key_pool = WazirxApiKeyPool(
            auths=[self._auth] + [self._create_auth(key, secret) for key, secret in self._api_credentials[1:]],
            rate_limits=CONSTANTS.RATE_LIMITS,
            limits_share_pct=rate_limits_share_pct,
        )
        self._clock_resync_lock = asyncio.Lock()
        self._clock_resynced_at = 0.0

        if trading_required and trading_pairs:
            for pair in trading_pairs:
                parts = pair.split("-")
                if len(parts) == 2:
                    for asset in parts:
                        self._account_balances[asset] = Decimal("0")
                        self._account_available_balances[asset] = Decimal("0")

    @property
    def authenticator(self):
        return self._create_auth(self.api_key, self.secret_key)

    def _create_auth(self, api_key: str, secret_key: str) -> WazirxAuth:
        return WazirxAuth(
            api_key=api_key,
            secret_key=secret_key,
            time_provider=self._time_synchronizer,
            timestamp_sequence=self._timestamp_sequence,
        )

    @property
    def name(self) -> str:
        return "wazirx"

    @property
    def rate_limits_rules(self):
        return CONSTANTS.RATE_LIMITS

    @property
    def domain(self):
        return self._domain

    @property
    def client_order_id_max_length(self):
        return CONSTANTS.MAX_ORDER_ID_LEN

    @property
    def client_order_id_prefix(self):
        return CONSTANTS.HBOT_ORDER_ID_PREFIX

    @property
    def trading_rules_request_path(self):
        return CONSTANTS.EXCHANGE_INFO_PATH_URL

    @property
    def trading_pairs_request_path(self):
        return CONSTANTS.EXCHANGE_INFO_PATH_URL

    @property
    def check_network_request_path(self):
        return CONSTANTS.PING_PATH_URL

    @property
    def trading_pairs(self):
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        return True

    @property
    def is_trading_required(self) -> bool:
        return self._trading_required

    def supported_order_types(self):
        return [OrderType.LIMIT, OrderType.LIMIT_MAKER]

    async def get_all_pairs_prices(self) -> List[Dict[str, str]]:
        pairs_prices = await self._api_get(path_url=CONSTANTS.TICKERS_PATH_URL)
        return pairs_prices

    async def get_all_24h_volume_tickers(self, trading_pairs: Optional[List[str]] = None) -> List[Dict[str, str]]:
        if not trading_pairs:
            return await self._api_get(path_url=CONSTANTS.TICKERS_PATH_URL)
        results = []
        for tp in trading_pairs:
            base, quote = tp.split("-", 1)
            symbol = f"{base.lower()}{quote.lower()}"
            try:
                resp = await self._api_get(
                    path_url=CONSTANTS.TICKER_24HR_PATH_URL,
                    params={"symbol": symbol},
                )
                if isinstance(resp, dict):
                    results.append(resp)
                elif isinstance(resp, list):
                    results.extend(resp)
            except Exception:
                self.logger().warning(f"Skipping {tp}: symbol not found on {self.name}")
        return results

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception):
        error_msg = str(request_exception)
        return "2098" in error_msg or "out of receiving window" in error_msg.lower()

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        return "Order does not exist" in str(status_update_exception)

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        return "Order does not exist" in str(cancelation_exception)

    def _is_user_stream_initialized(self):
        # Ready without the account stream: until it is up, the account is read over REST every few seconds.
        return True

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        return web_utils.build_api_factory(
            throttler=self._throttler,
            time_synchronizer=self._time_synchronizer,
            domain=self._domain,
            auth=self._auth)

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        return WazirxAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,
            domain=self.domain,
            api_factory=self._web_assistants_factory)

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        return WazirxAPIUserStreamDataSource(
            auth=self._auth,
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
        )

    async def _wazirx_request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        is_auth_required: bool = False
    ) -> Dict[str, Any]:
        """
        Make an authenticated or unauthenticated request to the WazirX API.
        """
        params = params or {}
        if is_auth_required:
            return await self._signed_request(method=method.upper(), path=path, params=params)

        url = f"{CONSTANTS.REST_URL}{path}"
        async with aiohttp.ClientSession() as session:
            headers = {}
            if method.upper() == "GET":
                async with session.get(url, params=params, headers=headers) as response:
                    return await self._handle_response(response, method, url)
            elif method.upper() == "POST":
                body = urlencode(params)
                async with session.post(url, data=body, headers=headers) as response:
                    return await self._handle_response(response, method, url)
            else:
                raise ValueError(f"Unsupported HTTP method: {method}")

    async def _signed_request(
        self,
        method: str,
        path: str,
        params: Dict[str, Any],
        key_index: Optional[int] = None,
    ) -> Any:
        """
        Sends a signed request with the next API key that has room on this endpoint.
        On 429 the key rests and the request is retried once (WazirX did not process it); the pool
        moves it to another key, or waits out the rest when there is only one. A key WazirX refuses
        is taken out of rotation and the request moves on. On 418 signed requests pause; on error
        2098 the clock is resynced and the request retried once. ``key_index`` pins one key, with no retries.
        """
        url = f"{CONSTANTS.REST_URL}{path}"
        limit_id = CONSTANTS.ORDER_LIMIT_IDS.get((method, path), path)
        rate_limit_retried = False
        clock_resynced = False
        while True:
            index = await self._key_pool.acquire(limit_id, index=key_index)
            auth = self._key_pool.auth(index)
            sent_at = time.monotonic()
            status, retry_after, payload = await self._send_signed_request(
                auth=auth, method=method, url=url, params=params)
            key_label = self._key_pool.label(index)
            if self.logger().isEnabledFor(logging.DEBUG):
                order_id = params.get("orderId") or (
                    payload.get("id") if status < 400 and isinstance(payload, dict) else None)
                order_note = f" order {order_id}" if order_id else ""
                self.logger().debug(
                    f"WazirX {method} {path}{order_note} used API {key_label} ({auth.api_key[:4]}...): HTTP {status}")
            if status < 400:
                return payload

            error = WazirxAPIError(
                f"Error executing request {method} {url} with WazirX API {key_label}. "
                f"HTTP status is {status}. Error: {payload}",
                status=status,
                code=self._error_code(payload),
            )
            if status == CONSTANTS.RATE_LIMITED_HTTP_STATUS:
                self._key_pool.rest(
                    index, limit_id, self._retry_after_seconds(retry_after, CONSTANTS.DEFAULT_RATE_LIMIT_COOLDOWN))
                if key_index is None and not rate_limit_retried:
                    rate_limit_retried = True
                    self.logger().warning(f"WazirX rate-limited API {key_label} on {limit_id}; retrying.")
                    continue
            elif status == CONSTANTS.IP_BANNED_HTTP_STATUS:
                pause = self._retry_after_seconds(retry_after, CONSTANTS.DEFAULT_IP_BAN_COOLDOWN)
                self._key_pool.pause(pause)
                self.logger().error(f"WazirX banned this IP (HTTP 418). Signed requests are paused for {pause:.0f}s.")
            elif key_index is None and self._is_api_key_rejected(error) and self._drop_key(index, error):
                continue
            elif not clock_resynced and self._is_request_exception_related_to_time_synchronizer(error):
                clock_resynced = True
                await self._resync_clock(sent_at)
                continue
            raise error

    async def _send_signed_request(
        self,
        auth: WazirxAuth,
        method: str,
        url: str,
        params: Dict[str, Any],
    ) -> Tuple[int, Optional[str], Any]:
        """Returns the HTTP status, the Retry-After header, and the JSON body (raw text on error)."""
        if method not in ("GET", "POST", "DELETE"):
            raise ValueError(f"Unsupported HTTP method: {method}")
        _, query_string = await auth.add_auth_params(params)
        request = RESTRequest(
            method=RESTMethod[method],
            url=f"{url}?{query_string}" if method == "GET" else url,
            data=None if method == "GET" else query_string,
            headers=auth.get_headers(),
        )
        # Shared HTTP session, no throttling here: the key pool already paced this request.
        rest_assistant = await self._web_assistants_factory.get_rest_assistant()
        response = await rest_assistant.call(request=request, timeout=CONSTANTS.SIGNED_REQUEST_TIMEOUT)
        if response.status >= 400:
            return response.status, response.headers.get("Retry-After"), await response.text()
        return response.status, None, await response.json()

    @staticmethod
    def _retry_after_seconds(retry_after: Optional[str], default: float) -> float:
        try:
            seconds = float(retry_after)
        except (TypeError, ValueError):
            return default
        return seconds if seconds > 0 else default

    @staticmethod
    def _error_code(payload: Any) -> Optional[int]:
        try:
            return int(json.loads(payload)["code"])
        except (TypeError, ValueError, KeyError):
            return None

    @staticmethod
    def _is_api_key_rejected(error: WazirxAPIError) -> bool:
        return (error.status == CONSTANTS.UNAUTHORIZED_HTTP_STATUS
                or error.code in CONSTANTS.API_KEY_REJECTED_ERROR_CODES)

    def _drop_key(self, index: int, error: WazirxAPIError) -> bool:
        """Takes a key WazirX refused out of rotation; returns False when it is the only key left."""
        active = self._key_pool.active_indexes
        remaining = [i for i in active if i != index]
        if not remaining:
            return False
        if index in active:
            self._key_pool.set_active(remaining)
            self.logger().error(
                f"WazirX rejected API {self._key_pool.label(index)}, so it is out of rotation until the "
                f"connector restarts. {error}")
        return True

    async def _resync_clock(self, failed_request_sent_at: float):
        """Resyncs the clock once for all requests that got error 2098 together."""
        async with self._clock_resync_lock:
            if self._clock_resynced_at > failed_request_sent_at:
                return
            self._time_synchronizer.clear_time_offset_ms_samples()
            await self._update_time_synchronizer(pass_on_non_cancelled_error=True)
            self._clock_resynced_at = time.monotonic()

    async def start_network(self):
        if self.is_trading_required and self._key_pool.size > 1:
            await self._check_api_keys()
        await super().start_network()

    async def _check_api_keys(self):
        """
        Drops keys WazirX refuses at start-up (bad key or secret, IP not whitelisted). Other errors
        keep the key, and every key stays if the check times out or WazirX refuses all of them.
        """
        indexes = list(range(self._key_pool.size))
        try:
            errors = await asyncio.wait_for(
                asyncio.gather(*(self._check_api_key(index) for index in indexes)),
                timeout=CONSTANTS.API_KEY_CHECK_TIMEOUT,
            )
        except asyncio.TimeoutError:
            self.logger().warning("The WazirX API key check timed out; starting with every key.")
            self._key_pool.set_active(indexes)
            return

        rejected = [index for index, error in zip(indexes, errors) if error is not None]
        if len(rejected) == len(indexes):
            self.logger().error("WazirX rejected every API key at start-up; keeping all of them in rotation.")
            self._key_pool.set_active(indexes)
            return
        for index, error in zip(indexes, errors):
            if error is not None:
                self.logger().error(
                    f"WazirX rejected API {self._key_pool.label(index)} at start-up, so it is left out of "
                    f"rotation until the connector restarts. {error}")
        active = [index for index in indexes if index not in rejected]
        self._key_pool.set_active(active)
        self.logger().info(f"Rotating signed WazirX requests across {len(active)} of {len(indexes)} API keys.")

    async def _check_api_key(self, index: int) -> Optional[WazirxAPIError]:
        """Returns WazirX's error if it rejected the key, else None."""
        try:
            await self._signed_request(
                method="GET", path=CONSTANTS.USER_BALANCES_PATH_URL, params={}, key_index=index)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if isinstance(error, WazirxAPIError) and self._is_api_key_rejected(error):
                return error
            self.logger().warning(f"Could not check WazirX API {self._key_pool.label(index)}: {error}")
        return None

    async def _handle_response(self, response: aiohttp.ClientResponse, method: str, url: str) -> Dict[str, Any]:
        if response.status >= 400:
            error_text = await response.text()
            raise IOError(f"Error executing request {method} {url}. HTTP status is {response.status}. Error: {error_text}")
        return await response.json()

    def _get_fee(self,
                 base_currency: str,
                 quote_currency: str,
                 order_type: OrderType,
                 order_side: TradeType,
                 amount: Decimal,
                 price: Decimal = s_decimal_NaN,
                 is_maker: Optional[bool] = None) -> TradeFeeBase:
        is_maker = order_type in [OrderType.LIMIT, OrderType.LIMIT_MAKER]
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
        Place an order on the WazirX exchange.
        """
        symbol = trading_pair.replace("-", "").lower()

        wazirx_order_type = "limit" if order_type in [OrderType.LIMIT, OrderType.LIMIT_MAKER] else order_type.name.lower()

        params = {
            "symbol": symbol,
            "side": trade_type.name.lower(),
            "type": wazirx_order_type,
            "quantity": f"{amount:f}",
        }
        if order_type.is_limit_type():
            params["price"] = f"{price:f}"

        try:
            resp = await self._wazirx_request(
                method="POST",
                path=CONSTANTS.CREATE_ORDER_PATH_URL,
                params=params,
                is_auth_required=True
            )
            order_id = str(resp.get("id", resp.get("orderId", "")))
            executed_amount = float(resp.get("executedQty", 0))
            return order_id, executed_amount
        except Exception:
            raise

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder):
        symbol = tracked_order.trading_pair.replace("-", "").lower()

        exchange_order_id = tracked_order.exchange_order_id
        if not exchange_order_id:
            self.logger().warning(f"Cannot cancel order {order_id}: no exchange order ID available")
            return False

        params = {
            "symbol": symbol,
            "orderId": exchange_order_id,
        }
        try:
            resp = await self._wazirx_request(
                method="DELETE",
                path=CONSTANTS.CANCEL_ORDER_PATH_URL,
                params=params,
                is_auth_required=True
            )
            return resp.get("id") is not None or resp.get("orderId") is not None
        except Exception as e:
            self.logger().warning(f"Cancel order {order_id} failed: {e}")
            return False

    async def _format_trading_rules(self, exchange_info_dict: Dict[str, Any]) -> List[TradingRule]:
        """
        Format trading rules from exchange info
        """
        if isinstance(exchange_info_dict, list):
            trading_pair_rules = exchange_info_dict
        else:
            trading_pair_rules = exchange_info_dict.get("symbols", [])

        retval: List[TradingRule] = []

        for rule in trading_pair_rules:
            try:
                symbol = rule.get("symbol", "")
                if not symbol:
                    continue

                base_asset = rule.get("baseAsset", "")
                quote_asset = rule.get("quoteAsset", "")
                if not base_asset or not quote_asset:
                    continue

                hb_trading_pair = f"{base_asset.upper()}-{quote_asset.upper()}"

                filters = rule.get("filters", [])
                price_filter = next((f for f in filters if f.get("filterType") == "PRICE_FILTER"), {})
                lot_size_filter = next((f for f in filters if f.get("filterType") == "LOT_SIZE"), {})
                min_notional_filter = next(
                    (f for f in filters if f.get("filterType") in ["MIN_NOTIONAL", "NOTIONAL"]),
                    {},
                )

                try:
                    min_order_size = Decimal(lot_size_filter.get("minQty", "1e-8"))
                except Exception:
                    min_order_size = Decimal("1e-8")

                try:
                    max_order_size = Decimal(lot_size_filter.get("maxQty", "1e8"))
                except Exception:
                    max_order_size = Decimal("1e8")

                try:
                    tick_size = Decimal(price_filter.get("tickSize", "1e-8"))
                except Exception:
                    tick_size = Decimal("1e-8")

                try:
                    step_size = Decimal(lot_size_filter.get("stepSize", "1e-8"))
                except Exception:
                    step_size = Decimal("1e-8")

                try:
                    min_notional = Decimal(min_notional_filter.get("minNotional", "0"))
                except Exception:
                    min_notional = Decimal("0")

                trading_rule = TradingRule(
                    trading_pair=hb_trading_pair,
                    min_order_size=min_order_size,
                    max_order_size=max_order_size,
                    min_price_increment=tick_size,
                    min_base_amount_increment=step_size,
                    min_quote_amount_increment=step_size,
                    min_notional_size=min_notional,
                )
                retval.append(trading_rule)
            except Exception:
                self.logger().exception(f"Error parsing the trading pair rule {rule}. Skipping.")

        return retval

    async def _update_trading_fees(self):
        return

    # ------------------------------------------------------------------------------------- account stream

    async def _user_stream_event_listener(self):
        """
        Processes the account stream's messages (WazirxAPIUserStreamDataSource), for the whole account: those about
        this connector's orders move their states and fills, and balance changes update the balances. Each message is
        passed to the account stream listeners first (add_account_stream_listener).

        Fills are read over REST, at once, when the stream tells of new ones (an own trade, or an order update whose
        filled amount grew): nothing has shown yet that the stream's trade ids ("t") are myTrades' ids, and if they
        weren't, taking fills from both would count each fill twice.
        """
        async for event_message in self._iter_user_event_queue():
            try:
                stream, data = event_message.get("stream"), event_message.get("data")
                if stream in CONSTANTS.PRIVATE_STREAMS and isinstance(data, dict):
                    self._process_account_stream_message(stream, data)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error(f"Unexpected error processing a WazirX account stream message: {event_message}",
                                    exc_info=True)

    def add_account_stream_listener(self, listener: Callable[[str, Dict[str, Any]], None]):
        """
        Has listener(kind, message) called with every message of the account stream, for the whole account and not
        only this connector's orders. Messages are in these words (values as WazirX sends them, mostly strings):
        - "order": id, client_order_id, symbol ("btcinr"), side (BUY or SELL), type, status (open, partially_filled,
          untriggered, filled or cancelled), price, quantity, filled, avg_price, updated_at (epoch ms);
        - "trade": trade_id, order_id, client_order_id, symbol, side, price, quantity, quote_amount, fee, fee_asset,
          maker, timestamp (epoch ms). WazirX's trade history (get_account_fills) has more: the TDS on sells;
        - "balance": asset, available, locked, one message per asset.
        After the stream reconnects it is called with ("reconnected", {}): messages sent while it was down are lost,
        so a listener should read the account over REST then. A listener must return quickly; an error it raises is
        logged and the stream goes on.
        """
        self._account_stream_listeners.append(listener)

    def remove_account_stream_listener(self, listener: Callable[[str, Dict[str, Any]], None]):
        if listener in self._account_stream_listeners:
            self._account_stream_listeners.remove(listener)

    def _tell_account_stream_listeners(self, kind: str, message: Dict[str, Any]):
        for listener in list(self._account_stream_listeners):
            try:
                listener(kind, message)
            except Exception:
                self.logger().error(f"An account stream listener failed on a {kind} message.", exc_info=True)

    async def _sync_after_user_stream_gap(self, reconnected: bool = True):
        """
        Reads over REST what the account stream may have missed before it subscribed: the balances, and the status and
        fills of the orders this connector tracks. WazirX doesn't resend stream messages, and while the stream is up
        the regular REST check runs only once a minute (CONSTANTS.REST_CHECK_INTERVAL). After a reconnect the account
        stream listeners are told first.
        """
        if reconnected:
            self._tell_account_stream_listeners(CONSTANTS.ACCOUNT_STREAM_RECONNECTED, {})
        try:
            await self._update_balances()
            await self._update_order_status()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.logger().warning(f"Could not read the account over REST after the account stream subscribed: {e}")

    def _process_account_stream_message(self, stream: str, data: Dict[str, Any], tell_listeners: bool = True):
        if stream == CONSTANTS.ACCOUNT_POSITION_STREAM:
            self._process_stream_balances(data, tell_listeners)
            return
        is_order_update = stream == CONSTANTS.ORDER_UPDATE_STREAM
        if tell_listeners:
            if is_order_update:
                self._tell_account_stream_listeners("order", self._stream_order_message(data))
            else:
                self._tell_account_stream_listeners("trade", self._stream_trade_message(data))
        exchange_order_id = str(data.get("i" if is_order_update else "o") or "")
        order = (self._order_tracker.all_fillable_orders_by_exchange_order_id.get(exchange_order_id)
                 if exchange_order_id else None)
        if order is None:
            self._hold_early_stream_message(exchange_order_id, stream, data)
        elif is_order_update:
            self._process_stream_order_update(order, data)
        else:
            trade_id = str(data.get("t") or "")
            if trade_id:
                self._stream_trades.setdefault(order.client_order_id, {})[trade_id] = self._stream_amount(data.get("q"))
            self._read_fills_soon(order)

    def _process_stream_order_update(self, order: InFlightOrder, data: Dict[str, Any]):
        """
        Applies an order update to a tracked order. One that shows fills the order doesn't have yet is applied after
        they are read over REST, and so are the order's updates after it, in the order the stream sent them. If the
        order is finished and REST still doesn't list them all, the rest is recorded from the update itself
        (_record_outstanding_fill).
        """
        filled = self._stream_amount(data.get("z"))
        client_order_id = order.client_order_id
        self._stream_filled[client_order_id] = max(self._stream_filled.get(client_order_id, Decimal(0)), filled)
        read = self._read_fills_soon(order) if filled > order.executed_amount_base else None
        new_state = self._order_state(data.get("X"), filled)
        if new_state is None or client_order_id not in self._order_tracker.all_updatable_orders:
            return  # a state this connector doesn't know, or an order it is done with (its fills are still read)
        update = OrderUpdate(
            trading_pair=order.trading_pair,
            update_timestamp=exchange_time_seconds(data.get("O") or data.get("E")) or self.current_timestamp,
            new_state=new_state,
            client_order_id=client_order_id,
            exchange_order_id=str(data.get("i")),
        )
        previous = self._order_update_turns.get(client_order_id)
        if previous is not None and previous.done():
            previous = None
        if previous is None and read is None:
            self._order_tracker.process_order_update(update)
            return
        turn = safe_ensure_future(self._apply_order_update_after([previous, read], update, order, data))
        self._order_update_turns[client_order_id] = turn
        turn.add_done_callback(lambda done, key=client_order_id: self._end_order_update_turn(key, done))

    async def _apply_order_update_after(self, waits: List[Optional[asyncio.Future]], update: OrderUpdate,
                                        order: InFlightOrder, data: Dict[str, Any]):
        for waited in waits:
            if waited is not None:
                await asyncio.wait([waited])
        if update.new_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
            self._record_outstanding_fill(order, data, update.exchange_order_id)
        self._order_tracker.process_order_update(update)

    def _end_order_update_turn(self, client_order_id: str, turn: asyncio.Future):
        if self._order_update_turns.get(client_order_id) is turn:
            del self._order_update_turns[client_order_id]

    def _read_fills_soon(self, order: InFlightOrder) -> asyncio.Future:
        """
        Reads the order's fills over REST now (_read_fills), one read per order at a time. Asked while one runs, it
        returns that read, which then reads again at once if its answer lacks a fill the stream told of. Returns the
        read's task.
        """
        read = self._fill_reads.get(order.client_order_id)
        if read is not None and not read.done():
            self._fill_reads_again.add(order.client_order_id)
            return read
        read = safe_ensure_future(self._read_fills(order))
        self._fill_reads[order.client_order_id] = read
        return read

    async def _read_fills(self, order: InFlightOrder):
        """
        Reads the order's fills over REST until they add up to what the stream said it filled: myTrades may not list a
        fill yet when the stream tells of it.
        - It stops as soon as the fills add up, also when messages came during the read: the answer may already list
          their fills, and another read would only wait for the rate limit (2 myTrades reads per 1.5 s).
        - Short of a fill, it reads again at once when the stream told of a fill during the read. Otherwise it waits
          FILL_READ_RETRY_DELAY seconds first, FILL_READ_ATTEMPTS - 1 times at most. The regular REST check reads any
          fill still missing, but not once the order is finished: then the order update gives it
          (_record_outstanding_fill). Reads again for news don't use up those waits: that would leave a lagging trade
          history (live, myTrades can list a fill a second or more after the stream) only the time of the reads
          themselves.
        """
        client_order_id = order.client_order_id
        waits = 0
        try:
            while True:
                self._fill_reads_again.discard(client_order_id)
                for trade_update in await self._trade_updates_from_rest(order):
                    self._order_tracker.process_trade_update(trade_update)
                if order.executed_amount_base >= self._stream_filled_amount(client_order_id):
                    return
                if client_order_id in self._fill_reads_again:
                    continue
                if waits >= self.FILL_READ_ATTEMPTS - 1:
                    break
                waits += 1
                await self._sleep(self.FILL_READ_RETRY_DELAY)
            self.logger().warning(
                f"WazirX's trade history doesn't list every fill of order {client_order_id} yet (filled "
                f"{order.executed_amount_base} of {self._stream_filled_amount(client_order_id)}, says the stream).")
        finally:
            self._fill_reads.pop(client_order_id, None)
            self._fill_reads_again.discard(client_order_id)
            self._forget_stream_fills_of_finished_orders()

    def _stream_filled_amount(self, client_order_id: str) -> Decimal:
        trades = self._stream_trades.get(client_order_id, {})
        return max(self._stream_filled.get(client_order_id, Decimal(0)), sum(trades.values(), Decimal(0)))

    def _forget_stream_fills_of_finished_orders(self):
        fillable = self._order_tracker.all_fillable_orders
        for remembered in (self._stream_filled, self._stream_trades):
            for client_order_id in [key for key in remembered if key not in fillable]:
                del remembered[client_order_id]

    def _hold_early_stream_message(self, exchange_order_id: str, stream: str, data: Dict[str, Any]):
        """
        Keeps a message about an order this connector doesn't know while one of its own orders still waits for
        WazirX's answer to the request that created it: WazirX can send an order's updates, and even its fills, before
        that answer. _place_order_and_process_update replays them once the order's id is known. Kept
        EARLY_STREAM_MESSAGE_TTL seconds at most: most are of other orders on the account (other bots, people).
        """
        if not exchange_order_id or all(order.exchange_order_id is not None
                                        for order in self._order_tracker.active_orders.values()):
            return
        now = self._time()
        for key in [key for key, held in self._early_stream_messages.items()
                    if now - held[0][0] > self.EARLY_STREAM_MESSAGE_TTL]:
            del self._early_stream_messages[key]
        self._early_stream_messages.setdefault(exchange_order_id, []).append((now, stream, data))

    async def _place_order_and_process_update(self, order: InFlightOrder, **kwargs) -> str:
        exchange_order_id = str(await super()._place_order_and_process_update(order, **kwargs))
        # Known from now on, also to stream messages processed before the order update queued above is.
        order.update_exchange_order_id(exchange_order_id)
        for _, stream, data in self._early_stream_messages.pop(exchange_order_id, []):
            self._process_account_stream_message(stream, data, tell_listeners=False)
        return exchange_order_id

    def _process_stream_balances(self, data: Dict[str, Any], tell_listeners: bool):
        rows = data.get("B")
        for row in rows if isinstance(rows, list) else []:
            asset = str(row.get("a") or "").upper() if isinstance(row, dict) else ""
            if not asset:
                continue
            if tell_listeners:
                self._tell_account_stream_listeners(
                    "balance", {"asset": asset, "available": row.get("b"), "locked": row.get("l")})
            available = self._decimal(row.get("b"))
            self._account_available_balances[asset] = available
            self._account_balances[asset] = available + self._decimal(row.get("l"))

    def _stream_order_message(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """An orderUpdate in the words of add_account_stream_listener."""
        status = str(data.get("X") or "").lower()
        return {
            "id": str(data.get("i") or ""),
            "client_order_id": str(data.get("c") or ""),
            "symbol": str(data.get("s") or ""),
            "side": self._stream_side(data.get("S")),
            "type": data.get("o"),
            "status": ("partially_filled" if status == "wait" and self._decimal(data.get("z")) > 0
                       else CONSTANTS.ORDER_STATUS_NAMES.get(status, status)),
            "price": data.get("p"),
            "quantity": data.get("V"),
            "filled": data.get("z"),
            "avg_price": data.get("v"),
            "updated_at": data.get("O") or data.get("E"),
        }

    def _stream_trade_message(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """An ownTrade in the words of add_account_stream_listener."""
        return {
            "trade_id": str(data.get("t") or ""),
            "order_id": str(data.get("o") or ""),
            "client_order_id": str(data.get("c") or ""),
            "symbol": str(data.get("s") or ""),
            "side": self._stream_side(data.get("S")),
            "price": data.get("p"),
            "quantity": data.get("q"),
            "quote_amount": data.get("w"),
            "fee": data.get("f"),
            "fee_asset": str(data.get("U") or "").upper(),
            "maker": data.get("m"),
            "timestamp": data.get("E"),
        }

    @staticmethod
    def _stream_side(value: Any) -> str:
        """BUY or SELL: WazirX says buy or sell in order updates, and bid or ask in trades."""
        side = str(value or "").lower()
        return "BUY" if side in ("buy", "bid") else "SELL" if side in ("sell", "ask") else side.upper()

    @staticmethod
    def _order_state(status: Any, filled: Any) -> Optional[OrderState]:
        """The order state of a WazirX status ("wait" is partly filled once it has fills); None for an unknown one."""
        state = CONSTANTS.ORDER_STATE.get(str(status or "").lower())
        if state == OrderState.OPEN and WazirxExchange._decimal(filled) > 0:
            return OrderState.PARTIALLY_FILLED
        return state

    @staticmethod
    def _decimal(value: Any) -> Decimal:
        try:
            return Decimal(str(value)) if value not in (None, "") else Decimal(0)
        except (InvalidOperation, ValueError):
            return Decimal(0)

    @staticmethod
    def _stream_amount(value: Any) -> Decimal:
        """
        An amount from the account stream, rounded to 15 significant digits. WazirX writes some amounts as binary
        floats, like "0.5900000000000001" for a fill REST lists as 0.59 (live, 7 Dec 2026); taken as they are, REST's
        exact fills never add up to them. No real amount has more digits than a float holds.
        """
        amount = WazirxExchange._decimal(value)
        if not amount.is_finite() or not amount:
            return amount
        return Decimal(format(amount.quantize(Decimal(1).scaleb(amount.adjusted() - 14)).normalize(), "f"))

    def _create_order_tracker(self) -> ClientOrderTracker:
        return WazirxOrderTracker(connector=self, synthesized_fill_order_ids=self._synthesized_fill_order_ids)

    def _record_outstanding_fill(self, tracked_order: InFlightOrder, data: Dict[str, Any],
                                 exchange_order_id: str) -> None:
        """
        Synthesize the not-yet-recorded portion of a terminal ``orderUpdate``.

        ``z`` is the cumulative executed base quantity on the frame. If it exceeds
        what the tracker has applied, WazirX's trade history doesn't list every fill
        yet although it was read for them (``_read_fills``) — and once the terminal
        state is processed the completion event is already emitted, so waiting longer
        is too late: a cancelled order's fills are never read again, and a filled
        order is forgotten before the next REST check. ``z`` on a terminal frame is the
        order's final executed amount, so this completes the order: its id goes into
        ``_synthesized_fill_order_ids``, and ``WazirxOrderTracker`` drops its real
        trades (REST, keyed on the venue's trade id) from then on instead of counting
        the same execution a second time.
        """
        filled_total = self._stream_amount(data.get("z"))
        delta = filled_total - tracked_order.executed_amount_base
        if delta <= Decimal("0"):
            return  # REST listed every fill — nothing outstanding

        avg_price = self._terminal_average_price(tracked_order, data)
        fee_pct = self.estimate_fee_pct(tracked_order.order_type is OrderType.LIMIT_MAKER)
        fee = TradeFeeBase.new_spot_fee(
            fee_schema=self.trade_fee_schema(),
            trade_type=tracked_order.trade_type,
            percent=fee_pct,
            percent_token=tracked_order.quote_asset,
        )
        self.logger().warning(
            f"WazirX says order {tracked_order.client_order_id} ended with {filled_total} filled, but its trade "
            f"history lists only {tracked_order.executed_amount_base}; recording the other {delta} from the order "
            f"update, at its average price and with an estimated fee."
        )
        self._order_tracker.process_trade_update(TradeUpdate(
            trade_id=f"{exchange_order_id}-{data.get('z')}",
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=exchange_order_id or str(tracked_order.exchange_order_id),
            trading_pair=tracked_order.trading_pair,
            fee=fee,
            fill_base_amount=delta,
            fill_quote_amount=delta * avg_price,
            fill_price=avg_price,
            fill_timestamp=exchange_time_seconds(data.get("O") or data.get("E")) or self.current_timestamp,
        ))
        # Forget orders the tracker no longer holds: no trade can reach them any more.
        self._synthesized_fill_order_ids.intersection_update(self._order_tracker.all_fillable_orders)
        self._synthesized_fill_order_ids.add(tracked_order.client_order_id)

    def _terminal_average_price(self, tracked_order: InFlightOrder, data: Dict[str, Any]) -> Decimal:
        """
        The average fill price on an ``orderUpdate``: its ``v`` field. ``p`` is the order's
        limit price, which overstates a crossing buy (and understates a crossing sell) by how
        far it crossed the book. ``v`` is taken only where a real average can lie: at or better
        than the limit, and within a factor of two of it. Anything else means ``v`` isn't the
        average price the docs describe, so the limit is recorded instead, with a warning.
        """
        limit = self._decimal(data.get("p"))
        if limit <= Decimal("0"):
            limit = tracked_order.price
        average = self._decimal(data.get("v"))
        if tracked_order.trade_type is TradeType.BUY:
            plausible = limit / 2 < average <= limit
        else:
            plausible = limit <= average < limit * 2
        if plausible:
            return average
        self.logger().warning(
            f"WazirX orderUpdate for {tracked_order.client_order_id} gives average price v={data.get('v')!r}, "
            f"which a {tracked_order.trade_type.name} limited at {limit} can't fill at; recording the fill at "
            f"the limit price instead.")
        return limit

    # ------------------------------------------------------------------------------------- REST

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        if order.current_state in [OrderState.FAILED, OrderState.CANCELED]:
            return []
        return await self._trade_updates_from_rest(order)

    async def _trade_updates_from_rest(self, order: InFlightOrder) -> List[TradeUpdate]:
        """The order's fills from myTrades. Errors are logged, and give no fills."""
        trade_updates: List[TradeUpdate] = []

        if order.exchange_order_id is not None:
            symbol = order.trading_pair.replace("-", "").lower()
            params = {
                "symbol": symbol,
                "orderId": order.exchange_order_id,
            }

            try:
                resp = await self._wazirx_request(
                    method="GET",
                    path=CONSTANTS.MY_TRADES_PATH_URL,
                    params=params,
                    is_auth_required=True
                )

                trades = resp if isinstance(resp, list) else resp.get("trades", [])

                for trade in trades:
                    fee = TradeFeeBase.new_spot_fee(
                        fee_schema=self.trade_fee_schema(),
                        trade_type=order.trade_type,
                        percent_token=trade.get("feeCurrency", trade.get("commissionAsset", "")),
                        flat_fees=[
                            TokenAmount(
                                amount=Decimal(trade.get("fee", trade.get("commission", "0"))),
                                token=trade.get("feeCurrency", trade.get("commissionAsset", "")),
                            )
                        ],
                    )

                    trade_update = TradeUpdate(
                        trade_id=str(trade.get("id", "")),
                        client_order_id=order.client_order_id,
                        exchange_order_id=str(trade.get("orderId", "")),
                        trading_pair=order.trading_pair,
                        fee=fee,
                        fill_base_amount=Decimal(trade.get("qty", "0")),
                        fill_quote_amount=Decimal(trade.get("quoteQty", "0")),
                        fill_price=Decimal(trade.get("price", "0")),
                        fill_timestamp=trade.get("time", 0) / 1000,
                    )
                    trade_updates.append(trade_update)
            except Exception as e:
                error_msg = str(e)
                if "429" in error_msg or "Too many" in error_msg:
                    self.logger().warning(f"Rate limit hit while fetching trade updates for order {order.client_order_id}. Will retry later.")
                else:
                    self.logger().error(f"Error fetching trade updates for order {order.client_order_id}: {e}")

        return trade_updates

    async def get_all_account_trades(self, start_time: Optional[int] = None,
                                     end_time: Optional[int] = None,
                                     limit: int = 500,
                                     trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches raw fills for this account from WazirX's ``myTrades`` endpoint,
        across the given (or configured) trading pairs.
        """
        trades: List[Dict[str, Any]] = []
        for trading_pair in trading_pairs or self._trading_pairs or []:
            symbol = trading_pair.replace("-", "").lower()
            params: Dict[str, Any] = {"symbol": symbol, "limit": limit}
            if start_time is not None:
                params["startTime"] = start_time
            if end_time is not None:
                params["endTime"] = end_time

            try:
                resp = await self._wazirx_request(
                    method="GET",
                    path=CONSTANTS.MY_TRADES_PATH_URL,
                    params=params,
                    is_auth_required=True,
                )
                symbol_trades = resp if isinstance(resp, list) else resp.get("trades", [])
                for trade in symbol_trades:
                    if isinstance(trade, dict):
                        trade.setdefault("symbol", symbol)
                        # WazirX's own "symbol" field is the raw concatenated
                        # exchange symbol (e.g. "usdtinr"); surface the
                        # hummingbot-formatted pair too so downstream display
                        # doesn't have to reverse-parse it.
                        trade["trading_pair"] = trading_pair
                        trades.append(trade)
            except Exception as e:
                self.logger().error(f"Error fetching account-wide trade history for {symbol}: {e}")

        return trades

    async def get_open_orders(self) -> List[OpenOrder]:
        """
        Every open order on the account in this connector's trading pairs, whoever placed it: this connector, another
        bot on the same account, or a person. One openOrders call without a symbol lists the whole account. The status
        is "open", "partially_filled", or "untriggered" for a stop-limit order whose trigger price hasn't been reached
        (WazirX says "wait" and "idle"). Errors are raised to the caller.
        """
        response = await self._wazirx_request(
            method="GET",
            path=CONSTANTS.OPEN_ORDERS_PATH_URL,
            is_auth_required=True,
        )
        if not isinstance(response, list):
            raise IOError(f"Unexpected WazirX open orders response: {str(response)[:200]}")
        pairs = {trading_pair.replace("-", "").lower(): trading_pair for trading_pair in self._trading_pairs or []}
        open_orders: List[OpenOrder] = []
        for order in response:
            trading_pair = pairs.get(str(order.get("symbol", "")).lower())
            if trading_pair is None:
                continue
            executed = Decimal(str(order.get("executedQty") or 0))
            status = str(order.get("status", "")).lower()
            open_orders.append(OpenOrder(
                client_order_id=str(order.get("clientOrderId") or ""),
                trading_pair=trading_pair,
                price=Decimal(str(order.get("price") or 0)),
                amount=Decimal(str(order.get("origQty") or 0)),
                executed_amount=executed,
                status=("partially_filled" if status == "wait" and executed > 0
                        else CONSTANTS.OPEN_ORDER_STATUS.get(status, status)),
                order_type=OrderType.MARKET if order.get("type") == "market" else OrderType.LIMIT,
                is_buy=str(order.get("side", "")).lower() == "buy",
                time=int(order.get("createdTime") or 0),
                exchange_order_id=str(order.get("id") or ""),
            ))
        return open_orders

    async def get_account_fills(self, since_ms: int) -> List[Dict[str, Any]]:
        """
        Every fill of the account in this connector's trading pairs at or after `since_ms` (epoch ms), oldest first,
        for the account monitor. Nothing is left out: myTrades sends the newest trades first, at most a page at a time,
        so each pair is read back in time until a page comes back short. Each fill has trade_id, order_id,
        trading_pair, side ("BUY" or "SELL"), price, amount, quote_amount, fee, fee_asset, tds and tds_asset (the 1% tax
        WazirX withholds on sells) and timestamp (epoch ms); amounts are Decimals. Errors are raised to the caller.
        """
        fills = [self._account_fill(trading_pair, trade)
                 for trading_pair in self._trading_pairs or []
                 for trade in await self._account_trades_since(trading_pair, int(since_ms))]
        fills.sort(key=lambda fill: (fill["timestamp"], len(fill["trade_id"]), fill["trade_id"]))
        return fills

    async def _account_trades_since(self, trading_pair: str, since_ms: int) -> List[Dict[str, Any]]:
        """One pair's myTrades rows at or after since_ms, read a page at a time from the newest back."""
        symbol = trading_pair.replace("-", "").lower()
        limit = CONSTANTS.MY_TRADES_PAGE_LIMIT
        trades: Dict[str, Dict[str, Any]] = {}
        end_ms: Optional[int] = None
        stepped_past = False
        while True:
            params: Dict[str, Any] = {"symbol": symbol, "startTime": since_ms, "limit": limit}
            if end_ms is not None:
                params["endTime"] = end_ms
            page = await self._wazirx_request(
                method="GET",
                path=CONSTANTS.MY_TRADES_PATH_URL,
                params=params,
                is_auth_required=True,
            )
            if not isinstance(page, list):
                raise IOError(f"Unexpected WazirX trade history response for {symbol}: {str(page)[:200]}")
            rows = [row for row in page if int(row.get("time") or 0) >= since_ms]
            new_rows = [row for row in rows if str(row.get("id")) not in trades]
            trades.update((str(row.get("id")), row) for row in new_rows)
            if len(page) < limit or not rows:
                return list(trades.values())
            oldest = min(int(row.get("time") or 0) for row in rows)
            if new_rows:
                # endTime is inclusive: the oldest second comes again, and the trades read already are skipped.
                end_ms, stepped_past = oldest, False
            elif not stepped_past:
                # A whole page of trades read already: more trades share this second than a page holds.
                self.logger().warning(f"WazirX: more than {limit} trades of {symbol} at {oldest} ms; some of that "
                                      "second's trades may be missing from the account's fills.")
                end_ms, stepped_past = oldest - 1, True
            else:
                raise IOError(f"WazirX trade history for {symbol} doesn't go back past {oldest} ms (endTime ignored?)")
            if end_ms < since_ms:
                return list(trades.values())

    @staticmethod
    def _account_fill(trading_pair: str, trade: Dict[str, Any]) -> Dict[str, Any]:
        """A myTrades row in the account monitor's words."""
        price = Decimal(str(trade.get("price") or 0))
        amount = Decimal(str(trade.get("qty") or 0))
        quote_amount = trade.get("quoteQty")
        return {
            "trade_id": str(trade.get("id")),
            "order_id": str(trade.get("orderId") or ""),
            "trading_pair": trading_pair,
            "side": str(trade.get("side") or "").upper(),
            "price": price,
            "amount": amount,
            "quote_amount": Decimal(str(quote_amount)) if quote_amount not in (None, "") else price * amount,
            "fee": Decimal(str(trade.get("fee") or 0)),
            "fee_asset": str(trade.get("feeCurrency") or "").upper(),
            "tds": Decimal(str(trade.get("tdsAmount") or 0)),
            "tds_asset": str(trade.get("tdsCurrency") or "").upper(),
            "timestamp": int(trade.get("time") or 0),
        }
    supports_all_open_orders_without_pair = True

    async def get_all_open_orders(self, trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches every open order on the exchange for this account, including orders placed
        outside Hummingbot (e.g. on the WazirX website).

        When ``trading_pairs`` is empty, all open orders across every symbol are fetched in a
        single request (WazirX returns all symbols when no ``symbol`` is passed). Otherwise one
        request is made per trading pair.

        Raises if any request fails, so an empty list always means there are no open orders.
        """
        open_orders: List[Dict[str, Any]] = []

        async def _fetch(params, default_pair):
            resp = await self._wazirx_request(
                method="GET",
                path=CONSTANTS.OPEN_ORDERS_PATH_URL,
                params=params,
                is_auth_required=True,
            )
            orders = resp.get("orders") if isinstance(resp, dict) else resp
            if not isinstance(orders, list):
                raise IOError(f"Unexpected WazirX open orders response: {resp}")
            for order in orders:
                trading_pair = default_pair
                if trading_pair is None:
                    raw_symbol = str(order.get("symbol", "")).lower()
                    try:
                        trading_pair = await self.trading_pair_associated_to_exchange_symbol(symbol=raw_symbol)
                    except KeyError:
                        trading_pair = raw_symbol
                open_orders.append({
                    "exchange_order_id": str(order.get("id", order.get("orderId", ""))),
                    "client_order_id": order.get("clientOrderId") or None,
                    "trading_pair": trading_pair,
                    "trade_type": str(order.get("side", "")).upper(),
                    "order_type": str(order.get("type", "")).upper(),
                    "price": float(order.get("price") or 0),
                    "amount": float(order.get("origQty") or 0),
                    "filled_amount": float(order.get("executedQty") or 0),
                    "status": str(order.get("status", "wait")).upper(),
                    "created_at": order.get("createdTime") or order.get("time"),
                })

        if trading_pairs:
            for trading_pair in trading_pairs:
                await _fetch({"symbol": trading_pair.replace("-", "").lower()}, trading_pair)
        else:
            await _fetch({}, None)
        return open_orders

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        if tracked_order.current_state in [OrderState.FAILED, OrderState.CANCELED]:
            return OrderUpdate(
                client_order_id=tracked_order.client_order_id,
                exchange_order_id=tracked_order.exchange_order_id,
                trading_pair=tracked_order.trading_pair,
                update_timestamp=tracked_order.last_update_timestamp,
                new_state=tracked_order.current_state,
            )

        symbol = tracked_order.trading_pair.replace("-", "").lower()
        params = {
            "symbol": symbol,
            "orderId": tracked_order.exchange_order_id,
        }

        resp = await self._wazirx_request(
            method="GET",
            path=CONSTANTS.ORDER_STATUS_PATH_URL,
            params=params,
            is_auth_required=True
        )

        new_state = self._order_state(resp.get("status"), resp.get("executedQty")) or OrderState.OPEN
        order_update = OrderUpdate(
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=str(resp.get("id", resp.get("orderId", ""))),
            trading_pair=tracked_order.trading_pair,
            update_timestamp=resp.get("updatedTime", resp.get("updateTime", 0)) / 1000,
            new_state=new_state,
        )
        return order_update

    async def _update_balances(self):
        """
        Reads every balance from WazirX's funds endpoint, which lists each asset, held or not. A failed read raises
        (the caller logs it and tries again later), so stale balances are never passed off as fresh; an asset the
        answer no longer lists is dropped.
        """
        response = await self._wazirx_request(
            method="GET",
            path=CONSTANTS.USER_BALANCES_PATH_URL,
            is_auth_required=True
        )
        rows = response if isinstance(response, list) else (
            response.get("balances") if isinstance(response, dict) else None)
        if not isinstance(rows, list):
            raise IOError(f"Unexpected WazirX balances response: {str(response)[:200]}")
        available: Dict[str, Decimal] = {}
        total: Dict[str, Decimal] = {}
        for row in rows:
            asset = str(row.get("asset") or "").upper()
            if not asset:
                continue
            free = Decimal(str(row.get("free") or 0))
            available[asset] = free
            total[asset] = free + Decimal(str(row.get("locked") or 0))
        # Replaced in one go: a row that can't be read leaves the last good balances as they were.
        self._account_available_balances.clear()
        self._account_available_balances.update(available)
        self._account_balances.clear()
        self._account_balances.update(total)

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info: Dict[str, Any]):
        mapping = bidict()
        if isinstance(exchange_info, list):
            symbols_data = exchange_info
        else:
            symbols_data = exchange_info.get("symbols", [])

        for symbol_data in symbols_data:
            symbol = symbol_data.get("symbol", "").lower()
            base_asset = symbol_data.get("baseAsset", "")
            quote_asset = symbol_data.get("quoteAsset", "")
            if symbol and base_asset and quote_asset:
                hb_trading_pair = f"{base_asset.upper()}-{quote_asset.upper()}"
                mapping[symbol] = hb_trading_pair
        self._set_trading_pair_symbol_map(mapping)

    async def get_last_traded_prices(self, trading_pairs: List[str], domain: Optional[str] = None) -> Dict[str, float]:
        """
        Each pair's last trade price, from one read of every market's ticker. Raises when the read fails or misses a
        pair, so that a failure is never taken for a price of 0 (OrderBookTracker tries again later).
        """
        tickers = await self._api_get(path_url=CONSTANTS.TICKERS_PATH_URL)
        if not isinstance(tickers, list):
            raise IOError(f"Unexpected WazirX tickers response: {str(tickers)[:200]}")
        last_prices = {str(ticker.get("symbol") or "").lower(): ticker.get("lastPrice")
                       for ticker in tickers if isinstance(ticker, dict)}
        prices: Dict[str, float] = {}
        for trading_pair in trading_pairs:
            last_price = last_prices.get(stream_symbol(trading_pair))
            if last_price in (None, ""):
                raise KeyError(f"WazirX's tickers have no last price for {trading_pair}")
            prices[trading_pair] = float(last_price)
        return prices
