import asyncio
import json
import logging
import re
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode

import aiohttp
from bidict import bidict
from yarl import URL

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
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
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
    the trade-id dedup can't match. Every fill path applies trades through here: the ownTrade stream, the REST
    poll, and any direct caller of _all_trade_updates_for_order, which itself still reports what REST says.
    """

    def __init__(self, connector, synthesized_fill_order_ids: set):
        super().__init__(connector=connector)
        self._synthesized_fill_order_ids = synthesized_fill_order_ids

    def process_trade_update(self, trade_update: TradeUpdate):
        if trade_update.client_order_id in self._synthesized_fill_order_ids:
            return
        super().process_trade_update(trade_update)


class WazirxExchange(WalletTransferExecutorMixin, ExchangePyBase):
    """
    WazirX exchange connector for spot trading.

    WazirX rate-limits each API key separately, so the connector accepts up to five
    comma-separated keys from one account and rotates signed requests across them.
    """

    UPDATE_ORDER_STATUS_MIN_INTERVAL = 10.0

    web_utils = web_utils

    # Wallet-transfer capabilities (see WalletTransferExecutorMixin)
    supports_sub_to_master_transfer = True
    supports_master_to_sub_transfer = True
    # External transfers: WazirX withdraws only to Address Book entries whitelisted out of band
    # (there is no API to add one), so the destination is an address-book id/name, not an address.
    supports_withdrawal = True
    supports_deposit_address = True
    requires_whitelisted_address = True
    # The withdraw-history endpoint is heavily rate limited (429 / 2136) and `_wazirx_request` is
    # not throttled, so poll withdrawal status conservatively. ERC20 settles in minutes anyway.
    TRANSFER_STATUS_POLL_INTERVAL = 30.0

    def __init__(self,
                 wazirx_api_key: str,
                 wazirx_api_secret: str,
                 wazirx_master_api_key: Optional[str] = None,
                 wazirx_master_api_secret: Optional[str] = None,
                 wazirx_master_email: Optional[str] = None,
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
        self._master_api_key = wazirx_master_api_key or None
        self._master_api_secret = wazirx_master_api_secret or None
        self._master_email = wazirx_master_email or None
        self._master_auth: Optional[WazirxAuth] = None
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs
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

    @staticmethod
    def _is_rate_limited(exception: Exception) -> bool:
        """
        True for WazirX's rate-limit error (HTTP 429 / code 2136 "Too many api request").

        Matches the structured status and code, not digits anywhere in the message: an order id,
        amount or timestamp containing "429" must not be mistaken for a rate limit.
        """
        if isinstance(exception, WazirxAPIError):
            return exception.status == 429 or exception.code == 2136
        text = str(exception)
        return bool(
            re.search(r"HTTP status is 429\b", text)
            or re.search(r'"code"\s*:\s*2136\b', text)
            or "too many api request" in text.lower()
        )

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        return "Order does not exist" in str(status_update_exception)

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        return "Order does not exist" in str(cancelation_exception)

    def _is_user_stream_initialized(self):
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
        is_auth_required: bool = False,
        auth: Optional[WazirxAuth] = None,
        params_in_query: bool = False,
    ) -> Dict[str, Any]:
        """
        Make an authenticated or unauthenticated request to the WazirX API.

        :param auth: authenticator to sign the request with; defaults to the connector's own
            credentials. Pass the master authenticator for sub-account/master transfers.
        :param params_in_query: when True, signed params are sent in the URL query string instead
            of the request body. WazirX validates the signature against the query string exactly as
            received, so the URL must be sent verbatim (``encoded=True``) to keep percent-encoded
            values such as ``%2B`` (a ``+`` in a sub-account email) intact. Required for the
            sub-account fund-transfer endpoint, which rejects body-form params with
            "Signature is incorrect" (code 2005).
        """
        params = params or {}
        if is_auth_required and auth is None and not params_in_query:
            # Everything signed with the trading keys goes through the key pool. Wallet transfers
            # sign with the master account, or need the params in the query string, below.
            return await self._signed_request(method=method.upper(), path=path, params=params)

        url = f"{CONSTANTS.REST_URL}{path}"
        async with aiohttp.ClientSession() as session:
            if is_auth_required:
                auth: WazirxAuth = auth or self._auth
                _, query_string = await auth.add_auth_params(params)
                headers = auth.get_headers()
                method_upper = method.upper()

                # GET always carries params in the (verbatim-encoded) query string.
                if method_upper == "GET" or params_in_query:
                    signed_url = URL(f"{url}?{query_string}", encoded=True)
                    if method_upper == "GET":
                        request_ctx = session.get(signed_url, headers=headers)
                    elif method_upper == "POST":
                        request_ctx = session.post(signed_url, headers=headers)
                    elif method_upper == "DELETE":
                        request_ctx = session.delete(signed_url, headers=headers)
                    else:
                        raise ValueError(f"Unsupported HTTP method: {method}")
                    async with request_ctx as response:
                        return await self._handle_response(response, method, url)
                elif method_upper == "POST":
                    async with session.post(url, data=query_string, headers=headers) as response:
                        return await self._handle_response(response, method, url)
                elif method_upper == "DELETE":
                    async with session.delete(url, data=query_string, headers=headers) as response:
                        return await self._handle_response(response, method, url)
                else:
                    raise ValueError(f"Unsupported HTTP method: {method}")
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
            try:
                code = json.loads(error_text).get("code")
                code = int(code) if code is not None else None
            except (ValueError, TypeError, AttributeError):
                code = None
            raise WazirxAPIError(
                f"Error executing request {method} {url}. HTTP status is {response.status}. Error: {error_text}",
                status=response.status,
                code=code,
            )
        return await response.json()

    # ------------------------------------------------------------------
    # Wallet transfer support
    # ------------------------------------------------------------------
    @property
    def _master_authenticator(self) -> WazirxAuth:
        if self._master_auth is None:
            self._master_auth = WazirxAuth(
                api_key=self._master_api_key,
                secret_key=self._master_api_secret,
                time_provider=self._time_synchronizer,
            )
        return self._master_auth

    def _verify_master_credentials(self) -> None:
        if not self._master_api_key or not self._master_api_secret:
            raise ValueError(
                "WazirX master account API key and secret are required for sub-account to master "
                "transfers. Configure wazirx_master_api_key and wazirx_master_api_secret."
            )

    async def _resolve_internal_transfer_accounts(self, transfer: WalletTransfer) -> None:
        """
        WazirX identifies accounts by email. The sub-account email always comes from the caller;
        the master side defaults to the configured ``wazirx_master_email``.
        """
        if transfer.transfer_type == TransferType.MASTER_TO_SUB:
            # The sub-account email is the destination; the master side defaults from config.
            transfer.source = transfer.source or self._master_email
            missing_side = "from_account" if not transfer.source else None
        else:
            # SUB_TO_MASTER: the sub-account email is the source; master side defaults from config.
            transfer.destination = transfer.destination or self._master_email
            missing_side = "to_account" if not transfer.destination else None
        if missing_side:
            raise ValueError(
                f"A WazirX master account email is required (set wazirx_master_email or pass "
                f"{missing_side}) for {transfer.transfer_type.value} transfers."
            )

    async def _place_internal_transfer(self, transfer: WalletTransfer, **kwargs) -> TransferUpdate:
        """
        Transfer funds between the master account and a sub-account (either direction) using the
        master account API key. Only moves between the master and its own sub-accounts are allowed
        (sub->sub is rejected). Accounts are resolved beforehand by
        :meth:`_resolve_internal_transfer_accounts`.
        """
        params = {
            "currency": transfer.asset.lower(),
            "amount": f"{transfer.amount:f}",
            "fromEmail": transfer.source,
            "toEmail": transfer.destination,
        }
        transfer.request_sent = True
        resp = await self._wazirx_request(
            method="POST",
            path=CONSTANTS.SUB_ACCOUNT_FUND_TRANSFER_PATH_URL,
            params=params,
            is_auth_required=True,
            auth=self._master_authenticator,
            params_in_query=True,
        )

        # Require a positive confirmation: "success", or (if WazirX omits the status) a txnId. An
        # explicit other status is a refusal; a body with neither cannot be read either way.
        body = resp if isinstance(resp, dict) else {}
        status = str(body.get("status", "")).strip().lower()
        txn_id = body.get("txnId")
        if status and status != "success":
            raise TransferRejectedError(f"WazirX rejected the transfer: {resp}")
        if status != "success" and txn_id is None:
            raise TransferOutcomeUnknownError(
                f"WazirX returned neither a success status nor a txnId for the transfer: {resp}"
            )

        return TransferUpdate(
            client_transfer_id=transfer.client_transfer_id,
            new_state=TransferState.COMPLETED,
            update_timestamp=self.current_timestamp,
            exchange_transfer_id=str(txn_id) if txn_id is not None else None,
        )

    async def get_sub_account_transfer_history(self, **query_params: Any) -> Any:
        """
        Fetch the sub-account fund-transfer history from WazirX. Requires master credentials.

        Any WazirX-supported filters (e.g. ``limit``) can be passed as keyword arguments; the
        ``timestamp``/``recvWindow``/``signature`` params are added automatically by the
        authenticator. Returns the raw response (a list of transfer records).
        """
        self._verify_master_credentials()
        return await self._wazirx_request(
            method="GET",
            path=CONSTANTS.SUB_ACCOUNT_FUND_TRANSFER_HISTORY_PATH_URL,
            params=dict(query_params),
            is_auth_required=True,
            auth=self._master_authenticator,
        )

    # ------------------------------------------------------------------
    # External transfers (crypto leaves / enters the exchange)
    #
    # These use the account's OWN credentials (not the master key) and are a separate category
    # from the sub-account/master transfers above: they settle on-chain, so they are reported as
    # SUBMITTED and confirmed later via the withdraw-history poll.
    # ------------------------------------------------------------------
    async def get_coins_info(self) -> Any:
        """GET /sapi/v1/coins - deposit/withdraw metadata per coin, including ``networkList``."""
        return await self._wazirx_request(
            method="GET", path=CONSTANTS.COINS_PATH_URL, is_auth_required=True,
        )

    async def get_address_book(self, coin: str, **query_params: Any) -> Any:
        """
        GET /sapi/v1/crypto/withdraw/address-book - the whitelisted withdrawal destinations.

        Returned addresses are MASKED (e.g. ``tb1p5cyxnu*****mvzv``), so entries are selected by
        ``id`` or ``name`` rather than by matching a full address.
        """
        params = {"coin": coin.lower(), **query_params}
        return await self._wazirx_request(
            method="GET", path=CONSTANTS.CRYPTO_WITHDRAW_ADDRESS_BOOK_PATH_URL,
            params=params, is_auth_required=True,
        )

    async def get_withdraw_history(self, **query_params: Any) -> Any:
        """GET /sapi/v1/crypto/withdraws - withdrawal records (filterable by ``withdrawOrderId``)."""
        return await self._wazirx_request(
            method="GET", path=CONSTANTS.CRYPTO_WITHDRAWS_PATH_URL,
            params=dict(query_params), is_auth_required=True,
        )

    async def _request_deposit_address(self, asset: str, network: Optional[str] = None) -> Dict[str, Any]:
        """GET /sapi/v1/crypto/deposits/address - the address to deposit ``asset`` INTO WazirX."""
        if not network:
            raise ValueError("WazirX requires a network to look up a deposit address (e.g. 'matic').")
        return await self._wazirx_request(
            method="GET", path=CONSTANTS.CRYPTO_DEPOSITS_ADDRESS_PATH_URL,
            params={"coin": asset.lower(), "network": network}, is_auth_required=True,
        )

    async def _resolve_address_book_entry(self, coin: str, address_book_id: str) -> Dict[str, Any]:
        """
        Find the Address Book entry matching ``address_book_id`` and verify it is currently
        withdrawable.

        The numeric ``id`` is unique and wins. A ``name`` is user-chosen and may be shared by
        several entries (e.g. one per network), so a name that matches more than one entry is
        refused rather than silently picking the first.
        """
        entries = await self.get_address_book(coin)
        if isinstance(entries, dict):
            entries = entries.get("rows") or entries.get("data") or []
        entries = [entry for entry in entries if isinstance(entry, dict)]

        def describe(entry: Dict[str, Any]) -> str:
            return f"{entry.get('id')}:{entry.get('name')!r}[{(entry.get('networkObj') or {}).get('network')}]"

        wanted = str(address_book_id).strip().lower()
        matches = [entry for entry in entries if str(entry.get("id", "")).strip().lower() == wanted]
        if not matches:
            matches = [entry for entry in entries if str(entry.get("name", "")).strip().lower() == wanted]
        if len(matches) > 1:
            raise ValueError(
                f"{len(matches)} WazirX address-book entries for {coin.upper()} are named "
                f"{address_book_id!r}: {[describe(entry) for entry in matches]}. Pass the numeric id instead."
            )
        match = matches[0] if matches else None
        if match is None:
            raise ValueError(
                f"No WazirX address-book entry for {coin.upper()} matching {address_book_id!r}. "
                f"Whitelist it in the WazirX app first. Available: {[describe(e) for e in entries] or 'none'}"
            )
        if match.get("disabled") is True:
            raise ValueError(
                f"WazirX address-book entry {match.get('id')} ({match.get('name')!r}) is disabled."
            )
        if match.get("isWithdrawAllowed") is False:
            raise ValueError(
                f"WazirX address-book entry {match.get('id')} ({match.get('name')!r}) is not yet "
                f"withdrawable (isWithdrawAllowed=false, withdrawAllowedAfter="
                f"{match.get('withdrawAllowedAfter')})."
            )
        return match

    async def _get_coin_record(self, coin: str) -> Optional[Dict[str, Any]]:
        """
        Find the /sapi/v1/coins record for ``coin``.

        Verified live: the response is a flat list and each record keys the asset as ``currency``
        (NOT ``coin``, which the docs' sample implies). One fetch feeds the consent string, the
        enablement flags and the amount limits — /sapi/v1/coins is rate limited (~5/min), so
        callers should reuse the record rather than re-fetching.
        """
        coins = await self.get_coins_info()
        records = coins if isinstance(coins, list) else [coins]
        wanted = coin.lower()
        for record in records:
            if not isinstance(record, dict):
                continue
            if any(str(record.get(key, "")).lower() == wanted for key in ("currency", "coin", "symbol")):
                return record
        return None

    @staticmethod
    def _consent_message(network_entry: Dict[str, Any]) -> str:
        """
        Extract the mandatory ``withdrawConsent`` string.

        Verified live as ``{"helpUrl": ..., "message": "I confirm that this withdrawal ..."}``;
        a plain string is also accepted defensively.
        """
        consent = network_entry.get("withdrawConsent")
        if isinstance(consent, dict):
            return str(consent.get("message") or "")
        return str(consent or "")

    async def _resolve_withdraw_network(self, coin: str, network: Optional[str] = None) -> Dict[str, Any]:
        """
        Pick the ``networkList`` entry to withdraw over, and verify WazirX will actually accept it.

        Withdrawals are gated at two levels — the coin (``withdrawDetails.disabled``) and the
        network (``withdrawEnable``). Both were observed disabled ("Crypto withdrawals are disabled
        for maintenance"), so fail fast with the exchange's own wording rather than submitting a
        request that cannot succeed.
        """
        record = await self._get_coin_record(coin)
        if record is None:
            raise ValueError(f"WazirX does not list coin {coin.upper()}.")

        details = record.get("withdrawDetails") or {}
        if details.get("disabled"):
            message = (details.get("disabledMessage") or {}).get("description") \
                or "Crypto withdrawals are disabled"
            raise ValueError(f"WazirX: {message} (coin {coin.upper()}).")

        networks = [n for n in (record.get("networkList") or []) if isinstance(n, dict)]
        if not networks:
            raise ValueError(f"WazirX lists no withdrawal networks for {coin.upper()}.")

        if network:
            entry = next(
                (n for n in networks if str(n.get("network", "")).lower() == network.lower()), None
            )
            if entry is None:
                raise ValueError(
                    f"Unknown WazirX network {network!r} for {coin.upper()}. "
                    f"Available: {[n.get('network') for n in networks]}"
                )
        else:
            entry = next((n for n in networks if n.get("isDefault")), networks[0])

        if entry.get("withdrawEnable") is False:
            description = (entry.get("withdrawDesc") or {}).get("description") \
                or "withdrawals are disabled on this network"
            raise ValueError(
                f"WazirX network {entry.get('network')!r} ({entry.get('name')}) "
                f"for {coin.upper()}: {description}"
            )
        return entry

    @staticmethod
    def _validate_withdraw_amount(amount: Decimal, network_entry: Dict[str, Any], coin: str) -> None:
        """Enforce the network's published min/max before submitting."""
        minimum = network_entry.get("minWithdrawAmount")
        maximum = network_entry.get("maxWithdrawAmount")
        network = network_entry.get("network")
        if minimum not in (None, "") and amount < Decimal(str(minimum)):
            raise ValueError(
                f"WazirX minimum withdrawal for {coin.upper()} on {network} is {minimum} "
                f"(requested {amount})."
            )
        if maximum not in (None, "") and amount > Decimal(str(maximum)):
            raise ValueError(
                f"WazirX maximum withdrawal for {coin.upper()} on {network} is {maximum} "
                f"(requested {amount})."
            )

    async def _place_withdrawal(self, transfer: WalletTransfer, **kwargs) -> TransferUpdate:
        """
        POST /sapi/v1/crypto/withdraw - withdraw to a whitelisted Address Book destination.

        Returns SUBMITTED (not COMPLETED): the withdrawal is only accepted here, and is confirmed
        later by ``_request_transfer_status`` polling the withdraw history.
        """
        coin = transfer.asset.lower()
        entry = await self._resolve_address_book_entry(coin, transfer.address_book_id)
        # Record what we actually resolved so the tracked transfer is self-describing.
        transfer.address_book_id = str(entry.get("id"))
        transfer.address = transfer.address or entry.get("address")

        # An address-book entry is bound to ONE network (`networkObj`), e.g. a TRC20 address can
        # only be paid over `trx`. Take the network from the entry rather than guessing a default,
        # and refuse a caller-supplied network that contradicts it — sending an ERC20 withdrawal to
        # a Tron address would lose the funds.
        entry_network = (entry.get("networkObj") or {}).get("network")
        if entry_network:
            if transfer.network and transfer.network.lower() != str(entry_network).lower():
                raise ValueError(
                    f"WazirX address-book entry {entry.get('id')} ({entry.get('name')!r}) is bound to "
                    f"network {entry_network!r}, but {transfer.network!r} was requested."
                )
            transfer.network = str(entry_network)

        # One /sapi/v1/coins fetch drives enablement, the consent string and the amount limits.
        network_entry = await self._resolve_withdraw_network(coin, transfer.network)
        transfer.network = transfer.network or network_entry.get("network")
        self._validate_withdraw_amount(transfer.amount, network_entry, coin)

        consent = kwargs.get("withdraw_consent") or self._consent_message(network_entry)
        if not consent:
            raise ValueError(
                f"WazirX did not return a withdrawConsent message for {coin.upper()} on "
                f"{network_entry.get('network')}; refusing to submit without it."
            )
        params = {
            "coin": coin,
            "addressBookId": entry.get("id"),
            "amount": f"{transfer.amount:f}",
            "withdrawConsent": consent,
            "extra": kwargs.get("extra", "hummingbot wallet transfer"),
            "withdrawOrderId": transfer.client_transfer_id,
        }
        transfer.request_sent = True
        resp = await self._wazirx_request(
            method="POST",
            path=CONSTANTS.CRYPTO_WITHDRAW_PATH_URL,
            params=params,
            is_auth_required=True,
            params_in_query=True,
        )

        # A 2xx without the withdrawal id cannot be read as accepted OR refused (refusals arrive as
        # non-2xx). It may still have been queued, so report it as unknown, not failed.
        withdraw_id = resp.get("id") if isinstance(resp, dict) else None
        if withdraw_id is None:
            raise TransferOutcomeUnknownError(
                f"WazirX did not return a withdrawal id: {resp}. Check the withdraw history for "
                f"withdrawOrderId={transfer.client_transfer_id} before retrying."
            )

        return TransferUpdate(
            client_transfer_id=transfer.client_transfer_id,
            new_state=TransferState.SUBMITTED,
            update_timestamp=self.current_timestamp,
            exchange_transfer_id=str(withdraw_id),
        )

    async def _request_transfer_status(self, transfer: WalletTransfer) -> TransferUpdate:
        """
        Poll the withdraw history for this withdrawal and map its status.

        WazirX documents ``status`` as an INT naming Success/Failed/Pending/Cancelled without
        publishing the numeric mapping, so both the numeric and string forms are matched and
        anything unrecognised is treated as still pending.

        The withdraw-history endpoint is aggressively rate limited (429 / code 2136) and
        ``_wazirx_request`` bypasses the throttler, so a rate-limit hit is treated as a transient
        "still pending" rather than an error — the loop simply retries on the next (spaced) tick.
        """
        try:
            history = await self.get_withdraw_history(withdrawOrderId=transfer.client_transfer_id)
        except IOError as exception:
            if self._is_rate_limited(exception):
                return TransferUpdate(
                    client_transfer_id=transfer.client_transfer_id,
                    new_state=TransferState.SUBMITTED,
                    update_timestamp=self.current_timestamp,
                )
            raise
        rows = history if isinstance(history, list) else (history or {}).get("rows", [])
        record = next(
            (r for r in rows if isinstance(r, dict)
             and str(r.get("withdrawOrderId", "")) == transfer.client_transfer_id),
            None,
        )
        if record is None:
            # Not visible yet - stay SUBMITTED; the polling loop will retry until it times out.
            return TransferUpdate(
                client_transfer_id=transfer.client_transfer_id,
                new_state=TransferState.SUBMITTED,
                update_timestamp=self.current_timestamp,
            )

        status = str(record.get("status", "")).strip().lower()
        # Verified live: the field is `txid` (lowercase). The docs' sample showed `txId`; accept both.
        tx_hash = record.get("txid") or record.get("txId") or record.get("txHash")
        if status in CONSTANTS.WITHDRAW_STATUS_SUCCESS:
            new_state = TransferState.COMPLETED
        elif status in CONSTANTS.WITHDRAW_STATUS_FAILED:
            new_state = TransferState.FAILED
        else:
            new_state = TransferState.SUBMITTED

        return TransferUpdate(
            client_transfer_id=transfer.client_transfer_id,
            new_state=new_state,
            update_timestamp=self.current_timestamp,
            exchange_transfer_id=str(record.get("id")) if record.get("id") else None,
            tx_hash=tx_hash,
            misc_updates=(
                {"error_message": record.get("failureInfo"), "error_type": "WithdrawalFailed"}
                if new_state is TransferState.FAILED else None
            ),
        )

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

    async def _user_stream_event_listener(self):
        # WazirX account-WS messages are shaped {"data": {...}, "stream": "<name>"}.
        # Routing is on the "stream" field (NOT "event", which only appears on
        # subscribe acks / pongs / errors). Field codes below come from
        # https://docs.wazirx.com user-data-stream payloads.
        async for event_message in self._iter_user_event_queue():
            try:
                stream = event_message.get("stream")
                data = event_message.get("data", {}) or {}

                if stream == "outboundAccountPosition":
                    # data.B = [{"a": asset, "b": free, "l": locked}, ...]
                    for bal in data.get("B", []):
                        asset = str(bal.get("a", "")).upper()
                        if not asset:
                            continue
                        # `or "0"`: an explicit JSON null would make Decimal(str(None))
                        # raise InvalidOperation, which the broad except below turns
                        # into a dropped message plus a 5s stall.
                        free_balance = Decimal(str(bal.get("b") or "0"))
                        locked_balance = Decimal(str(bal.get("l") or "0"))
                        self._account_available_balances[asset] = free_balance
                        self._account_balances[asset] = free_balance + locked_balance

                elif stream == "orderUpdate":
                    # i=orderId, c=clientOrderId, X=state, E=event time, O=updated time
                    client_order_id = data.get("c")
                    exchange_order_id = str(data.get("i", ""))
                    tracked_order = self._order_tracker.all_updatable_orders.get(client_order_id)
                    if tracked_order is None and exchange_order_id:
                        # The tracker keeps this map pre-indexed by exchange order id.
                        tracked_order = (
                            self._order_tracker.all_updatable_orders_by_exchange_order_id
                            .get(exchange_order_id))
                    if tracked_order is not None:
                        new_state = CONSTANTS.ORDER_STATE.get(
                            data.get("X"), tracked_order.current_state)

                        # orderUpdate and ownTrade are INDEPENDENT streams with no
                        # delivery-order guarantee. If a terminal `done` is processed
                        # first, ClientOrderTracker fires the completion event built
                        # from executed_amount_base == 0 and stops tracking; the
                        # ownTrade that follows still lands, but the strategy has
                        # already consumed a zero-size completion. Synthesize the
                        # outstanding fill from the frame's own cumulative `z` first,
                        # the same ordering the CoinSwitch branch uses. The trade-id
                        # dedup makes this a no-op when ownTrade already arrived.
                        if new_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
                            self._record_outstanding_fill(tracked_order, data, exchange_order_id)

                        order_update = OrderUpdate(
                            trading_pair=tracked_order.trading_pair,
                            update_timestamp=float(data.get("E") or data.get("O") or 0) / 1000,
                            new_state=new_state,
                            client_order_id=tracked_order.client_order_id,
                            exchange_order_id=exchange_order_id or tracked_order.exchange_order_id,
                        )
                        self._order_tracker.process_order_update(order_update=order_update)

                elif stream == "ownTrade":
                    # t=tradeId, o=orderId, c=clientOrderId, p=price, q=qty,
                    # w=funds(quote), f=fee, U=fee currency, E=event time
                    client_order_id = data.get("c")
                    exchange_order_id = str(data.get("o", ""))
                    tracked_order = self._order_tracker.all_fillable_orders.get(client_order_id)
                    if tracked_order is None and exchange_order_id:
                        tracked_order = (
                            self._order_tracker.all_fillable_orders_by_exchange_order_id
                            .get(exchange_order_id))
                    if tracked_order is not None:
                        fee_token = str(data.get("U") or "").upper()
                        fee = TradeFeeBase.new_spot_fee(
                            fee_schema=self.trade_fee_schema(),
                            trade_type=tracked_order.trade_type,
                            percent_token=fee_token,
                            flat_fees=[TokenAmount(
                                amount=Decimal(str(data.get("f") or "0")),
                                token=fee_token,
                            )],
                        )
                        trade_update = TradeUpdate(
                            trade_id=str(data.get("t", "")),
                            client_order_id=tracked_order.client_order_id,
                            exchange_order_id=exchange_order_id or tracked_order.exchange_order_id,
                            trading_pair=tracked_order.trading_pair,
                            fee=fee,
                            fill_base_amount=Decimal(str(data.get("q") or "0")),
                            fill_quote_amount=Decimal(str(data.get("w") or "0")),
                            fill_price=Decimal(str(data.get("p") or "0")),
                            fill_timestamp=float(data.get("E") or 0) / 1000,
                        )
                        self._order_tracker.process_trade_update(trade_update)

                else:
                    continue

            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error("Unexpected error in user stream listener loop.", exc_info=True)
                await self._sleep(5.0)

    def _create_order_tracker(self) -> ClientOrderTracker:
        return WazirxOrderTracker(connector=self, synthesized_fill_order_ids=self._synthesized_fill_order_ids)

    def _record_outstanding_fill(self, tracked_order: InFlightOrder, data: Dict[str, Any],
                                 exchange_order_id: str) -> None:
        """
        Synthesize the not-yet-recorded portion of a terminal ``orderUpdate``.

        ``z`` is the cumulative executed base quantity on the frame. If it exceeds
        what the tracker has applied, the matching ``ownTrade`` has not arrived yet —
        and once the terminal state is processed the completion event is already
        emitted, so waiting for it is too late. ``z`` on a terminal frame is the
        order's final executed amount, so this completes the order: its id goes into
        ``_synthesized_fill_order_ids``, and ``WazirxOrderTracker`` drops its real
        trades (``ownTrade`` and REST, keyed on the venue's ``t``) from then on
        instead of counting the same execution a second time.
        """
        filled_total = Decimal(str(data.get("z") or "0"))
        delta = filled_total - tracked_order.executed_amount_base
        if delta <= Decimal("0"):
            return  # ownTrade already delivered everything — nothing outstanding

        avg_price = self._terminal_average_price(tracked_order, data)
        fee_pct = self.estimate_fee_pct(tracked_order.order_type is OrderType.LIMIT_MAKER)
        fee = TradeFeeBase.new_spot_fee(
            fee_schema=self.trade_fee_schema(),
            trade_type=tracked_order.trade_type,
            percent=fee_pct,
            percent_token=tracked_order.quote_asset,
        )
        self.logger().debug(
            f"WazirX terminal orderUpdate for {exchange_order_id} reports cumulative "
            f"filled {filled_total} but only {tracked_order.executed_amount_base} is "
            f"recorded; synthesizing the {delta} difference before the state change."
        )
        self._order_tracker.process_trade_update(TradeUpdate(
            trade_id=f"{exchange_order_id}-{filled_total}",
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=exchange_order_id or str(tracked_order.exchange_order_id),
            trading_pair=tracked_order.trading_pair,
            fee=fee,
            fill_base_amount=delta,
            fill_quote_amount=delta * avg_price,
            fill_price=avg_price,
            fill_timestamp=float(data.get("E") or data.get("O") or 0) / 1000,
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
        limit = Decimal(str(data.get("p") or "0"))
        if limit <= Decimal("0"):
            limit = tracked_order.price
        average = Decimal(str(data.get("v") or "0"))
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

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        trade_updates: List[TradeUpdate] = []

        if order.current_state in [OrderState.FAILED, OrderState.CANCELED]:
            return trade_updates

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
                    # WazirX sends the fee currency in lower case ("inr"). Hummingbot compares
                    # tokens exactly, so "inr" is a currency it cannot price: every fee lookup then
                    # asks the rate oracle for inr-INR and logs an error.
                    fee_token = str(trade.get("feeCurrency", trade.get("commissionAsset", ""))).upper()
                    fee = TradeFeeBase.new_spot_fee(
                        fee_schema=self.trade_fee_schema(),
                        trade_type=order.trade_type,
                        percent_token=fee_token,
                        flat_fees=[
                            TokenAmount(
                                amount=Decimal(trade.get("fee", trade.get("commission", "0"))),
                                token=fee_token,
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

        new_state = CONSTANTS.ORDER_STATE.get(resp.get("status"), OrderState.OPEN)
        order_update = OrderUpdate(
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=str(resp.get("id", resp.get("orderId", ""))),
            trading_pair=tracked_order.trading_pair,
            update_timestamp=resp.get("updatedTime", resp.get("updateTime", 0)) / 1000,
            new_state=new_state,
        )
        return order_update

    async def _update_balances(self):
        try:
            resp = await self._wazirx_request(
                method="GET",
                path=CONSTANTS.USER_BALANCES_PATH_URL,
                is_auth_required=True
            )

            if isinstance(resp, list):
                balances = resp
            else:
                balances = resp.get("balances", [])

            for balance_entry in balances:
                asset_name = balance_entry.get("asset", "").upper()
                free_balance = Decimal(balance_entry.get("free", "0"))
                total_balance = Decimal(balance_entry.get("free", "0")) + Decimal(balance_entry.get("locked", "0"))
                self._account_available_balances[asset_name] = free_balance
                self._account_balances[asset_name] = total_balance
        except Exception as e:
            self.logger().warning(f"Error updating balances (will retry): {e}")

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
        result = {}

        for trading_pair in trading_pairs:
            try:
                symbol = trading_pair.replace("-", "").lower()
                url = f"{CONSTANTS.REST_URL}{CONSTANTS.TICKER_24HR_PATH_URL}"
                params = {"symbol": symbol}

                ra = await self._web_assistants_factory.get_rest_assistant()
                resp = await ra.execute_request(url=url, method=RESTMethod.GET, params=params, throttler_limit_id=CONSTANTS.TICKERS_PATH_URL)

                if isinstance(resp, dict):
                    last_price = float(resp.get("lastPrice", "0"))
                    result[trading_pair] = last_price

            except Exception as e:
                self.logger().error(f"Error fetching last traded price for {trading_pair}: {e}")
                result[trading_pair] = 0.0

        return result
