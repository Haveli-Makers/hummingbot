import asyncio
import logging
import re
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from bidict import bidict

from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.exchange.csx import csx_constants as CONSTANTS, csx_utils, csx_web_utils as web_utils
from hummingbot.connector.exchange.csx.csx_api_order_book_data_source import CsxAPIOrderBookDataSource
from hummingbot.connector.exchange.csx.csx_api_user_stream_data_source import CsxAPIUserStreamDataSource
from hummingbot.connector.exchange.csx.csx_auth import CsxAuth
from hummingbot.connector.exchange.csx.csx_utils import unwrap_data
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.connector.utils import combine_to_hb_trading_pair
from hummingbot.connector.wallet_transfer.wallet_transfer_data_types import (
    TransferOutcomeUnknownError,
    TransferState,
    TransferType,
    TransferUpdate,
    WalletTransfer,
)
from hummingbot.connector.wallet_transfer.wallet_transfer_executor import WalletTransferExecutorMixin
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate, TradeUpdate
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.trade_fee import DeductedFromReturnsTradeFee, TradeFeeBase
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory

_logger = logging.getLogger(__name__)

# CSX's success messages, anchored at the start so "Transfer unsuccessful" or "Withdrawal could not
# be processed" never read as success. Both answer with HTTP 200 and only a message.
_TRANSFER_SUCCESS_PATTERN = re.compile(r"\s*transferred funds successfully\b", re.IGNORECASE)
_WITHDRAWAL_SUCCESS_PATTERN = re.compile(r"\s*withdrawal request processed successfully\b", re.IGNORECASE)


def _resolve_proxy_url(explicit: str = "") -> str:
    """
    Resolve the proxy URL for a CSX connector instance.

    CSX enforces IP whitelisting on EVERY endpoint — including public ones like
    the ticker — so every CsxExchange instance needs the proxy or it gets HTTP
    403. Some hummingbot components (rate oracle, volume oracle, trading-pair
    fetcher) build throwaway connectors WITHOUT passing the proxy, so we resolve
    it centrally here.

    Precedence:
      1. explicit value (the CLI `connect csx` config, passed to __init__)
      2. CSX_PROXY_URL environment variable (handy for scripts / tests)
      3. the saved CSX connector config via Security (so the oracle sources and
         trading-pair fetcher pick up the same proxy you configured in the CLI)
    """
    if explicit:
        return explicit

    import os
    env_proxy = os.environ.get("CSX_PROXY_URL", "")
    if env_proxy:
        return env_proxy

    # Lazy, defensive lookup of the saved connector config. Returns "" if the
    # config does not exist or the keystore has not been decrypted yet.
    try:
        from hummingbot.client.config.security import Security
        keys = Security.api_keys("csx") or {}
        return keys.get("csx_proxy_url", "") or ""
    except Exception:
        return ""


def _extract_instruments_list(response: Any) -> list:
    """
    Navigate the CSX instruments response to a flat list of instrument objects.

    Actual API shape:
        {"data": {"instruments": [{"instrument": "BTC/INR", "basePrecision": "0.001", ...}, ...]}}

    Also handles simpler shapes returned by tests / other callers:
        ["BTC/INR", ...]          plain list of strings
        [{"symbol": "BTC/INR"}]   plain list of dicts
        {"instruments": [...]}    dict with top-level key
    """
    if isinstance(response, list):
        return response
    if not isinstance(response, dict):
        return []

    # Unwrap the outer "data" key if present
    data = response.get("data", response)

    if isinstance(data, dict):
        # {"instruments": [...]} — typical CSX shape inside "data"
        if "instruments" in data:
            return data["instruments"]
        # Unexpected: dict of symbol → object  {"BTC/INR": {...}}
        return list(data.keys())

    if isinstance(data, list):
        return data

    return []


class CsxExchange(WalletTransferExecutorMixin, ExchangePyBase):
    UPDATE_ORDER_STATUS_MIN_INTERVAL = 10.0
    web_utils = web_utils

    # Wallet-transfer capabilities (see WalletTransferExecutorMixin). CSX moves funds between the
    # master account and its broker (sub) accounts via /api/v1/master/me/transferFunds, either way.
    supports_sub_to_master_transfer = True
    supports_master_to_sub_transfer = True
    # The connector's own (primary) profile exposes brokerID (the sub) and parentID (the master),
    # so both transfer sides can be resolved from the configured credentials — no need to prompt.
    requires_explicit_sub_account = False
    # External transfers: CSX withdraws to a RAW address (POST /api/v1/me/withdrawal), so no
    # Address Book / whitelist id is needed. It has NO withdrawal-status endpoint, so an accepted
    # request is the terminal state.
    supports_withdrawal = True
    # The only API source of a deposit address is the profile's `walletAddress`, and CSX populates
    # it with placeholders (verified live: only "btc" -> "NOTAVAILABLE123" on every account), so the
    # lookup exists but will normally raise. Deposit addresses must come from the CSX app/website.
    supports_deposit_address = True

    def __init__(
        self,
        csx_api_key: str,
        csx_api_secret: str,
        csx_master_api_key: Optional[str] = None,
        csx_master_api_secret: Optional[str] = None,
        balance_asset_limit: Optional[Dict[str, Dict[str, Decimal]]] = None,
        rate_limits_share_pct: Decimal = Decimal("100"),
        trading_pairs: Optional[List[str]] = None,
        trading_required: bool = True,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
        csx_proxy_url: str = "",
    ):
        self.api_key = csx_api_key
        self.secret_key = csx_api_secret
        self._master_api_key = csx_master_api_key or None
        self._master_api_secret = csx_master_api_secret or None
        self._master_broker_id: Optional[str] = None
        self._own_broker_id: Optional[str] = None  # this (primary/sub) account's brokerID
        self._master_web_assistants_factory: Optional[WebAssistantsFactory] = None
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs
        # Resolve the proxy from the explicit arg, env var, or saved config so
        # oracle/trading-pair-fetcher instances (which don't pass one) still
        # route through the whitelisted IP. CSX 403s without it on all endpoints.
        self._proxy_url = _resolve_proxy_url(csx_proxy_url or "")
        self._last_trades_poll_timestamp = 1.0
        self._username: Optional[str] = None  # cached from GET /api/v1/me/ for order placement
        # Built once and cached: rebuilding hex-decodes the secret and reconstructs
        # the Ed25519 signing key on every access otherwise.
        self._authenticator: Optional[CsxAuth] = None
        # Short-lived cache of the raw GET /orders/{id} payload, keyed by exchange
        # order id, so the fills pass and the state pass of one status cycle can
        # share a single request instead of issuing 2N per cycle.
        self._order_status_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        super().__init__(balance_asset_limit, rate_limits_share_pct)

    # ── Static helpers ─────────────────────────────────────────────────────────

    @staticmethod
    def csx_order_type(order_type: OrderType) -> str:
        return CONSTANTS.ORDER_TYPE_LIMIT

    @staticmethod
    def to_hb_order_type(csx_type: str) -> OrderType:
        return OrderType.LIMIT

    # ── Properties ─────────────────────────────────────────────────────────────

    @property
    def authenticator(self) -> CsxAuth:
        # Built once and cached. ExchangePyBase reads this during __init__ and it
        # may be accessed repeatedly afterwards; rebuilding each time re-decodes
        # the secret and reconstructs the Ed25519 signing key needlessly.
        if self._authenticator is None:
            self._authenticator = CsxAuth(
                api_key=self.api_key,
                secret_key=self.secret_key,
                time_provider=self._time_synchronizer,
            )
        return self._authenticator

    @property
    def name(self) -> str:
        return "csx"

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
        return CONSTANTS.INSTRUMENTS_PATH_URL

    @property
    def trading_pairs_request_path(self):
        return CONSTANTS.INSTRUMENTS_PATH_URL

    @property
    def check_network_request_path(self):
        return CONSTANTS.HEALTH_PATH_URL

    @property
    def trading_pairs(self) -> List[str]:
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        return True

    @property
    def is_trading_required(self) -> bool:
        return self._trading_required

    def supported_order_types(self) -> List[OrderType]:
        return [OrderType.LIMIT, OrderType.LIMIT_MAKER]

    # ── Factory methods ────────────────────────────────────────────────────────

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        return web_utils.build_api_factory(
            throttler=self._throttler,
            time_synchronizer=self._time_synchronizer,
            domain=self._domain,
            auth=self._auth,
            proxy_url=self._proxy_url or None,
        )

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        return CsxAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,
            domain=self._domain,
            api_factory=self._web_assistants_factory,
        )

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        return CsxAPIUserStreamDataSource(
            auth=self._auth,
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
        )

    async def stop_network(self):
        await super().stop_network()
        # With a proxy configured, the web-assistants factory owns a dedicated,
        # per-connector aiohttp session (aiohttp-socks). Close it on shutdown so it
        # doesn't leak ("Unclosed client session"). The master-account factory used for
        # wallet transfers gets its own proxy session the same way, so close that too.
        # The default ConnectionsFactory is a shared singleton, so it is deliberately left alone.
        if self._proxy_url:
            for factory in (self._web_assistants_factory, self._master_web_assistants_factory):
                if factory is None:
                    continue
                try:
                    await factory.close()
                except Exception:
                    self.logger().debug("Error closing CSX proxy connections factory on stop_network.", exc_info=True)
            self._master_web_assistants_factory = None  # rebuilt on the next master request

    # ── Exception classification ───────────────────────────────────────────────

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception) -> bool:
        msg = str(request_exception).lower()
        return "timestamp" in msg or "future time" in msg or "stale request" in msg

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        msg = str(status_update_exception).lower()
        return "not found" in msg or "does not exist" in msg or "404" in msg

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        msg = str(cancelation_exception).lower()
        return "not found" in msg or "does not exist" in msg or "404" in msg

    # ── Trading pair initialisation ────────────────────────────────────────────

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info: Any):
        """
        Build the bidict from instrument strings returned by GET /api/v1/public/instrument.

        The endpoint may return:
          - a list of strings: ["BTC/INR", "ETH/INR", ...]
          - a list of dicts:   [{"symbol": "BTC/INR", ...}, ...]
          - a dict with a data key containing either of the above
        """
        mapping = bidict()
        try:
            instruments = _extract_instruments_list(exchange_info)

            for item in instruments:
                try:
                    if isinstance(item, str):
                        symbol = item
                    elif isinstance(item, dict):
                        symbol = item.get("symbol") or item.get("instrument") or item.get("name") or ""
                    else:
                        continue

                    symbol = symbol.strip()
                    if not symbol:
                        continue

                    if "/" in symbol:
                        base, quote = symbol.split("/", 1)
                    elif "-" in symbol:
                        base, quote = symbol.split("-", 1)
                    else:
                        continue

                    hb_pair = combine_to_hb_trading_pair(base=base.upper(), quote=quote.upper())
                    mapping[symbol] = hb_pair
                except Exception as exc:
                    self.logger().debug(f"Error parsing instrument '{item}': {exc}")

        except Exception as exc:
            self.logger().error(f"Error initialising trading pair symbols: {exc}")

        self._set_trading_pair_symbol_map(mapping)

    async def _make_trading_pairs_request(self) -> Any:
        return await self._api_get(
            path_url=CONSTANTS.INSTRUMENTS_PATH_URL,
            is_auth_required=False,
        )

    async def _make_trading_rules_request(self) -> Any:
        return await self._api_get(
            path_url=CONSTANTS.INSTRUMENTS_PATH_URL,
            is_auth_required=False,
        )

    async def _format_trading_rules(self, exchange_info: Any) -> List[TradingRule]:
        """
        Parse instrument info into TradingRule objects.

        If the endpoint only returns symbol strings (no precision data) sensible
        defaults are applied so the connector still starts up correctly.
        """
        trading_rules: List[TradingRule] = []
        try:
            instruments = _extract_instruments_list(exchange_info)

            for item in instruments:
                try:
                    if isinstance(item, str):
                        symbol = item
                        info: Dict[str, Any] = {}
                    elif isinstance(item, dict):
                        symbol = item.get("symbol") or item.get("instrument") or item.get("name") or ""
                        info = item
                    else:
                        continue

                    symbol = symbol.strip()
                    if not symbol:
                        continue

                    if "/" in symbol:
                        base, quote = symbol.split("/", 1)
                    elif "-" in symbol:
                        base, quote = symbol.split("-", 1)
                    else:
                        continue

                    trading_pair = f"{base.upper()}-{quote.upper()}"

                    # CSX instrument precision fields (confirmed live):
                    #   basePrecision  → base-asset quantity step  (e.g. "0.000001" BTC)
                    #   limitPrecision → LIMIT PRICE tick           (e.g. "1" → integer INR price)
                    #   quotePrecision → quote-amount precision     (e.g. "0.01" INR)
                    # Using quotePrecision as the price tick is WRONG and triggers
                    # "Limit Price Precision is not correct" — the tick is limitPrecision.
                    step = Decimal(str(
                        info.get("basePrecision") or info.get("stepSize")
                        or info.get("step_size") or "0.0001"))
                    tick = Decimal(str(
                        info.get("limitPrecision") or info.get("tickSize")
                        or info.get("tick_size") or "0.01"))
                    min_qty = step   # min order size == one base step
                    max_qty = Decimal(str(info.get("maxQuantity") or info.get("max_quantity") or "1000000"))
                    min_notional = Decimal(str(
                        info.get("minNotional") or info.get("min_notional") or "1"))

                    trading_rules.append(
                        TradingRule(
                            trading_pair=trading_pair,
                            min_order_size=min_qty,
                            max_order_size=max_qty,
                            min_price_increment=tick,
                            min_base_amount_increment=step,
                            min_notional_size=min_notional,
                        )
                    )
                except Exception as exc:
                    self.logger().debug(f"Error parsing trading rule for '{item}': {exc}")

        except Exception as exc:
            self.logger().error(f"Error formatting trading rules: {exc}")

        return trading_rules

    # ── Pricing ────────────────────────────────────────────────────────────────

    async def _get_last_traded_prices(self, trading_pairs: List[str]) -> Dict[str, float]:
        prices: Dict[str, float] = {}
        try:
            response = await self._api_get(
                path_url=CONSTANTS.TICKER_V2_PATH_URL,
                is_auth_required=False,
            )
            tickers = response if isinstance(response, list) else response.get("data", [])
            for ticker in tickers:
                # CSX returns PascalCase field names (Instrument, LastTradedPrice)
                instrument = (ticker.get("Instrument") or ticker.get("instrument")
                              or ticker.get("symbol") or "")
                hb_pair = instrument.replace("/", "-").upper()
                if hb_pair in trading_pairs:
                    raw = (ticker.get("LastTradedPrice") or ticker.get("lastTradedPrice")
                           or ticker.get("last") or 0)
                    prices[hb_pair] = float(raw)
        except Exception as exc:
            self.logger().error(f"Error fetching last traded prices: {exc}")
        return prices

    async def get_all_pairs_prices(self) -> List[Dict[str, Any]]:
        """Used by rate-oracle source."""
        response = await self._api_get(
            path_url=CONSTANTS.TICKER_V2_PATH_URL,
            is_auth_required=False,
        )
        return response if isinstance(response, list) else response.get("data", [])

    async def get_all_24h_volume_tickers(
        self, trading_pairs: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        """Used by volume-oracle source."""
        tickers = await self.get_all_pairs_prices()
        if not trading_pairs:
            return tickers
        requested = {tp.replace("-", "/").upper() for tp in trading_pairs}
        return [t for t in tickers
                if (t.get("Instrument") or t.get("instrument") or "").upper() in requested]

    async def get_order_book_snapshot(self, trading_pair: str) -> Dict[str, list]:
        """
        REST order-book snapshot for one pair as ``{"bids": [[price, qty], ...],
        "asks": [...]}``.

        Used by the rate-oracle source for *real* best bid/ask: the CSX ticker
        carries no top-of-book, so bid/ask must come from the depth endpoint.
        Reuses the order-book data source's depth parser so the response-shape
        handling lives in one place.
        """
        try:
            instrument = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        except KeyError:
            instrument = trading_pair.replace("-", "/")

        response = await self._api_get(
            path_url=CONSTANTS.DEPTH_V2_PATH_URL,
            params={"instrument": instrument},
            is_auth_required=False,
        )
        data = CsxAPIOrderBookDataSource._extract_depth_data(response)
        return {"bids": data["buy"], "asks": data["sell"]}

    # ── Account profile ────────────────────────────────────────────────────────

    async def _get_username(self) -> str:
        """
        Fetch and cache the account username from GET /api/v1/me/.

        CSX requires a `username` field in the create-order body; its value is
        the `userName` returned by the profile endpoint. Cached after the first
        successful lookup since it does not change for the lifetime of the keys.
        """
        if self._username:
            return self._username
        response = await self._api_get(
            path_url=CONSTANTS.PROFILE_PATH_URL,
            is_auth_required=True,
        )
        data = response.get("data", response) if isinstance(response, dict) else {}
        self._username = data.get("userName") or data.get("username") or ""
        if not self._username:
            self.logger().warning(
                f"Could not determine CSX username from profile response: {response}"
            )
        return self._username

    # ── Wallet transfer support ────────────────────────────────────────────────

    @property
    def _master_authenticator(self) -> CsxAuth:
        return CsxAuth(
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
                proxy_url=self._proxy_url or None,  # transfers must use the whitelisted IP too
            )
        return self._master_web_assistants_factory

    def _verify_master_credentials(self) -> None:
        if not self._master_api_key or not self._master_api_secret:
            raise ValueError(
                "CSX master account API key and secret are required for wallet transfers. "
                "Configure csx_master_api_key and csx_master_api_secret."
            )

    async def _master_request(self, method: RESTMethod, path_url: str, data: Optional[Dict[str, Any]] = None) -> Any:
        """Call a private endpoint signed with the master-account (Ed25519) credentials."""
        rest_assistant = await self._master_web_factory.get_rest_assistant()
        url = web_utils.private_rest_url(path_url, domain=self._domain)
        # Bound the call so a stalled connection raises instead of hanging the caller forever.
        return await rest_assistant.execute_request(
            url=url,
            data=data,
            method=method,
            is_auth_required=True,
            throttler_limit_id=path_url,
            timeout=CONSTANTS.MASTER_REQUEST_TIMEOUT,
        )

    async def get_profile(self, use_master: bool = False) -> Dict[str, Any]:
        """
        Fetch the account profile from GET /api/v1/me/ (brokerID, userName, walletAddress).

        :param use_master: sign with the master credentials instead of the primary ones
        """
        if use_master:
            self._verify_master_credentials()
            response = await self._master_request(RESTMethod.GET, CONSTANTS.PROFILE_PATH_URL)
        else:
            response = await self._api_get(path_url=CONSTANTS.PROFILE_PATH_URL, is_auth_required=True)
        return response.get("data", response) if isinstance(response, dict) else {}

    async def get_balances(self, use_master: bool = False) -> Dict[str, Dict[str, Decimal]]:
        """
        Fetch wallet balances as {asset: {free, locked, total}}.

        CSX exposes a separate endpoint family for master accounts: master balances come from
        GET /api/v1/master/me/getBalance/, while regular/broker accounts use GET /api/v2/me/balance/.

        :param use_master: sign with the master credentials and query the master balance endpoint
        """
        if use_master:
            self._verify_master_credentials()
            response = await self._master_request(RESTMethod.GET, CONSTANTS.MASTER_BALANCE_PATH_URL)
        else:
            response = await self._api_get(path_url=CONSTANTS.BALANCE_V2_PATH_URL, is_auth_required=True)
        return csx_utils.parse_balance_response(response)

    async def _ensure_broker_ids(self) -> None:
        """
        Resolve and cache both brokerIDs from the connector's own (primary/sub) profile in a single
        GET /api/v1/me/ call: ``brokerID`` is this account's id (the sub), and ``parentID`` is its
        parent/master account id. CSX does not reliably expose /api/v1/me/ for master accounts, so
        the master id is taken from the sub profile's ``parentID`` rather than the master's own
        profile. When the configured account has no parent (it is itself the master), the master id
        falls back to that account's own ``brokerID``.
        """
        if self._own_broker_id is not None and self._master_broker_id is not None:
            return
        profile = await self.get_profile(use_master=False)
        own = profile.get("brokerID") or profile.get("brokerId") or profile.get("id")
        parent = profile.get("parentID")
        if self._own_broker_id is None and own:
            self._own_broker_id = str(own)
        if self._master_broker_id is None:
            self._master_broker_id = str(parent or own or "") or None
        if not self._own_broker_id and not self._master_broker_id:
            raise IOError(f"Could not determine CSX brokerID(s) from profile: {profile}")

    async def _get_master_broker_id(self) -> str:
        """Resolve the master account's brokerID (the sub profile's parentID). See _ensure_broker_ids."""
        await self._ensure_broker_ids()
        if not self._master_broker_id:
            raise IOError("Could not determine CSX master brokerID (no parentID on the account profile).")
        return self._master_broker_id

    async def _get_own_broker_id(self) -> str:
        """Resolve this (primary/sub) account's own brokerID. See _ensure_broker_ids."""
        await self._ensure_broker_ids()
        if not self._own_broker_id:
            raise IOError("Could not determine CSX brokerID for the configured account.")
        return self._own_broker_id

    async def _resolve_internal_transfer_accounts(self, transfer: WalletTransfer) -> None:
        """
        CSX identifies accounts by brokerID. Either side may be omitted by the caller: the master
        side defaults to the brokerID resolved from the sub profile's ``parentID``, and the sub side
        defaults to this connector's own ``brokerID`` (the account whose primary creds are
        configured). Explicitly provided ids always take precedence. If the configured account is
        itself the master, both defaults are the same id and the executor refuses the self-transfer.
        """
        if transfer.transfer_type == TransferType.MASTER_TO_SUB:
            transfer.source = transfer.source or await self._get_master_broker_id()
            transfer.destination = transfer.destination or await self._get_own_broker_id()
        else:  # SUB_TO_MASTER
            transfer.source = transfer.source or await self._get_own_broker_id()
            transfer.destination = transfer.destination or await self._get_master_broker_id()

    async def _place_internal_transfer(self, transfer: WalletTransfer, **kwargs) -> TransferUpdate:
        """
        Move funds between the master account and a broker (sub) account using master credentials.
        Accounts are resolved beforehand by :meth:`_resolve_internal_transfer_accounts`.
        """
        data = {
            "fromID": transfer.source,
            "toID": transfer.destination,
            "assetName": transfer.asset.upper(),
            "amount": f"{transfer.amount:f}",
        }
        transfer.request_sent = True
        resp = await self._master_request(RESTMethod.POST, CONSTANTS.MASTER_TRANSFER_FUNDS_PATH_URL, data=data)
        self._require_success_message(resp, _TRANSFER_SUCCESS_PATTERN, "transfer")

        return TransferUpdate(
            client_transfer_id=transfer.client_transfer_id,
            new_state=TransferState.COMPLETED,
            update_timestamp=self.current_timestamp,
        )

    # ── External transfers (crypto leaves / enters the exchange) ───────────────
    #
    # Signed with the account's OWN (primary) creds via _api_post, so they route through the same
    # proxy as every other CSX call. CSX takes a RAW address (no whitelist) and has no
    # withdrawal-status endpoint, so an accepted request is treated as the terminal state.

    @staticmethod
    def _require_success_message(resp: Any, success_pattern: re.Pattern, action: str) -> str:
        """
        Returns CSX's message when it opens with the known success wording. CSX answers with HTTP 200
        and only a message (refusals come as non-2xx and have already raised), so a 200 with any
        other message, such as "Transfer unsuccessful", cannot be read either way: it is UNKNOWN.
        """
        message = str(resp.get("message", "") or "") if isinstance(resp, dict) else ""
        if not success_pattern.match(message):
            raise TransferOutcomeUnknownError(
                f"CSX answered the {action} without its success message, so it may or may not have gone "
                f"through: {resp}"
            )
        return message

    @staticmethod
    def _extract_request_id(message: str) -> Optional[str]:
        """Pull the UUID out of "... Request ID: 08875d18-0ecb-...". Returns None if absent."""
        match = re.search(r"Request ID:\s*([0-9a-fA-F-]{8,})", message or "")
        return match.group(1).strip() if match else None

    async def _place_withdrawal(self, transfer: WalletTransfer, **kwargs) -> TransferUpdate:
        """
        POST /api/v1/me/withdrawal - withdraw crypto to an external address.

        CSX exposes NO endpoint to query a withdrawal's status afterwards, so a successful (accepted)
        request is the terminal observable state: this returns COMPLETED with the CSX request id.
        "COMPLETED" here means CSX ACCEPTED the request for processing, not that it has settled
        on-chain (which CSX's API cannot report).

        ``sub_address`` (memo/tag for chains that need one) may be passed via kwargs; it defaults to
        "" but is sent because CSX marks it required.
        """
        if not transfer.address:
            raise ValueError("CSX withdrawal requires a destination 'address'.")
        if not transfer.network:
            raise ValueError("CSX withdrawal requires a 'network' (chain), e.g. eth / trx.")

        payload = {
            "assetName": transfer.asset.upper(),
            "chain": transfer.network,
            # The withdrawal endpoint takes a JSON number; refuse amounts a float would round.
            "amount": self._amount_as_exact_float(transfer.amount),
            "address": transfer.address,
            "subAddress": kwargs.get("sub_address", "") or "",
        }
        transfer.request_sent = True
        resp = await self._api_post(
            path_url=CONSTANTS.WITHDRAWAL_PATH_URL, data=payload, is_auth_required=True,
        )
        message = self._require_success_message(resp, _WITHDRAWAL_SUCCESS_PATTERN, "withdrawal")

        request_id = self._extract_request_id(message)
        if request_id is None and isinstance(resp, dict):
            request_id = (resp.get("data") or {}).get("requestId")

        return TransferUpdate(
            client_transfer_id=transfer.client_transfer_id,
            new_state=TransferState.COMPLETED,  # accepted; CSX has no post-submission status
            update_timestamp=self.current_timestamp,
            exchange_transfer_id=str(request_id) if request_id else None,
        )

    @staticmethod
    def _is_placeholder_address(address: Any) -> bool:
        """
        CSX returns placeholder values instead of real deposit addresses (observed live: every
        account exposes only ``btc`` with the literal address ``"NOTAVAILABLE123"``). Treat those
        as "no address" so a caller can never mistake one for a fundable destination.
        """
        text = str(address or "").strip()
        return not text or "notavailable" in text.replace(" ", "").lower()

    async def _request_deposit_address(self, asset: str, network: Optional[str] = None) -> Dict[str, Any]:
        """
        Return the address to deposit ``asset`` INTO CSX.

        CSX has no dedicated deposit-address endpoint; the only source is the profile's
        ``walletAddress`` list ([{"instrument": "btc", "address": ...}, ...]). In practice CSX
        populates this with placeholders (see :meth:`_is_placeholder_address`), so this usually
        raises — deposit addresses have to be taken from the CSX app/website instead.
        """
        profile = await self.get_profile(use_master=False)
        wallets = [w for w in (profile.get("walletAddress") or []) if isinstance(w, dict)]
        match = next(
            (w for w in wallets if str(w.get("instrument", "")).lower() == asset.lower()), None
        )
        if match is None:
            available = [w.get("instrument") for w in wallets]
            raise ValueError(
                f"CSX profile exposes no deposit address for {asset.upper()}. Available: "
                f"{available or 'none'}. CSX does not serve deposit addresses over the API — "
                f"get it from the CSX app/website."
            )
        if self._is_placeholder_address(match.get("address")):
            raise ValueError(
                f"CSX returned a placeholder deposit address for {asset.upper()} "
                f"({match.get('address')!r}), not a real one. Get the deposit address from the "
                f"CSX app/website; do not send funds to this value."
            )
        return match

    async def verify_deposit(self, txn_hash: str) -> Any:
        """GET /api/v2/me/deposit/ - verify an inbound deposit by its on-chain transaction hash."""
        return await self._api_get(
            path_url=CONSTANTS.DEPOSIT_VERIFY_PATH_URL,
            params={"TxnHash": txn_hash},
            is_auth_required=True,
        )

    async def withdraw_inr_to_bank(self, amount: Decimal, account_number: str) -> Any:
        """
        POST /api/v1/me/inrWithdrawal - withdraw INR to a bank account.

        This is a FIAT/bank payout (no address/chain), so it does NOT go through the crypto
        wallet-transfer tracker; it returns the raw CSX response ({"data": {"requestId": ...}}).
        """
        amount = self._validated_transfer_amount(amount)
        if not str(account_number or "").strip():
            raise ValueError("A bank account number is required for a CSX INR withdrawal.")
        payload = {"amount": f"{amount:f}", "accountNumber": str(account_number).strip()}
        return await self._api_post(
            path_url=CONSTANTS.INR_WITHDRAWAL_PATH_URL, data=payload, is_auth_required=True,
        )

    # ── Order placement & cancellation ────────────────────────────────────────

    async def _place_order(
        self,
        order_id: str,
        trading_pair: str,
        amount: Decimal,
        trade_type: TradeType,
        order_type: OrderType,
        price: Decimal,
        **kwargs,
    ) -> Tuple[str, float]:
        try:
            instrument = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        except KeyError:
            instrument = trading_pair.replace("-", "/")

        username = await self._get_username()

        # NOTE: CSX requires clientOrderId to be a UUID (32-hex or 36-char canonical)
        # and rejects any other format with "Invalid ClientOrderId". hummingbot's
        # client order IDs are not UUIDs, so we OMIT clientOrderId entirely (which
        # CSX accepts) and correlate via the server-assigned orderId returned below.
        payload: Dict[str, Any] = {
            "instrument": instrument,
            "limitPrice": str(price),
            "quantity": str(amount),
            "quantityType": CONSTANTS.QUANTITY_TYPE_BASE,
            "side": CONSTANTS.SIDE_BUY if trade_type == TradeType.BUY else CONSTANTS.SIDE_SELL,
            "type": CONSTANTS.ORDER_TYPE_LIMIT,
            "username": username,
        }

        result = await self._api_post(
            path_url=CONSTANTS.CREATE_ORDER_PATH_URL,
            data=payload,
            is_auth_required=True,
        )

        # CSX wraps the payload under "data": {"data": {"orderId": "...", "createdAt": ...}}
        data = result.get("data", result) if isinstance(result, dict) else {}
        exchange_order_id = str(
            data.get("orderId") or data.get("order_id")
            or (result.get("orderId") if isinstance(result, dict) else "") or ""
        )
        if not exchange_order_id:
            # Without an exchange order id the order can never be polled or
            # cancelled (DELETE /orders/ with no id), so fail loudly here instead
            # of tracking a phantom order with an empty id.
            raise ValueError(f"CSX create-order response missing orderId: {result}")
        created_at = float(
            data.get("createdAt") or data.get("created_at")
            or (result.get("createdAt") if isinstance(result, dict) else 0) or 0
        )
        if created_at == 0:
            created_at = self._time_synchronizer.time()
        return exchange_order_id, created_at

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder) -> bool:
        result = await self._api_delete(
            path_url=f"{CONSTANTS.ORDER_BY_ID_PATH_URL}/{tracked_order.exchange_order_id}",
            limit_id=CONSTANTS.ORDER_BY_ID_PATH_URL,
            is_auth_required=True,
        )
        # CSX cancel response: {"data": {"cancelled": true, "info": {...}}, "message": "..."}
        data = unwrap_data(result) if isinstance(result, dict) else {}
        if data.get("cancelled") is True or data.get("canceled") is True:
            return True
        status = (data.get("status") or result.get("status") or "").upper()
        return result.get("success") is True or status in ("CANCELLED", "CANCELED")

    # ── Order & trade status ───────────────────────────────────────────────────

    # GET /orders/{id} is deduped within one status cycle: the base class runs the
    # fills pass (_all_trade_updates_for_order) and then the state pass
    # (_request_order_status) back-to-back, and both need the same payload.
    _ORDER_STATUS_CACHE_TTL = 5.0  # seconds; bridges the two passes of one cycle

    async def _fetch_order_data(self, exchange_order_id: str) -> Dict[str, Any]:
        """GET /orders/{id} and unwrap to the order dict (CSX wraps it in 'data')."""
        result = await self._api_get(
            path_url=f"{CONSTANTS.ORDER_BY_ID_PATH_URL}/{exchange_order_id}",
            limit_id=CONSTANTS.ORDER_BY_ID_PATH_URL,
            is_auth_required=True,
        )
        if not isinstance(result, dict):
            return {}
        return unwrap_data(result, identity_key="orderId")

    def _cache_order_data(self, exchange_order_id: str, order_data: Dict[str, Any]) -> None:
        now = time.monotonic()
        # Prune stale entries so the cache cannot grow unbounded over the bot's life.
        self._order_status_cache = {
            k: v for k, v in self._order_status_cache.items()
            if now - v[0] <= self._ORDER_STATUS_CACHE_TTL
        }
        self._order_status_cache[exchange_order_id] = (now, order_data)

    def _pop_cached_order_data(self, exchange_order_id: str) -> Optional[Dict[str, Any]]:
        cached = self._order_status_cache.pop(exchange_order_id, None)
        if cached is not None and time.monotonic() - cached[0] <= self._ORDER_STATUS_CACHE_TTL:
            return cached[1]
        return None

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        exchange_order_id = str(tracked_order.exchange_order_id)
        # Reuse the payload the fills pass just fetched this cycle, if present.
        order_data = self._pop_cached_order_data(exchange_order_id)
        if order_data is None:
            order_data = await self._fetch_order_data(exchange_order_id)

        status_str = (order_data.get("status") or "").upper()
        new_state = CONSTANTS.ORDER_STATE.get(status_str)
        if new_state is None:
            raise ValueError(
                f"Unknown CSX order status '{status_str}' for {tracked_order.exchange_order_id}"
            )

        update_ts = float(order_data.get("updatedAt", order_data.get("updated_at", 0)))
        return OrderUpdate(
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=exchange_order_id,
            trading_pair=tracked_order.trading_pair,
            update_timestamp=update_ts,
            new_state=new_state,
        )

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        if order.exchange_order_id is None:
            return []
        try:
            exchange_order_id = str(order.exchange_order_id)
            order_data = await self._fetch_order_data(exchange_order_id)
            # Cache for the state pass that immediately follows this fills pass.
            self._cache_order_data(exchange_order_id, order_data)
            trade_update = self._build_trade_update_from_order_data(order, order_data)
            return [trade_update] if trade_update is not None else []
        except Exception as exc:
            self.logger().error(
                f"Error fetching trade updates for {order.exchange_order_id}: {exc}"
            )
            return []

    def _build_trade_update_from_order_data(
        self, order: InFlightOrder, order_data: Dict[str, Any]
    ) -> Optional[TradeUpdate]:
        """
        Build the incremental TradeUpdate for ``order`` from a GET /orders/{id}
        payload, or None when there is no new fill.

        CSX reports CUMULATIVE fills with no per-fill trade id, so we emit only the
        increment since the last applied fill, keyed by a trade id unique to the
        cumulative value (InFlightOrder dedupes repeated ids). Shared by the
        status-poll path and the user-stream terminal path, so the final fill can be
        recorded BEFORE the order reaches a terminal state and stops being tracked.
        """
        if order.exchange_order_id is None:
            return None
        exchange_order_id = str(order.exchange_order_id)

        filled_qty = Decimal(str(order_data.get("filledQuantity", "0")))
        if filled_qty <= 0:
            return None
        incremental_base = filled_qty - order.executed_amount_base
        if incremental_base <= 0:
            return None

        filled_quote_qty = Decimal(str(order_data.get("filledQuoteQuantity", "0")))
        if filled_quote_qty > 0:
            avg_price = filled_quote_qty / filled_qty
        else:
            avg_price = Decimal(str(order_data.get("averagePrice", "0")))

        incremental_quote = filled_quote_qty - order.executed_amount_quote
        if incremental_quote <= 0:
            incremental_quote = incremental_base * avg_price
        fill_price = (incremental_quote / incremental_base) if incremental_quote > 0 else avg_price

        is_maker = order.order_type is OrderType.LIMIT_MAKER
        # makerFee/takerFee are whole-number percents per the CSX docs (maker != taker
        # on the live exchange); TradeFeeBase.percent is a fraction, hence the /100.
        fee_pct = Decimal(str(
            order_data.get("makerFee", 0) if is_maker else order_data.get("takerFee", 0)
        ))
        fee = DeductedFromReturnsTradeFee(percent=fee_pct / Decimal("100"))

        return TradeUpdate(
            trade_id=f"{exchange_order_id}-{filled_qty}",
            client_order_id=order.client_order_id,
            exchange_order_id=exchange_order_id,
            trading_pair=order.trading_pair,
            fee=fee,
            fill_base_amount=incremental_base,
            fill_quote_amount=incremental_quote,
            fill_price=fill_price,
            fill_timestamp=float(order_data.get("updatedAt", 0)),
        )

    async def get_all_account_trades(self, start_time: Optional[int] = None,
                                     end_time: Optional[int] = None,
                                     limit: int = 100,
                                     trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches this account's filled/partially-filled orders from CSX's
        account-wide orders endpoint.
        """
        params: Dict[str, Any] = {"onlyOpen": "false", "limit": limit}
        if start_time is not None:
            params["from"] = start_time
        if end_time is not None:
            params["to"] = end_time

        try:
            response = await self._api_get(
                path_url=CONSTANTS.ME_ORDERS_PATH_URL,
                params=params,
                is_auth_required=True,
            )
            orders = unwrap_data(response) if isinstance(response, dict) else response
            orders = orders if isinstance(orders, list) else []
            return [
                o for o in orders
                if isinstance(o, dict) and str(o.get("status", "")).upper() in ("FILLED", "PARTIALLY_FILLED")
            ]
        except Exception as exc:
            self.logger().error(f"Error fetching account-wide order history: {exc}")
            return []

    supports_all_open_orders_without_pair = True

    async def get_all_open_orders(self, trading_pairs: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Fetches every open LIMIT order on the exchange for this account, including orders placed
        outside Hummingbot (e.g. on the CSX website). Other order types are left out: CSX requires
        the ``type`` filter, so one request can't return them all, and the only other type known
        is MARKET, which doesn't stay open.

        When ``trading_pairs`` is empty, the orders of all pairs are returned; otherwise the result
        is narrowed to the requested pairs.

        Raises if any request fails, so an empty list always means there are no open limit orders.
        """
        wanted: Dict[str, str] = {}
        for trading_pair in trading_pairs or []:
            try:
                instrument = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
            except KeyError:
                instrument = trading_pair.replace("-", "/")
            wanted[str(instrument).upper()] = trading_pair

        open_orders: List[Dict[str, Any]] = []
        for order in await self._fetch_open_limit_orders():
            instrument = str(order.get("instrument") or order.get("symbol") or "").upper()
            if wanted and instrument not in wanted:
                continue
            trading_pair = wanted.get(instrument)
            if trading_pair is None:
                try:
                    trading_pair = await self.trading_pair_associated_to_exchange_symbol(symbol=instrument)
                except KeyError:
                    trading_pair = instrument.replace("/", "-")
            open_orders.append({
                "exchange_order_id": str(order.get("orderId") or order.get("order_id") or ""),
                "client_order_id": order.get("clientOrderId") or order.get("client_order_id") or None,
                "trading_pair": trading_pair,
                "trade_type": str(order.get("side", "")).upper(),
                "order_type": str(order.get("type", "LIMIT")).upper(),
                "price": float(order.get("limitPrice") or order.get("price") or 0),
                "amount": float(order.get("quantity") or 0),
                "filled_amount": float(order.get("filledQuantity") or 0),
                "status": str(order.get("status", "OPEN")).upper(),
                "created_at": order.get("createdAt") or order.get("created_at"),
            })

        return open_orders

    async def _fetch_open_limit_orders(self) -> List[Dict[str, Any]]:
        """
        Reads every page of the account's open limit orders. Uses v2 of the endpoint: v1 has no
        way to ask for the next page. Orders that repeat across pages are dropped by id.
        """
        orders: Dict[str, Dict[str, Any]] = {}
        cursor: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"onlyOpen": "true", "type": CONSTANTS.ORDER_TYPE_LIMIT}
            if cursor is not None:
                params["cursor"] = cursor
            response = await self._api_get(
                path_url=CONSTANTS.ME_ORDERS_V2_PATH_URL,
                params=params,
                is_auth_required=True,
            )
            if isinstance(response, dict) and "data" not in response:
                raise IOError(f"Unexpected CSX open orders response: {response}")
            data = unwrap_data(response)
            page = (data.get("orders") if isinstance(data, dict) else data) or []
            known = len(orders)
            for order in page:
                orders.setdefault(str(order.get("orderId") or order.get("order_id")), order)
            cursor = str(data.get("cursor") or "") if isinstance(data, dict) else ""
            if not cursor or len(orders) == known:
                return list(orders.values())

    # ── Balance ────────────────────────────────────────────────────────────────

    async def _update_balances(self) -> None:
        local_assets = set(self._account_balances.keys())
        remote_assets: set = set()

        try:
            response = await self._api_get(
                path_url=CONSTANTS.BALANCE_V2_PATH_URL,
                is_auth_required=True,
            )

            # CSX wraps the payload in a "data" key:
            #   {"data": {"Available": {...}, "Locked": {...}}, "message": "..."}
            balance_data = unwrap_data(response) if isinstance(response, dict) else {}
            if not isinstance(balance_data, dict):
                balance_data = {}
            available = balance_data.get("Available") or {}
            locked = balance_data.get("Locked") or {}
            all_assets = set(available.keys()) | set(locked.keys())

            # Distinguish a genuinely-empty account from a degenerate response before
            # the stale-removal loop below wipes every tracked balance. A real empty
            # account still CARRIES the Available/Locked keys (they are just empty
            # objects); a payload missing both — {"data": null}, {"data": {}}, a
            # partial-outage body — parses to the same "no assets" and must instead
            # keep the last known balances, or the strategy sees zero funds and stops
            # sizing orders. Mirrors the Zebpay guard in zebpay_exchange._update_balances.
            if not all_assets and not ("Available" in balance_data or "Locked" in balance_data):
                self.logger().warning(
                    "CSX balance payload was degenerate (no Available/Locked section): "
                    f"{response!r}. Keeping last known balances."
                )
                return

            for asset in all_assets:
                free = Decimal(str(available.get(asset, "0")))
                held = Decimal(str(locked.get(asset, "0")))
                key = asset.upper()
                self._account_balances[key] = free + held
                self._account_available_balances[key] = free
                remote_assets.add(key)

            for stale in local_assets - remote_assets:
                del self._account_balances[stale]
                del self._account_available_balances[stale]

        except Exception as exc:
            self.logger().error(f"Error updating CSX balances: {exc}", exc_info=True)

    # ── Fees ───────────────────────────────────────────────────────────────────

    def _get_fee(
        self,
        base_currency: str,
        quote_currency: str,
        order_type: OrderType,
        order_side: TradeType,
        amount: Decimal,
        price: Decimal = s_decimal_NaN,
        is_maker: Optional[bool] = None,
    ) -> TradeFeeBase:
        # Respect an explicit is_maker=False (e.g. a LIMIT_MAKER that crossed and
        # filled as taker); only infer from the order type when it is unspecified.
        is_maker = is_maker if is_maker is not None else (order_type is OrderType.LIMIT_MAKER)
        return DeductedFromReturnsTradeFee(percent=self.estimate_fee_pct(is_maker))

    async def _update_trading_fees(self):
        """
        CSX does not expose a dedicated trading-fees endpoint.
        Fees are embedded in order responses (makerFee / takerFee).
        This is a no-op; fee estimation falls back to DEFAULT_FEES.
        """
        pass

    # ── User-stream event listener ─────────────────────────────────────────────

    async def _user_stream_event_listener(self):
        async for event in self._iter_user_event_queue():
            try:
                event_type = event.get("event")

                if event_type == "balance_update":
                    # Unwrap CSX's "data" envelope if the raw response was forwarded
                    balance_data = unwrap_data(event.get("data") or {})
                    if not isinstance(balance_data, dict):
                        balance_data = {}
                    available = balance_data.get("Available") or {}
                    locked = balance_data.get("Locked") or {}
                    all_assets = set(available.keys()) | set(locked.keys())
                    for asset in all_assets:
                        free = Decimal(str(available.get(asset, "0")))
                        held = Decimal(str(locked.get(asset, "0")))
                        key = asset.upper()
                        self._account_balances[key] = free + held
                        self._account_available_balances[key] = free

                elif event_type == "trade_update":
                    # Realtime account fills from the user-stream account-trades poll.
                    # Each entry is a GET /orders/{id} payload with the cumulative
                    # filledQuantity; the helper turns it into the incremental fill,
                    # deduped by trade id so re-emitting the same cumulative is a no-op.
                    # Index once per event batch: ClientOrderTracker rebuilds this map
                    # on every property access, so resolving it inside the loop would
                    # be an O(entries x tracked-orders) scan every poll cycle.
                    fillable_by_exchange_id = self._order_tracker.all_fillable_orders_by_exchange_order_id
                    for order_data in event.get("data") or []:
                        if not isinstance(order_data, dict):
                            continue
                        exchange_order_id = str(order_data.get("orderId", order_data.get("order_id", "")))
                        tracked = fillable_by_exchange_id.get(exchange_order_id)
                        if tracked is None:
                            continue
                        trade_update = self._build_trade_update_from_order_data(tracked, order_data)
                        if trade_update is not None:
                            self._order_tracker.process_trade_update(trade_update)

                elif event_type == "order_update":
                    updatable_by_exchange_id = self._order_tracker.all_updatable_orders_by_exchange_order_id
                    for order_data in event.get("data") or []:
                        client_order_id = order_data.get("clientOrderId") or order_data.get("client_order_id")
                        exchange_order_id = str(order_data.get("orderId", order_data.get("order_id", "")))
                        status_str = (order_data.get("status") or "").upper()

                        # We omit clientOrderId on placement (CSX requires UUIDs),
                        # so match primarily by the exchange orderId; fall back to
                        # clientOrderId if the exchange happens to echo one.
                        tracked = None
                        if client_order_id:
                            tracked = self._order_tracker.all_updatable_orders.get(client_order_id)
                        if tracked is None and exchange_order_id:
                            tracked = updatable_by_exchange_id.get(exchange_order_id)
                        if tracked is None:
                            continue

                        new_state = CONSTANTS.ORDER_STATE.get(status_str)
                        if new_state is None:
                            continue

                        # Record any outstanding fill from this same payload BEFORE a
                        # terminal transition stops tracking the order. The settled-order
                        # fast-path emits the terminal OrderUpdate (FULFILLED→FILLED),
                        # which removes the order from tracking; without this the final
                        # fill increment would be lost and executed_amount_base would be
                        # permanently under-reported. The trade-id dedup makes this a
                        # no-op if the status poll already recorded that fill.
                        if new_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
                            trade_update = self._build_trade_update_from_order_data(tracked, order_data)
                            if trade_update is not None:
                                self._order_tracker.process_trade_update(trade_update)

                        order_update = OrderUpdate(
                            trading_pair=tracked.trading_pair,
                            update_timestamp=float(order_data.get("updatedAt", 0)),
                            new_state=new_state,
                            client_order_id=tracked.client_order_id,
                            exchange_order_id=exchange_order_id,
                        )
                        self._order_tracker.process_order_update(order_update=order_update)

            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error("Unexpected error in CSX user-stream listener.", exc_info=True)
                await self._sleep(5.0)
