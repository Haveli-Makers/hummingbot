import argparse
import asyncio
import calendar
import csv
import difflib
import json
import logging
import os
import random
import re
import sys
import time
import uuid
from collections import Counter
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Set, Tuple

import aiohttp
import numpy as np
from pydantic import Field

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from hummingbot.client.config.config_data_types import BaseClientModel
from hummingbot.core.api_throttler.async_throttler import AsyncRequestContext, AsyncThrottler
from hummingbot.core.web_assistant.connections.connections_factory import ConnectionsFactory
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.data_feed.candles_feed.candles_base import CandlesBase
from hummingbot.data_feed.candles_feed.candles_factory import CandlesFactory
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig, HistoricalCandlesConfig

SUPPORTED_CONNECTORS: List[str] = sorted(CandlesFactory._candles_map.keys())

INTERVAL = "1d"
INTERVAL_SECONDS = 86400


def _env_number(name: str, default: float, minimum: float, maximum: Optional[float] = None) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    value = max(minimum, value)
    return min(maximum, value) if maximum is not None else value


RATE_LIMIT_SHARE_PCT = _env_number("MONTHLY_VOLUME_RATE_LIMIT_SHARE_PCT", 30, minimum=1, maximum=100)
RATE_LIMIT_SHARE_PCT_BY_CONNECTOR: Dict[str, float] = {"coinswitch": 100}
PER_CONNECTOR_CONCURRENCY = int(_env_number("MONTHLY_VOLUME_PER_CONNECTOR_CONCURRENCY", 3, minimum=1))
GLOBAL_CONCURRENCY = int(_env_number("MONTHLY_VOLUME_GLOBAL_CONCURRENCY", 12, minimum=1))
MAX_PAIRS_PER_RUN = int(_env_number("MONTHLY_VOLUME_MAX_PAIRS", 3000, minimum=1))

PAIR_TIMEOUT_SECONDS = 120
DISCOVERY_TIMEOUT_SECONDS = 60
DISCOVERY_CACHE_TTL_SECONDS = 6 * 3600
MAX_TRANSIENT_ATTEMPTS = 4
MAX_RATE_LIMIT_RETRIES_PER_PAIR = 8
BACKOFF_BASE_SECONDS = 2.0
BACKOFF_MAX_SECONDS = 30.0
RATE_LIMIT_COOLDOWN_BASE_SECONDS = 10.0
RATE_LIMIT_COOLDOWN_MAX_SECONDS = 120.0
MAX_RATE_LIMIT_STRIKES = 6
MAX_TRANSIENT_STRIKES = 12
RUN_DEADLINE_MARGIN_SECONDS = 120
METADATA_CACHE_MAX_ENTRIES = 32
MAX_FAILURES_IN_RESULT = 200
KEEP_CSV_FILES = 100
TOP_QUOTES_IN_MESSAGE = 8

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("monthly_volume_standalone")


@dataclass
class VolumeResult:
    connector: str
    trading_pair: str
    month: Optional[str] = None
    base_volume: Optional[float] = None
    quote_volume: Optional[float] = None
    days_with_data: Optional[int] = None
    days_in_month: Optional[int] = None
    error: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.error is None

    @property
    def quote_asset(self) -> str:
        return _quote_of(self.trading_pair)


class MonthlyVolumeConfig(BaseClientModel):
    """
    Configuration for the Monthly Volume script.
    """

    script_file_name: str = Field(default_factory=lambda: os.path.basename(__file__))
    connectors: str = Field(
        default="",
        json_schema_extra={
            "prompt": lambda mi: f"Enter connector names to include (comma-separated), "
                                  f"leave empty for all {len(SUPPORTED_CONNECTORS)} supported. "
                                  f"Select exactly one if trading pairs is empty: ",
            "prompt_on_new": True,
            "input_type": "multiselect",
            "options": SUPPORTED_CONNECTORS,
        },
    )
    trading_pairs: str = Field(
        default="BTC-USDT",
        json_schema_extra={
            "prompt": lambda mi: "Enter trading pairs to fetch (comma-separated, e.g. BTC-USDT,ETH-USDT), "
                                  "leave empty for every pair listed on the one selected exchange: ",
            "prompt_on_new": True,
        },
    )
    quote_assets: str = Field(
        default="",
        json_schema_extra={
            "prompt": lambda mi: "Quote assets to include when trading pairs is empty (comma-separated, "
                                  "e.g. USDT,INR,USDC,IDR), leave empty for every quote asset: ",
            "prompt_on_new": True,
        },
    )
    months: int = Field(
        default=1,
        ge=1,
        json_schema_extra={
            "prompt": lambda mi: "Enter the number of most recent full calendar months to fetch: ",
            "prompt_on_new": True,
        },
    )
    # Dashboard input only: the dashboard takes this out of the config and passes it to the API, which
    # sends the email. The script itself doesn't use it.
    notify_emails: str = Field(
        default="",
        json_schema_extra={
            "prompt": lambda mi: "Email the results and CSV to (comma-separated), leave empty for no email: ",
            "prompt_on_new": True,
            "input_type": "emails",
        },
    )


RUN_TIMEOUT_SECONDS = 3600


def HEAVY_SCRIPT(config: "MonthlyVolumeConfig") -> bool:
    return not _split_csv(config.trading_pairs)


# ---------------------------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------------------------

def _split_csv(value: Optional[str]) -> List[str]:
    if not value:
        return []
    seen: List[str] = []
    for item in re.split(r"[,\s]+", value):
        item = item.strip()
        if item and item not in seen:
            seen.append(item)
    return seen


def _quote_of(trading_pair: str) -> str:
    return trading_pair.rsplit("-", 1)[-1].upper()


def _last_n_months(n: int) -> List[Tuple[int, int, str]]:
    """
    Returns (start_time, end_time, label) as UTC unix timestamps (seconds) for each of the
    last n full calendar months, most recent first.
    """
    now = datetime.now(timezone.utc)
    year, mon = now.year, now.month

    months = []
    for _ in range(n):
        mon -= 1
        if mon == 0:
            mon = 12
            year -= 1

        start = datetime(year, mon, 1, tzinfo=timezone.utc)
        last_day = calendar.monthrange(year, mon)[1]
        end = datetime(year, mon, last_day, 23, 59, 59, tzinfo=timezone.utc)
        label = f"{year:04d}-{mon:02d}"
        months.append((int(start.timestamp()), int(end.timestamp()), label))

    return months


def _days_in_month(label: str) -> int:
    year, mon = (int(part) for part in label.split("-"))
    return calendar.monthrange(year, mon)[1]


def _rate_limit_share_pct(connector: str) -> float:
    return RATE_LIMIT_SHARE_PCT_BY_CONNECTOR.get(connector, RATE_LIMIT_SHARE_PCT)


def _short_error(exc: BaseException, limit: int = 300) -> str:
    text = str(exc).strip() or type(exc).__name__
    text = text.splitlines()[0]
    return text if len(text) <= limit else text[:limit - 1] + "…"


def _error_results(connector: str, trading_pair: str, months: Sequence[Tuple[int, int, str]],
                   error: str) -> List[VolumeResult]:
    return [VolumeResult(connector=connector, trading_pair=trading_pair, month=label, error=error)
            for _, _, label in months]


# ---------------------------------------------------------------------------------------------
# Error classification
# ---------------------------------------------------------------------------------------------

class _NoCandleData(Exception):
    pass


class _TransientError(Exception):
    pass


_HTTP_STATUS_RE = re.compile(r"HTTP status is (\d{3})")

RATE_LIMITED = "rate_limited"
BLOCKED = "blocked"
TRANSIENT = "transient"
PERMANENT = "permanent"
NO_DATA = "no_data"


def _classify(exc: BaseException) -> Tuple[str, Optional[int]]:
    """
    Decide how to react to a failed request. RESTAssistant raises IOError("... HTTP status is NNN ...")
    for HTTP errors, so the status is read from the message.
    """
    if isinstance(exc, _NoCandleData):
        return NO_DATA, None
    if isinstance(exc, _TransientError):
        return TRANSIENT, None
    message = str(exc)
    match = _HTTP_STATUS_RE.search(message)
    if match:
        status = int(match.group(1))
        if status == 429:
            return RATE_LIMITED, status
        if status in (403, 418):
            # 418 is an IP ban (Binance and others), 403 usually a WAF/geo block. Retrying only extends it.
            return BLOCKED, status
        if status == 408 or status >= 500:
            return TRANSIENT, status
        return PERMANENT, status
    lowered = message.lower()
    if "too many requests" in lowered or "rate limit" in lowered:
        return RATE_LIMITED, None
    if isinstance(exc, (asyncio.TimeoutError, aiohttp.ClientError, ConnectionError)):
        return TRANSIENT, None
    return PERMANENT, None


# ---------------------------------------------------------------------------------------------
# Shared per-exchange request budget
# ---------------------------------------------------------------------------------------------

class _SingleFlightCache:
    """
    Caches responses of identical metadata requests for one run, and makes concurrent identical
    requests share one network call. Failures are not cached.
    """

    def __init__(self, max_entries: int):
        self._max_entries = max_entries
        self._entries: Dict[Any, asyncio.Future] = {}

    async def get_or_fetch(self, key: Any, fetch: Callable[[], Awaitable[Any]]) -> Any:
        existing = self._entries.get(key)
        if existing is not None:
            return await asyncio.shield(existing)
        if len(self._entries) >= self._max_entries:
            return await fetch()

        future = asyncio.get_running_loop().create_future()
        self._entries[key] = future
        try:
            result = await fetch()
        except BaseException as exc:
            self._entries.pop(key, None)
            shared_error = exc if isinstance(exc, Exception) else _TransientError(
                "a shared metadata request was cancelled")
            future.set_exception(shared_error)
            future.exception()  
            raise
        future.set_result(result)
        return result


class _CachingRestAssistant:
    """
    Wraps a candle feed's RESTAssistant so that metadata requests (market lists, WS tokens...) that
    feeds repeat for every pair hit the exchange once per run. Candle requests always pass through.
    """

    def __init__(self, inner, cache: _SingleFlightCache, passthrough_limit_ids: Set[str]):
        self._inner = inner
        self._cache = cache
        self._passthrough_limit_ids = passthrough_limit_ids

    def __getattr__(self, item):
        return getattr(self._inner, item)

    async def execute_request(self, url: str, throttler_limit_id: str, params: Optional[Dict[str, Any]] = None,
                              data: Optional[Dict[str, Any]] = None, method: RESTMethod = RESTMethod.GET,
                              is_auth_required: bool = False, return_err: bool = False,
                              timeout: Optional[float] = None, headers: Optional[Dict[str, Any]] = None):
        kwargs = dict(url=url, throttler_limit_id=throttler_limit_id, params=params, data=data, method=method,
                      is_auth_required=is_auth_required, return_err=return_err, timeout=timeout, headers=headers)
        if is_auth_required or return_err or throttler_limit_id in self._passthrough_limit_ids:
            return await self._inner.execute_request(**kwargs)
        try:
            key = (getattr(method, "name", str(method)), url,
                   json.dumps(params, sort_keys=True, default=str),
                   json.dumps(data, sort_keys=True, default=str))
        except (TypeError, ValueError):
            return await self._inner.execute_request(**kwargs)
        return await self._cache.get_or_fetch(key, lambda: self._inner.execute_request(**kwargs))


class _QuietRequestContext(AsyncRequestContext):
    """
    A request context that never logs "time to warn again" messages, 
    because the monthly volume script is expected to run for a long time and the logs would be spammed.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._last_max_cap_warning_ts = float("inf")  


class _SharedThrottler(AsyncThrottler):
    def execute_task(self, limit_id: str) -> AsyncRequestContext:
        rate_limit, related_rate_limits = self.get_related_limits(limit_id=limit_id)
        return _QuietRequestContext(
            task_logs=self._task_logs,
            rate_limit=rate_limit,
            related_limits=related_rate_limits,
            lock=self._lock,
            safety_margin_pct=self._safety_margin_pct,
            retry_interval=self._retry_interval,
        )


class _ConnectorBudget:
    """
    Per-exchange state for one run: a single throttler shared by every pair (scaled to
    the connector's share of the exchange's limits), a concurrency cap, an exchange-wide cooldown
    after HTTP 429, and a stop switch after a ban/block or repeated rate limiting.
    """

    def __init__(self, connector: str):
        self.connector = connector
        self.semaphore = asyncio.Semaphore(PER_CONNECTOR_CONCURRENCY)
        self.metadata_cache = _SingleFlightCache(METADATA_CACHE_MAX_ENTRIES)
        self.throttler: Optional[AsyncThrottler] = None
        self.stop_reason: Optional[str] = None
        self.rate_limit_strikes = 0
        self.rate_limited_responses = 0
        self.transient_strikes = 0
        self._cooldown_until = 0.0
        self._attach_warning_logged = False
        self._unexpected_error_logged = False
        self._http_error_logged = False

    def attach(self, candle: CandlesBase):
        factory = getattr(candle, "_api_factory", None)
        if factory is None or not hasattr(factory, "_throttler"):
            if not self._attach_warning_logged:
                logger.warning(f"{self.connector}: candle feed has no shareable web assistant factory; "
                               f"falling back to its own throttler")
                self._attach_warning_logged = True
            return
        if self.throttler is None:
            self.throttler = _SharedThrottler(rate_limits=candle.rate_limits,
                                              limits_share_percentage=Decimal(
                                                  str(_rate_limit_share_pct(self.connector))))
        factory._throttler = self.throttler

        try:
            passthrough = {candle._rest_throttler_limit_id}
        except Exception:
            passthrough = set()
        original_get_rest_assistant = factory.get_rest_assistant
        cache = self.metadata_cache

        async def get_rest_assistant():
            return _CachingRestAssistant(await original_get_rest_assistant(), cache, passthrough)

        factory.get_rest_assistant = get_rest_assistant

    async def wait_for_cooldown(self):
        while True:
            remaining = self._cooldown_until - time.monotonic()
            if remaining <= 0:
                return
            await asyncio.sleep(remaining)

    def cooling_down(self) -> bool:
        return time.monotonic() < self._cooldown_until

    def on_success(self):
        self.rate_limit_strikes = 0
        self.transient_strikes = 0

    def on_response(self):
        """The exchange answered (even if with an error), so it is not down."""
        self.transient_strikes = 0

    def on_transient_failure(self, error: str):
        self.transient_strikes += 1
        if self.transient_strikes >= MAX_TRANSIENT_STRIKES:
            self.stop(f"stopped calling {self.connector}: {self.transient_strikes} requests in a row timed out or "
                      f"got a server error (last: {error}); the exchange may be down, try again later")

    def log_permanent_failure(self, trading_pair: str, exc: BaseException, status: Optional[int]):
        """
        Logs the first permanent failure of each kind per exchange in full (an unexpected one with its
        traceback), and later ones at debug level so a feed bug doesn't log once per pair.
        """
        if status is None:
            first, self._unexpected_error_logged = not self._unexpected_error_logged, True
            message = f"{self.connector} ({trading_pair}): unexpected error fetching candles: {_short_error(exc)}"
            if first:
                logger.error(message + " (later ones for this exchange are logged at debug level)", exc_info=exc)
            else:
                logger.debug(message, exc_info=exc)
        else:
            first, self._http_error_logged = not self._http_error_logged, True
            message = f"{self.connector} ({trading_pair}): HTTP {status} fetching candles: {_short_error(exc)}"
            if first:
                logger.warning(message + " (later ones for this exchange are logged at debug level)")
            else:
                logger.debug(message)

    def on_rate_limited(self):
        self.rate_limited_responses += 1
        now = time.monotonic()
        if now < self._cooldown_until:
            return  
        self.rate_limit_strikes += 1
        delay = min(RATE_LIMIT_COOLDOWN_MAX_SECONDS,
                    RATE_LIMIT_COOLDOWN_BASE_SECONDS * 2 ** (self.rate_limit_strikes - 1))
        delay += random.uniform(0, 1)
        self._cooldown_until = now + delay
        if self.rate_limit_strikes >= MAX_RATE_LIMIT_STRIKES:
            self.stop(f"stopped calling {self.connector}: still rate limited (HTTP 429) after "
                      f"{self.rate_limit_strikes} cooldowns; other jobs may be using its limit, try again later")
        else:
            logger.warning(f"{self.connector}: rate limited (HTTP 429), pausing requests for {delay:.0f}s")

    def stop(self, reason: str):
        if self.stop_reason is None:
            self.stop_reason = reason
            logger.warning(reason)


_IN_MONTHLY_VOLUME_RUN: ContextVar[bool] = ContextVar("in_monthly_volume_run", default=False)


class _SuppressHistoricalFetchErrors(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if not _IN_MONTHLY_VOLUME_RUN.get():
            return True
        try:
            message = record.getMessage()
        except Exception:
            return True
        return not message.startswith("Error fetching historical candles")


_LOG_FILTER = _SuppressHistoricalFetchErrors()


def _install_log_filter(candle: CandlesBase):
    try:
        candle_logger = candle.logger()
    except Exception:
        return
    if _LOG_FILTER not in candle_logger.filters:
        candle_logger.addFilter(_LOG_FILTER)


# ---------------------------------------------------------------------------------------------
# Trading pair discovery
# ---------------------------------------------------------------------------------------------

class _DiscoveryError(Exception):
    pass


_DISCOVERY_CACHE: Dict[str, Tuple[float, List[str]]] = {}


async def _discover_trading_pairs(connector_name: str) -> List[str]:
    """
    Lists the trading pairs (hummingbot BASE-QUOTE format) of an exchange with the connector's own
    pair-listing logic: one request per exchange, cached for DISCOVERY_CACHE_TTL_SECONDS.
    """
    cached = _DISCOVERY_CACHE.get(connector_name)
    if cached is not None and time.monotonic() - cached[0] < DISCOVERY_CACHE_TTL_SECONDS:
        return cached[1]

    from hummingbot.client.settings import AllConnectorSettings

    setting = AllConnectorSettings.get_connector_settings().get(connector_name)
    if setting is None:
        raise _DiscoveryError("listing all trading pairs isn't supported for this exchange; "
                              "enter the trading pairs explicitly")
    try:
        connector = setting.non_trading_connector_instance_with_default_configuration()
    except Exception as exc:
        raise _DiscoveryError(f"could not set up the exchange connector to list pairs: {_short_error(exc)}")
    try:
        pairs = await asyncio.wait_for(connector.all_trading_pairs(), DISCOVERY_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        raise _DiscoveryError(f"timed out after {DISCOVERY_TIMEOUT_SECONDS}s listing trading pairs")
    except Exception as exc:
        raise _DiscoveryError(f"failed to list trading pairs: {_short_error(exc)}")

    pairs = sorted({p.strip() for p in (pairs or []) if isinstance(p, str) and "-" in p})
    if not pairs:
        raise _DiscoveryError("the exchange returned no trading pairs (it may be unreachable or "
                              "rate limiting; see server logs)")
    _DISCOVERY_CACHE[connector_name] = (time.monotonic(), pairs)
    return pairs


def _top_quotes(pairs: Sequence[str], limit: int = TOP_QUOTES_IN_MESSAGE) -> str:
    counts = Counter(_quote_of(p) for p in pairs)
    names = [quote for quote, _ in counts.most_common(limit)]
    more = len(counts) - len(names)
    return ", ".join(names) + (f" (+{more} more)" if more > 0 else "")


def _plan_targets(connectors: Sequence[str], discovered: Dict[str, List[str]],
                  discovery_errors: Dict[str, str], quote_assets: Sequence[str]) -> Tuple[List[Tuple[str, str]], List[str]]:
    """
    Turns the discovered pairs into (connector, trading_pair) targets filtered by quote asset.
    """
    warnings: List[str] = [f"{connector}: {discovery_errors[connector]}"
                           for connector in connectors if connector in discovery_errors]
    available = [c for c in connectors if c in discovered]
    if not available:
        raise ValueError("Could not list trading pairs for any selected exchange:\n- " + "\n- ".join(warnings))

    if not quote_assets:
        targets = [(c, pair) for c in available for pair in discovered[c]]
        return targets, warnings

    quotes_by_connector = {c: {_quote_of(p) for p in discovered[c]} for c in available}
    all_quotes = set().union(*quotes_by_connector.values())

    problems: List[str] = []
    for quote in quote_assets:
        supporting = [c for c in available if quote in quotes_by_connector[c]]
        unsupported = [c for c in available if quote not in quotes_by_connector[c]]
        if not supporting:
            hint = difflib.get_close_matches(quote, sorted(all_quotes), n=1, cutoff=0.75)
            suggestion = f" Did you mean {hint[0]}?" if hint else ""
            problems.append(f"{quote} is not a quote asset on {', '.join(available)}.{suggestion}")
            for c in unsupported:
                problems.append(f"{c} quote assets: {_top_quotes(discovered[c])}")
            continue
        for c in unsupported:
            problems.append(f"{quote} is not available on {c} (its quote assets: {_top_quotes(discovered[c])}). "
                            f"Fetching {quote} pairs from {', '.join(supporting)} only.")

    wanted = set(quote_assets)
    targets = [(c, pair) for c in available for pair in discovered[c] if _quote_of(pair) in wanted]
    if not targets:
        raise ValueError("No trading pairs match the selected quote asset(s) "
                         f"{', '.join(quote_assets)} on the selected exchange(s):\n- "
                         + "\n- ".join(warnings + problems))
    return targets, warnings + problems


# ---------------------------------------------------------------------------------------------
# Fetching
# ---------------------------------------------------------------------------------------------

def _gap_note(connector_name: str, trading_pair: str, timestamps: List[float]):
    if len(timestamps) <= 1:
        return
    diffs = [b - a for a, b in zip(timestamps, timestamps[1:])]
    if any(d <= 0 for d in diffs):
        logger.debug(f"{connector_name} ({trading_pair}): candles are not sorted ascending by timestamp")
    elif any(d != INTERVAL_SECONDS for d in diffs):
        logger.debug(f"{connector_name} ({trading_pair}): candles are not equidistant — there may be missing days")


def _skip_redundant_requests(candle: CandlesBase, start_time: int):
    """
    get_historical_candles() requests the first day again after a response that already reaches it.
    Once a response reaches start_time, answer further fetches with no candles, which ends its loop.
    A response that starts later may have been truncated by the exchange, so fetching then continues.
    """
    original_fetch_candles = candle.fetch_candles
    reached_start = False

    async def fetch_candles(*args, **kwargs):
        nonlocal reached_start
        if reached_start:
            return np.empty((0, len(candle.columns)))
        candles = await original_fetch_candles(*args, **kwargs)
        reached_start = len(candles) > 0 and candles[0][0] <= start_time
        return candles

    candle.fetch_candles = fetch_candles


async def fetch_connector_volumes(connector_name: str, trading_pair: str,
                                  months: List[Tuple[int, int, str]],
                                  budget: Optional[_ConnectorBudget] = None) -> List[VolumeResult]:
    overall_start = min(start for start, _, _ in months)
    overall_end = max(end for _, end, _ in months)
    max_records = max(150, len(months) * 31 + 5)

    config = CandlesConfig(connector=connector_name, trading_pair=trading_pair,
                           interval=INTERVAL, max_records=max_records)
    candle = CandlesFactory.get_candle(config)
    _install_log_filter(candle)
    if budget is not None:
        budget.attach(candle)
    _skip_redundant_requests(candle, overall_start)
    historical_config = HistoricalCandlesConfig(
        connector_name=connector_name,
        trading_pair=trading_pair,
        interval=INTERVAL,
        start_time=overall_start,
        end_time=overall_end,
    )
    candles_df = await candle.get_historical_candles(historical_config)
    if candles_df is None or candles_df.empty:
        raise _NoCandleData("no candle data returned for the requested months")

    candles_df = candles_df.drop_duplicates(subset=["timestamp"]).sort_values("timestamp")
    _gap_note(connector_name, trading_pair, candles_df["timestamp"].astype(float).tolist())

    results: List[VolumeResult] = []
    for start_time, end_time, label in months:
        month_df = candles_df[(candles_df["timestamp"] >= start_time) & (candles_df["timestamp"] <= end_time)]
        if month_df.empty:
            results.append(VolumeResult(connector=connector_name, trading_pair=trading_pair,
                                        month=label, error="no candle data for month"))
            continue

        base_volume_sum = float(month_df["volume"].sum())
        quote_col = month_df["quote_asset_volume"]
        quote_volume = None if (quote_col == 0).all() and base_volume_sum > 0 else float(quote_col.sum())

        results.append(VolumeResult(
            connector=connector_name,
            trading_pair=trading_pair,
            month=label,
            base_volume=base_volume_sum,
            quote_volume=quote_volume,
            days_with_data=int(len(month_df)),
            days_in_month=_days_in_month(label),
        ))
    return results


def _backoff_seconds(attempt: int) -> float:
    return min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * 2 ** (attempt - 1)) + random.uniform(0, 1)


async def _fetch_pair(budget: _ConnectorBudget, global_semaphore: asyncio.Semaphore,
                      connector_name: str, trading_pair: str,
                      months: List[Tuple[int, int, str]]) -> List[VolumeResult]:
    transient_attempts = 0
    rate_limit_retries = 0
    while True:
        if budget.stop_reason:
            return _error_results(connector_name, trading_pair, months, budget.stop_reason)
        await budget.wait_for_cooldown()

        async with budget.semaphore:
            await budget.wait_for_cooldown()
            if budget.stop_reason:
                return _error_results(connector_name, trading_pair, months, budget.stop_reason)
            async with global_semaphore:
                if budget.stop_reason:
                    return _error_results(connector_name, trading_pair, months, budget.stop_reason)
                if budget.cooling_down():
                    continue 
                try:
                    results = await asyncio.wait_for(
                        fetch_connector_volumes(connector_name, trading_pair, months, budget),
                        PAIR_TIMEOUT_SECONDS,
                    )
                    budget.on_success()
                    return results
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    error = exc

        kind, status = _classify(error)
        last_error = (f"timed out after {PAIR_TIMEOUT_SECONDS}s"
                      if isinstance(error, asyncio.TimeoutError) and not str(error)
                      else _short_error(error))

        if kind == NO_DATA:
            budget.on_response()
            return _error_results(connector_name, trading_pair, months, last_error)
        if kind == PERMANENT:
            if status is not None:
                budget.on_response()
            budget.log_permanent_failure(trading_pair, error, status)
            return _error_results(connector_name, trading_pair, months, last_error)
        if kind == BLOCKED:
            budget.stop(f"stopped calling {connector_name}: the exchange refused access (HTTP {status}), "
                        f"which usually means a temporary IP ban or block; try again later")
            return _error_results(connector_name, trading_pair, months, budget.stop_reason)
        if kind == RATE_LIMITED:
            budget.on_rate_limited()
            rate_limit_retries += 1
            if rate_limit_retries > MAX_RATE_LIMIT_RETRIES_PER_PAIR:
                return _error_results(connector_name, trading_pair, months,
                                      f"gave up after {rate_limit_retries} rate-limited attempts")
            continue

        transient_attempts += 1
        budget.on_transient_failure(last_error)
        if budget.stop_reason:
            return _error_results(connector_name, trading_pair, months, budget.stop_reason)
        if transient_attempts >= MAX_TRANSIENT_ATTEMPTS:
            return _error_results(connector_name, trading_pair, months,
                                  f"gave up after {transient_attempts} attempts: {last_error}")
        await asyncio.sleep(_backoff_seconds(transient_attempts))


async def fetch_all(targets: List[Tuple[str, str]],
                    months: List[Tuple[int, int, str]],
                    deadline: Optional[float] = None) -> List[VolumeResult]:
    if not targets:
        return []
    budgets = {connector: _ConnectorBudget(connector) for connector, _ in targets}
    global_semaphore = asyncio.Semaphore(GLOBAL_CONCURRENCY)
    total = len(targets)
    done = 0
    next_report = max(1, total // 10)
    started = time.monotonic()

    async def _tracked(connector_name: str, trading_pair: str) -> List[VolumeResult]:
        nonlocal done, next_report
        results = await _fetch_pair(budgets[connector_name], global_semaphore, connector_name, trading_pair, months)
        done += 1
        if done >= next_report or done == total:
            logger.info(f"Monthly volume progress: {done}/{total} pairs ({time.monotonic() - started:.0f}s)")
            next_report = done + max(1, total // 10)
        return results

    tasks: List[asyncio.Task] = []
    token = _IN_MONTHLY_VOLUME_RUN.set(True)
    try:
        tasks = [asyncio.ensure_future(_tracked(connector, pair)) for connector, pair in targets]
        timeout = None if deadline is None else max(0.0, deadline - time.monotonic())
        _, pending = await asyncio.wait(tasks, timeout=timeout)
        if pending:
            logger.warning(f"Monthly volume: run time limit reached with {len(pending)}/{total} pairs unfinished; "
                           f"returning partial results")
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
    except BaseException:
        for task in tasks:
            task.cancel()
        raise
    finally:
        _IN_MONTHLY_VOLUME_RUN.reset(token)

    nested = [
        _error_results(connector, pair, months, "not fetched: the run reached its time limit")
        if task.cancelled() else task.result()
        for (connector, pair), task in zip(targets, tasks)
    ]

    for budget in budgets.values():
        if budget.rate_limited_responses:
            logger.info(f"{budget.connector}: {budget.rate_limited_responses} rate-limited response(s) this run")
    return [result for sublist in nested for result in sublist]


# ---------------------------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------------------------

CSV_COLUMNS = ["connector", "trading_pair", "quote_asset", "month", "base_volume", "quote_volume",
               "days_with_data", "days_in_month", "status", "error"]


def _output_dir() -> str:
    configured = os.environ.get("MONTHLY_VOLUME_OUTPUT_DIR", "").strip()
    if configured:
        return os.path.abspath(configured)
    if os.path.isdir(os.path.join("bots", "data")):
        return os.path.abspath(os.path.join("bots", "data", "monthly_volume"))
    return os.path.abspath(os.path.join("data", "monthly_volume"))


def _sort_key(r: VolumeResult):
    return (r.month or "", r.quote_volume if r.quote_volume is not None else -1.0)


def _write_csv(all_results: List[VolumeResult], directory: str) -> str:
    os.makedirs(directory, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = os.path.join(directory, f"monthly_volume_{stamp}_{uuid.uuid4().hex[:8]}.csv")
    tmp_path = path + ".tmp"
    ordered = sorted((r for r in all_results if r.ok), key=_sort_key, reverse=True) + \
        sorted((r for r in all_results if not r.ok), key=lambda r: (r.connector, r.trading_pair, r.month or ""))
    try:
        with open(tmp_path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(CSV_COLUMNS)
            for r in ordered:
                writer.writerow([
                    r.connector, r.trading_pair, r.quote_asset, r.month or "",
                    "" if r.base_volume is None else r.base_volume,
                    "" if r.quote_volume is None else r.quote_volume,
                    "" if r.days_with_data is None else r.days_with_data,
                    "" if r.days_in_month is None else r.days_in_month,
                    "ok" if r.ok else "failed",
                    r.error or "",
                ])
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise
    _prune_old_csvs(directory)
    return path


def _prune_old_csvs(directory: str):
    try:
        files = [os.path.join(directory, name) for name in os.listdir(directory)
                 if name.startswith("monthly_volume_") and name.endswith(".csv")]
        files.sort(key=os.path.getmtime, reverse=True)
        for stale in files[KEEP_CSV_FILES:]:
            os.remove(stale)
    except OSError as exc:
        logger.warning(f"Could not prune old monthly volume CSVs in {directory}: {exc}")


def _row(r: VolumeResult) -> Dict[str, Any]:
    return {
        "connector": r.connector,
        "trading_pair": r.trading_pair,
        "quote_asset": r.quote_asset,
        "month": r.month,
        "base_volume": r.base_volume,
        "quote_volume": r.quote_volume,
    }


def _build_payload(all_results: List[VolumeResult], targets: List[Tuple[str, str]],
                   months: List[Tuple[int, int, str]], warnings: List[str],
                   csv_path: Optional[str], duration: float) -> Dict[str, Any]:
    ok = sorted((r for r in all_results if r.ok), key=_sort_key, reverse=True)
    failed = [r for r in all_results if not r.ok]

    warnings = list(warnings)
    if failed:
        reasons = Counter(r.error for r in failed)
        summary = "; ".join(f"{count}× {reason}" for reason, count in reasons.most_common(5))
        more = len(reasons) - 5
        warnings.append(f"{len(failed)} pair-month result(s) had no volume: {summary}"
                        + (f"; +{more} other reason(s)" if more > 0 else "")
                        + (" (full list in the emailed CSV)" if csv_path else ""))
    partial = sum(1 for r in ok if r.days_with_data is not None and r.days_in_month is not None
                  and r.days_with_data < r.days_in_month)
    if partial:
        warnings.append(f"{partial} result(s) cover fewer days than the full month"
                        + (" (see days_with_data in the emailed CSV)" if csv_path else "") + "; "
                        f"the pair may have been listed, delisted or halted during the month")

    return {
        "summary": {
            "months": ", ".join(label for _, _, label in months),
            "connectors": ", ".join(sorted({c for c, _ in targets})),
            "pairs_requested": len(targets),
            "pairs_with_volume": len({(r.connector, r.trading_pair) for r in ok}),
            "results": len(ok),
            "failed_results": len(failed),
            "duration_seconds": round(duration, 1),
        },
        "warnings": warnings,
        "artifacts": [csv_path] if csv_path else [],
        "delete_artifacts_after_email": True,
        "rows": [_row(r) for r in ok],
        "failures": [
            {"connector": r.connector, "trading_pair": r.trading_pair, "month": r.month, "error": r.error}
            for r in failed[:MAX_FAILURES_IN_RESULT]
        ],
    }


def _format_quote(value: Optional[float]) -> str:
    return f"{value:,.2f}" if value is not None else "-"


def _print_results(all_results: List[VolumeResult]):
    ok = sorted((r for r in all_results if r.ok), key=_sort_key, reverse=True)
    failed = [r for r in all_results if not r.ok]

    print("\nMonthly volume\n")
    print(f"{'connector':<22}{'pair':<16}{'base_volume':>20}{'quote_volume':>22}{'days':>8}{'month':>10}")
    for r in ok:
        days = f"{r.days_with_data}/{r.days_in_month}"
        print(f"{r.connector:<22}{r.trading_pair:<16}{r.base_volume:>20,.4f}"
              f"{_format_quote(r.quote_volume):>22}{days:>8}{r.month:>10}")

    if failed:
        print(f"\n{len(failed)} result(s) skipped:")
        for r in failed:
            print(f"  {r.connector} ({r.trading_pair}, {r.month}): {r.error}")


def _print_summary(all_results: List[VolumeResult]):
    sums: Dict[Tuple[str, str], Dict[str, float]] = {}
    for r in all_results:
        if not r.ok:
            continue
        key = (r.connector, r.trading_pair)
        totals = sums.setdefault(key, {"base_volume": 0.0, "quote_volume": 0.0, "quote_volume_count": 0, "months": 0})
        totals["base_volume"] += r.base_volume
        if r.quote_volume is not None:
            totals["quote_volume"] += r.quote_volume
            totals["quote_volume_count"] += 1
        totals["months"] += 1

    rows = sorted(sums.items(), key=lambda item: item[1]["quote_volume"], reverse=True)

    month_counts = {int(v["months"]) for _, v in rows}
    if not month_counts:
        span = "0"
    elif len(month_counts) == 1:
        span = str(next(iter(month_counts)))
    else:
        span = f"{min(month_counts)}-{max(month_counts)}"
    print(f"\nSum per connector (see 'months' column; {span} month(s) summed)\n")
    print(f"{'connector':<22}{'pair':<16}{'months':>8}{'base_volume':>20}{'quote_volume':>22}")
    for (connector, trading_pair), totals in rows:
        quote_volume = f"{totals['quote_volume']:,.2f}" if totals["quote_volume_count"] else "-"
        print(f"{connector:<22}{trading_pair:<16}{totals['months']:>8}"
              f"{totals['base_volume']:>20,.4f}{quote_volume:>22}")


def _build_targets(connectors: List[str], trading_pairs: List[str]) -> List[Tuple[str, str]]:
    return [(connector, trading_pair) for connector in connectors for trading_pair in trading_pairs]


# ---------------------------------------------------------------------------------------------
# Script
# ---------------------------------------------------------------------------------------------

class MonthlyVolume:
    _logger: Optional[logging.Logger] = None

    @classmethod
    def logger(cls) -> logging.Logger:
        if cls._logger is None:
            cls._logger = logging.getLogger(__name__)
        return cls._logger

    def __init__(self, config: Optional[MonthlyVolumeConfig] = None):
        if config is None:
            config = MonthlyVolumeConfig()

        connectors = _split_csv(config.connectors)
        unknown = [c for c in connectors if c not in SUPPORTED_CONNECTORS]
        if unknown:
            raise ValueError(f"Unsupported connector(s): {', '.join(unknown)}. "
                             f"Supported: {', '.join(SUPPORTED_CONNECTORS)}")
        self.connectors: List[str] = connectors or list(SUPPORTED_CONNECTORS)

        self.trading_pairs: List[str] = _split_csv(config.trading_pairs)
        invalid_pairs = [p for p in self.trading_pairs if not re.fullmatch(r"[^-\s]+-[^-\s]+", p)]
        if invalid_pairs:
            raise ValueError(f"Invalid trading pair(s): {', '.join(invalid_pairs)}. Use BASE-QUOTE, e.g. BTC-USDT")

        if not self.trading_pairs and len(connectors) != 1:
            chosen = f"{len(connectors)} are selected: {', '.join(connectors)}" if connectors else "none is selected"
            raise ValueError(f"Select exactly one exchange when trading pairs is empty ({chosen}). "
                             f"To use several exchanges, enter the trading pairs.")

        self.quote_assets: List[str] = [q.upper() for q in _split_csv(config.quote_assets)]
        invalid_quotes = [q for q in self.quote_assets if not re.fullmatch(r"[A-Z0-9]+", q)]
        if invalid_quotes:
            raise ValueError(f"Invalid quote asset(s): {', '.join(invalid_quotes)}. Use symbols like USDT, INR, USDC")

        self.months: int = config.months

        self.wants_output_files: Callable[[], bool] = lambda: False

    async def _resolve_targets(self) -> Tuple[List[Tuple[str, str]], List[str]]:
        warnings: List[str] = []
        if self.trading_pairs:
            if self.quote_assets:
                warnings.append("Quote assets are only used when trading pairs is empty; "
                                "fetching the trading pairs given instead.")
            targets = _build_targets(self.connectors, self.trading_pairs)
        else:
            self.logger().info(f"Listing trading pairs on {len(self.connectors)} exchange(s)...")
            outcomes = await asyncio.gather(*(_discover_trading_pairs(c) for c in self.connectors),
                                            return_exceptions=True)
            discovered: Dict[str, List[str]] = {}
            errors: Dict[str, str] = {}
            for connector, outcome in zip(self.connectors, outcomes):
                if isinstance(outcome, asyncio.CancelledError):
                    raise outcome
                if isinstance(outcome, _DiscoveryError):
                    errors[connector] = str(outcome)
                elif isinstance(outcome, BaseException):
                    errors[connector] = f"failed to list trading pairs: {_short_error(outcome)}"
                else:
                    discovered[connector] = outcome
            targets, plan_warnings = _plan_targets(self.connectors, discovered, errors, self.quote_assets)
            warnings.extend(plan_warnings)

        if len(targets) > MAX_PAIRS_PER_RUN:
            per_connector = Counter(c for c, _ in targets)
            breakdown = ", ".join(f"{c} {n}" for c, n in per_connector.most_common())
            raise ValueError(f"This selection is {len(targets)} exchange/pair combinations, above the limit of "
                             f"{MAX_PAIRS_PER_RUN} per run ({breakdown}). Narrow it with quote assets, "
                             f"fewer exchanges or explicit trading pairs.")
        return targets, warnings

    async def run_once(self, close_shared_session: bool = False, print_output: bool = False) -> Dict[str, Any]:
        """
        Fetch monthly volume for the configured connectors/trading pairs and return a summary, warnings,
        the volume rows and (capped) failures. A CSV is made only when the result will be emailed.
        """
        started = time.monotonic()
        months = _last_n_months(self.months)
        try:
            targets, warnings = await self._resolve_targets()
            self.logger().info(
                f"Fetching {len(months)} month(s) of volume for {len(targets)} connector/pair combination(s) "
                f"(rate limit share {', '.join(f'{c} {_rate_limit_share_pct(c):g}%' for c in self.connectors)}; {PER_CONNECTOR_CONCURRENCY} parallel per exchange)..."
            )
            all_results = await fetch_all(targets, months,
                                          deadline=started + RUN_TIMEOUT_SECONDS - RUN_DEADLINE_MARGIN_SECONDS)

            csv_path: Optional[str] = None
            if self.wants_output_files():
                directory = _output_dir()
                try:
                    csv_path = await asyncio.to_thread(_write_csv, all_results, directory)
                except OSError as exc:
                    warnings.append(f"Could not write the CSV to {directory}: {exc}")
                    self.logger().warning(f"Could not write monthly volume CSV to {directory}: {exc}")

            if print_output:
                _print_results(all_results)
                _print_summary(all_results)
                for warning in warnings:
                    print(f"\nWARNING: {warning}")

            return _build_payload(all_results, targets, months, warnings, csv_path, time.monotonic() - started)
        finally:
            if close_shared_session:
                await ConnectionsFactory().close()


def _create_config_from_args(connectors: str, trading_pairs: str, quote_assets: str, months: int) -> MonthlyVolumeConfig:
    return MonthlyVolumeConfig(
        connectors=connectors,
        trading_pairs=trading_pairs,
        quote_assets=quote_assets,
        months=months,
    )


def main():
    parser = argparse.ArgumentParser(
        description="Fetch monthly trading volume for trading pairs across connectors "
                    "supported by hummingbot's candles data feed."
    )
    parser.add_argument(
        "--connectors",
        default="",
        help=f"Comma-separated connector names to include (default: all {len(SUPPORTED_CONNECTORS)} supported: "
             f"{', '.join(SUPPORTED_CONNECTORS)})",
    )
    parser.add_argument(
        "--trading-pairs", "--trading_pairs",
        dest="trading_pairs",
        default="BTC-USDT",
        help="Comma-separated trading pairs to fetch for each connector, e.g. BTC-USDT,ETH-USDT. "
             "Pass an empty string to fetch every pair listed on an exchange (requires exactly one connector).",
    )
    parser.add_argument(
        "--quote-assets", "--quote_assets",
        dest="quote_assets",
        default="",
        help="When --trading-pairs is empty, only fetch pairs quoted in these assets, e.g. USDT,INR",
    )
    parser.add_argument(
        "--months",
        type=int,
        default=1,
        help="Number of most recent full calendar months to fetch (default: 1)",
    )
    parser.add_argument("--once", action="store_true", help=argparse.SUPPRESS)

    args = parser.parse_args()

    if args.months < 1:
        parser.error("--months must be >= 1")

    config = _create_config_from_args(
        connectors=args.connectors,
        trading_pairs=args.trading_pairs,
        quote_assets=args.quote_assets,
        months=args.months,
    )
    try:
        mv = MonthlyVolume(config=config)
    except ValueError as exc:
        parser.error(str(exc))

    try:
        asyncio.run(mv.run_once(close_shared_session=True, print_output=True))
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(2)
    except KeyboardInterrupt:
        print("Interrupted, exiting")


if __name__ == "__main__":
    """
    Run standalone, e.g.:
    python -m hummingbot.scripts.monthly_volume --connectors binance,coindcx --trading-pairs BTC-USDT --months 2
    python -m hummingbot.scripts.monthly_volume --connectors coindcx --trading-pairs "" --quote-assets INR
    """
    main()
