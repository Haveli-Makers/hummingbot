import asyncio
import logging
import random
import time
from typing import Any, Dict, List, Optional, Set, Tuple

import aiohttp

from hummingbot.connector.exchange.zebpay import zebpay_web_utils as exchange_web_utils
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.network_iterator import NetworkStatus
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.web_assistant.connections.data_types import RESTRequest
from hummingbot.core.web_assistant.rest_pre_processors import RESTPreProcessorBase
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.data_feed.candles_feed.candles_base import CandlesBase
from hummingbot.data_feed.candles_feed.zebpay_spot_candles import constants as CONSTANTS
from hummingbot.logger import HummingbotLogger


class ZebpayUserAgentRESTPreProcessor(RESTPreProcessorBase):
    """Injects a browser-like User-Agent so Zebpay's WAF does not reject requests with HTTP 403."""

    async def pre_process(self, request: RESTRequest) -> RESTRequest:
        headers = dict(request.headers or {})
        headers.setdefault("User-Agent", CONSTANTS.USER_AGENT)
        request.headers = headers
        return request

_PROXIED_CONNECTIONS: Dict[Tuple[asyncio.AbstractEventLoop, str], Any] = {}


class _ZebpayProxyConnections:
    """
    REST connections for the Zebpay candles feeds.
    """

    @staticmethod
    def _factory():
        proxy_url = exchange_web_utils.resolve_proxy_url()
        if not proxy_url:
            return exchange_web_utils._build_connections_factory(None)
        loop = asyncio.get_running_loop()
        for key in [key for key in _PROXIED_CONNECTIONS if key[0].is_closed()]:
            del _PROXIED_CONNECTIONS[key]
        key = (loop, proxy_url)
        if key not in _PROXIED_CONNECTIONS:
            _PROXIED_CONNECTIONS[key] = exchange_web_utils._build_connections_factory(proxy_url)
        return _PROXIED_CONNECTIONS[key]

    async def get_rest_connection(self):
        return await self._factory().get_rest_connection()

    async def get_ws_connection(self):
        return await self._factory().get_ws_connection()

    async def close(self):
        pass


def _retryable_errors() -> Tuple[type, ...]:
    """
    Errors worth retrying a kline request on: any aiohttp client error (connection,
    payload, disconnect, ...), timeouts, OS-level socket errors (which also cover
    RESTAssistant's IOError on a non-2xx status) and every python_socks proxy error.
    python_socks' ProxyConnectionError/ProxyTimeoutError are OSErrors, but its plain
    ProxyError (e.g. proxy refused or auth failed mid-session) is not.
    """
    errors: Tuple[type, ...] = (aiohttp.ClientError, asyncio.TimeoutError, OSError)
    try:
        from python_socks import ProxyError
    except ImportError: 
        return errors
    return errors + (ProxyError,)


_RETRYABLE_ERRORS = _retryable_errors()

_PROXIED_CONNECTIONS: Dict[Tuple[asyncio.AbstractEventLoop, str], Any] = {}
_PROXIED_USERS: Dict[Tuple[asyncio.AbstractEventLoop, str], Set["_ZebpayProxyConnections"]] = {}


def _discard_on_dead_loop(factory: Any) -> None:
    """
    Release the sessions of a factory whose event loop is already closed.
    """
    for attr in ("_shared_client", "_ws_independent_session"):
        session = getattr(factory, attr, None)
        if session is None or session.closed:
            continue
        connector = session.connector
        session.detach()
        if connector is not None:
            try:
                connector._close()  
            except Exception:
                logging.getLogger(__name__).debug("Error releasing a dead-loop Zebpay proxy connector.", exc_info=True)
        setattr(factory, attr, None)


def _prune_dead_loops() -> None:
    for key in [key for key in _PROXIED_CONNECTIONS if key[0].is_closed()]:
        _discard_on_dead_loop(_PROXIED_CONNECTIONS.pop(key))
        _PROXIED_USERS.pop(key, None)


async def close_proxied_connections() -> None:
    """
    Shutdown hook: close every shared Zebpay candles proxy session on the running
    loop (and release those left on closed loops), whoever is still using them.
    """
    _prune_dead_loops()
    loop = asyncio.get_running_loop()
    for key in [key for key in _PROXIED_CONNECTIONS if key[0] is loop]:
        factory = _PROXIED_CONNECTIONS.pop(key)
        _PROXIED_USERS.pop(key, None)
        try:
            await factory.close()
        except Exception:
            logging.getLogger(__name__).warning("Error closing a Zebpay candles proxy session.", exc_info=True)


class _ZebpayProxyConnections:
    """
    REST connections for the Zebpay candles feeds. Feeds on one loop going through
    the same proxy share one session; it is closed when the last of them closes.
    """

    def _factory(self):
        proxy_url = exchange_web_utils.resolve_proxy_url()
        if not proxy_url:
            return exchange_web_utils._build_connections_factory(None)
        _prune_dead_loops()
        key = (asyncio.get_running_loop(), proxy_url)
        if key not in _PROXIED_CONNECTIONS:
            _PROXIED_CONNECTIONS[key] = exchange_web_utils._build_connections_factory(proxy_url)
        _PROXIED_USERS.setdefault(key, set()).add(self)
        return _PROXIED_CONNECTIONS[key]

    async def get_rest_connection(self):
        return await self._factory().get_rest_connection()

    async def get_ws_connection(self):
        return await self._factory().get_ws_connection()

    async def close(self):
        _prune_dead_loops()
        loop = asyncio.get_running_loop()
        for key in [key for key, users in _PROXIED_USERS.items() if key[0] is loop and self in users]:
            users = _PROXIED_USERS[key]
            users.discard(self)
            if users:
                continue
            del _PROXIED_USERS[key]
            factory = _PROXIED_CONNECTIONS.pop(key, None)
            if factory is not None:
                try:
                    await factory.close()
                except Exception:
                    logging.getLogger(__name__).warning("Error closing a Zebpay candles proxy session.", exc_info=True)


class ZebpaySpotCandles(CandlesBase):
    _logger: Optional[HummingbotLogger] = None

    @classmethod
    def logger(cls) -> HummingbotLogger:
        if cls._logger is None:
            cls._logger = logging.getLogger(__name__)
        return cls._logger

    def __init__(self, trading_pair: str, interval: str = "1m", max_records: int = 150):
        super().__init__(trading_pair, interval, max_records)
        self._api_factory = WebAssistantsFactory(
            throttler=AsyncThrottler(rate_limits=self.rate_limits),
            connections_factory=_ZebpayProxyConnections(),
            rest_pre_processors=[ZebpayUserAgentRESTPreProcessor()],
        )
        self._polling_task: Optional[asyncio.Task] = None
        self._historical_fill_task: Optional[asyncio.Task] = None
        self._is_running = False
        self._shutdown_event = asyncio.Event()
        self._historical_fill_in_progress = False

    @property
    def name(self) -> str:
        return f"zebpay_{self._trading_pair}"

    @property
    def rest_url(self) -> str:
        return CONSTANTS.REST_URL

    @property
    def wss_url(self):
        return None

    @property
    def health_check_url(self) -> str:
        return CONSTANTS.REST_URL + CONSTANTS.HEALTH_CHECK_ENDPOINT

    @property
    def candles_url(self) -> str:
        return CONSTANTS.REST_URL + CONSTANTS.CANDLES_ENDPOINT

    @property
    def candles_endpoint(self) -> str:
        return CONSTANTS.CANDLES_ENDPOINT

    @property
    def candles_max_result_per_rest_request(self) -> int:
        return max(1, CONSTANTS.MAX_RESULTS_PER_CANDLESTICK_REST_REQUEST // self._resample_ratio)

    @property
    def rate_limits(self):
        return CONSTANTS.RATE_LIMITS

    @property
    def intervals(self):
        return CONSTANTS.INTERVALS

    def _resolve_native_interval(self) -> str:
        """
        Resolve the largest Zebpay-native interval (CONSTANTS.NATIVE_INTERVALS) that
        evenly divides self.interval, so it can be fetched and resampled client-side.
        """
        target_seconds = self.interval_in_seconds
        for native in CONSTANTS.NATIVE_INTERVALS:
            native_seconds = self.get_seconds_from_interval(native)
            if native_seconds <= target_seconds and target_seconds % native_seconds == 0:
                return native
        raise ValueError(
            f"Zebpay cannot provide '{self.interval}' candles: its API only supports "
            f"{CONSTANTS.NATIVE_INTERVALS} as base intervals, and none of them evenly "
            f"divide '{self.interval}'."
        )

    @property
    def _native_interval(self) -> str:
        return self._resolve_native_interval()

    @property
    def _resample_ratio(self) -> int:
        return self.interval_in_seconds // self.get_seconds_from_interval(self._native_interval)

    async def check_network(self) -> NetworkStatus:
        rest_assistant = await self._api_factory.get_rest_assistant()
        await rest_assistant.execute_request(
            url=self.health_check_url,
            throttler_limit_id=CONSTANTS.HEALTH_CHECK_ENDPOINT,
        )
        return NetworkStatus.CONNECTED

    def get_exchange_trading_pair(self, trading_pair: str) -> str:
        return trading_pair.upper()

    async def fetch_candles(self,
                            start_time: Optional[int] = None,
                            end_time: Optional[int] = None,
                            limit: Optional[int] = None):
        for attempt in range(CONSTANTS.CONNECTION_RETRIES + 1):
            try:
                return await super().fetch_candles(start_time=start_time, end_time=end_time, limit=limit)
            except _RETRYABLE_ERRORS as e:
                if attempt == CONSTANTS.CONNECTION_RETRIES:
                    raise
                self.logger().warning(f"Zebpay kline request failed ({type(e).__name__}: {e}); retrying.")
                await self._sleep(self._retry_delay(attempt))

    @staticmethod
    def _retry_delay(attempt: int) -> float:
        """Linear backoff with full jitter, so feeds sharing a proxy don't retry in lockstep."""
        return CONSTANTS.RETRY_BASE_DELAY * (attempt + 1) * random.uniform(0.5, 1.5)

    async def fill_historical_candles(self):
        if self._historical_fill_in_progress:
            return
        self._historical_fill_in_progress = True
        try:
            await self._ws_candle_available.wait()
            iteration = 0
            max_iterations = 20
            while not self.ready and len(self._candles) > 0 and iteration < max_iterations:
                iteration += 1
                try:
                    oldest_timestamp = self._candles[0][0]
                    missing_records = self._candles.maxlen - len(self._candles)
                    if missing_records <= 0:
                        break
                    end_timestamp = oldest_timestamp - self.interval_in_seconds
                    start_timestamp = end_timestamp - (missing_records * self.interval_in_seconds)
                    candles_np = await self.fetch_candles(
                        start_time=start_timestamp,
                        end_time=end_timestamp + self.interval_in_seconds,
                    )
                    real_candles = candles_np.tolist() if candles_np.size > 0 else []
                    filled = self._fill_historical_gaps_with_heartbeats(
                        real_candles, start_timestamp, end_timestamp
                    )
                    if not filled:
                        break
                    candles_to_add = (
                        filled[-missing_records:]
                        if len(filled) > missing_records
                        else filled
                    )
                    for candle in reversed(candles_to_add):
                        self._candles.appendleft(candle)
                    await self._sleep(0.1)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.logger().exception(
                        f"Error during historical fill iteration {iteration}: {e}"
                    )
                    await self._sleep(1.0)
        finally:
            self._historical_fill_in_progress = False

    def _fill_historical_gaps_with_heartbeats(
        self, candles: List[List[float]], start_timestamp: float, end_timestamp: float
    ) -> List[List[float]]:
        fallback_close = self._candles[0][4] if self._candles else 0.0

        candle_map = {
            self._round_timestamp_to_interval_multiple(c[0]): c
            for c in candles
        }

        result: List[List[float]] = []
        current_ts = float(self._round_timestamp_to_interval_multiple(start_timestamp))
        prev_close = fallback_close
        interval_count = 0

        while current_ts <= end_timestamp and interval_count < 1000:
            if current_ts in candle_map:
                candle = candle_map[current_ts]
                result.append(candle)
                prev_close = candle[4]
            else:
                result.append(
                    [current_ts, prev_close, prev_close, prev_close, prev_close,
                     0.0, 0.0, 0.0, 0.0, 0.0]
                )
            current_ts += self.interval_in_seconds
            interval_count += 1

        return result

    async def start_network(self):
        await self.stop_network()
        await self.initialize_exchange_data()
        self._is_running = True
        self._shutdown_event.clear()
        self._polling_task = asyncio.create_task(self._polling_loop())

    async def stop_network(self):
        if self._polling_task and not self._polling_task.done():
            self._is_running = False
            self._shutdown_event.set()
            try:
                await asyncio.wait_for(self._polling_task, timeout=10.0)
            except asyncio.TimeoutError:
                self._polling_task.cancel()
                try:
                    await self._polling_task
                except asyncio.CancelledError:
                    pass
        self._polling_task = None
        self._is_running = False
        if self._historical_fill_task and not self._historical_fill_task.done():
            self._historical_fill_task.cancel()
            try:
                await self._historical_fill_task
            except asyncio.CancelledError:
                pass
        self._historical_fill_task = None
        self._historical_fill_in_progress = False
        try:
            await self._api_factory.close()
        except Exception:
            self.logger().warning("Error closing the Zebpay candles connections.", exc_info=True)

    def _get_rest_candles_params(
        self,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> dict:
        now = int(self._time())
        native_seconds = self.get_seconds_from_interval(self._native_interval)
        native_limit = (limit or CONSTANTS.MAX_RESULTS_PER_CANDLESTICK_REST_REQUEST) * self._resample_ratio
        native_limit = min(native_limit, CONSTANTS.MAX_RESULTS_PER_CANDLESTICK_REST_REQUEST)

        resolved_end_time = end_time if end_time else now
        resolved_start_time = start_time if start_time else resolved_end_time - native_seconds * native_limit

        params: dict = {
            "symbol": self._ex_trading_pair,
            "interval": self._native_interval,
            "startTime": int(resolved_start_time * 1000),
            "endTime": int(resolved_end_time * 1000),
        }
        return params

    def _resample_candles(self, native_candles: List[List[float]]) -> List[List[float]]:
        """Aggregate Zebpay's native-interval candles into self.interval bars."""
        if not native_candles or self._native_interval == self.interval:
            return native_candles

        grouped: dict = {}
        for candle in native_candles:
            bucket_ts = self._round_timestamp_to_interval_multiple(candle[0])
            grouped.setdefault(bucket_ts, []).append(candle)

        resampled: List[List[float]] = []
        for bucket_ts in sorted(grouped.keys()):
            bucket = sorted(grouped[bucket_ts], key=lambda c: c[0])
            resampled.append([
                bucket_ts,
                bucket[0][1],
                max(c[2] for c in bucket),
                min(c[3] for c in bucket),
                bucket[-1][4],
                sum(c[5] for c in bucket),
                0.0,
                0.0,
                0.0,
                0.0,
            ])
        return resampled

    def _parse_rest_candles(
        self, data, end_time: Optional[int] = None
    ) -> List[List[float]]:
        if not data:
            return []
        if isinstance(data, dict):
            status_code = data.get("statusCode")
            if status_code is not None and int(status_code) not in (200, 201):
                self.logger().error(
                    f"Zebpay: kline request failed (statusCode={status_code}): "
                    f"{data.get('statusDescription')}"
                )
                return []
            data = data.get("data") or []

        native_candles = []
        for row in data:
            try:
                timestamp = self.ensure_timestamp_in_seconds(row[0])
                native_candles.append([
                    timestamp,
                    float(row[1]),
                    float(row[2]),
                    float(row[3]),
                    float(row[4]),
                    float(row[5]),
                    0.0,
                    0.0,
                    0.0,
                    0.0,
                ])
            except Exception as e:
                self.logger().error(f"Zebpay: error parsing candle row {row}: {e}")
        native_candles.sort(key=lambda x: x[0])

        candles = self._resample_candles(native_candles)
        if end_time:
            candles = [c for c in candles if c[0] <= end_time]
        return candles

    async def listen_for_subscriptions(self):
        if not self._is_running:
            await self.start_network()
        if self._polling_task:
            try:
                await self._polling_task
            except asyncio.CancelledError:
                self.logger().info("Zebpay candles subscription cancelled.")
                raise

    def ws_subscription_payload(self):
        raise NotImplementedError("WebSocket not supported for Zebpay candles; polling is used instead.")

    def _parse_websocket_message(self, data: dict):
        raise NotImplementedError("WebSocket not supported for Zebpay candles; polling is used instead.")

    async def _polling_loop(self):
        try:
            self.logger().info(
                f"Starting Zebpay candles polling for {self._trading_pair} [{self.interval}]"
            )
            await self._initialize_candles()

            while self._is_running and not self._shutdown_event.is_set():
                try:
                    await self._poll_and_update()
                    try:
                        await asyncio.wait_for(
                            self._shutdown_event.wait(),
                            timeout=CONSTANTS.POLL_INTERVAL,
                        )
                        break
                    except asyncio.TimeoutError:
                        continue
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.logger().exception(f"Zebpay candles polling error: {e}")
                    try:
                        await asyncio.wait_for(self._shutdown_event.wait(), timeout=5.0)
                        break
                    except asyncio.TimeoutError:
                        continue
        finally:
            self._is_running = False
            self.logger().info("Zebpay candles polling loop stopped.")

    async def _initialize_candles(self):
        try:
            candles = await self.fetch_candles(
                end_time=int(time.time()),
                limit=10,
            )
            if candles.size > 0:
                self._candles.extend(candles)
                self._ws_candle_available.set()
                self._historical_fill_task = safe_ensure_future(self.fill_historical_candles())
                self.logger().info(
                    f"Zebpay candles seeded with {len(self._candles)} recent candles "
                    f"for {self._trading_pair} [{self.interval}]; backfill scheduled."
                )
        except Exception as e:
            self.logger().error(
                f"Error initialising Zebpay candles for {self._trading_pair}: {e}",
                exc_info=True,
            )

    def _fill_gaps_and_append(self, new_candle: List[float]) -> None:
        """Insert heartbeat candles for any skipped intervals then append new_candle."""
        if not self._candles:
            self._candles.append(new_candle)
            return

        last_ts = self._candles[-1][0]
        new_ts = new_candle[0]
        next_ts = last_ts + self.interval_in_seconds

        while next_ts < new_ts:
            prev = self._candles[-1]
            close_price = prev[4]
            heartbeat = [next_ts, close_price, close_price, close_price, close_price, 0.0, 0.0, 0.0, 0.0, 0.0]
            self._candles.append(heartbeat)
            self.logger().debug(f"Zebpay: inserted heartbeat candle at {next_ts}")
            next_ts += self.interval_in_seconds

        self._candles.append(new_candle)

    def _ensure_heartbeats_to_current_time(self) -> None:
        if not self._candles:
            return
        current_interval_ts = self._round_timestamp_to_interval_multiple(self._time())
        next_ts = self._candles[-1][0] + self.interval_in_seconds
        while next_ts < current_interval_ts:
            prev_close = self._candles[-1][4]
            heartbeat = [next_ts, prev_close, prev_close, prev_close, prev_close,
                         0.0, 0.0, 0.0, 0.0, 0.0]
            self._candles.append(heartbeat)
            self.logger().debug(f"Zebpay: heartbeat candle inserted at {next_ts}")
            next_ts += self.interval_in_seconds

    async def _poll_and_update(self):
        try:
            rest_assistant = await self._api_factory.get_rest_assistant()
            limit = min(10 * self._resample_ratio, CONSTANTS.MAX_RESULTS_PER_CANDLESTICK_REST_REQUEST)
            native_seconds = self.get_seconds_from_interval(self._native_interval)
            now = int(self._time())
            data = await rest_assistant.execute_request(
                url=self.candles_url,
                throttler_limit_id=self._rest_throttler_limit_id,
                params={
                    "symbol": self._ex_trading_pair,
                    "interval": self._native_interval,
                    "startTime": int((now - native_seconds * limit) * 1000),
                    "endTime": int(now * 1000),
                },
                method=self._rest_method,
            )

            candles = self._parse_rest_candles(data)

            if not self._candles:
                if candles:
                    self._candles.append(candles[-1])
                    self._ws_candle_available.set()
                    self._historical_fill_task = safe_ensure_future(self.fill_historical_candles())
                return

            for candle in candles:
                candle_ts = candle[0]
                last_ts = self._candles[-1][0]
                if candle_ts > last_ts:
                    self._fill_gaps_and_append(candle)
                elif candle_ts == last_ts:
                    self._candles[-1] = candle

            self._ensure_heartbeats_to_current_time()

        except Exception as e:
            self.logger().error(f"Zebpay candles poll error: {e}", exc_info=True)
