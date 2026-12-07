import asyncio
import logging
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, Tuple

from hummingbot.connector.exchange.wazirx import wazirx_constants as CONSTANTS, wazirx_web_utils as web_utils
from hummingbot.connector.exchange.wazirx.wazirx_utils import exchange_time_seconds, stream_symbol
from hummingbot.core.data_type.common import TradeType
from hummingbot.core.data_type.order_book import OrderBook
from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.web_assistant.connections.data_types import RESTMethod, WSJSONRequest
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.core.web_assistant.ws_assistant import WSAssistant
from hummingbot.logger import HummingbotLogger

if TYPE_CHECKING:
    from hummingbot.connector.exchange.wazirx.wazirx_exchange import WazirxExchange

DEPTH_STREAM_SUFFIX = CONSTANTS.DEPTH_STREAM.format(symbol="")
TRADES_STREAM_SUFFIX = CONSTANTS.TRADES_STREAM.format(symbol="")


def as_number(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


class WazirxAPIOrderBookDataSource(OrderBookTrackerDataSource):
    """
    WazirX order books and trades from the websocket market stream, with REST as the backup.

    Each pair's book comes from its <symbol>@depth20@100ms stream: a full top-20 book, not a diff, that WazirX sends
    when the book changes and about every 10 s when it doesn't. Each message is applied as a snapshot. Trades come
    from <symbol>@trades.

    REST reads each book every REST_CHECK_INTERVAL seconds as a check; a read the stream overtook while it was in
    flight is dropped. A book the stream hasn't sent for PUBLIC_STREAM_SILENCE_S is read every STALE_BOOK_REST_INTERVAL
    seconds instead, until the stream sends it again. A connection silent that long is dropped and reconnected.
    """

    _logger: Optional[HummingbotLogger] = None

    # OrderBookTracker reads each pair's first order book once, at start, and never again if that read fails: the
    # connector would then never be ready. So get_new_order_book tries up to FIRST_ORDER_BOOK_ATTEMPTS times, waiting
    # FIRST_ORDER_BOOK_RETRY_DELAY seconds after the first failure and twice as long after each next one.
    FIRST_ORDER_BOOK_ATTEMPTS = 5
    FIRST_ORDER_BOOK_RETRY_DELAY = 1.0
    # A connection that was subscribed is reconnected this many seconds after it ends.
    RECONNECT_AFTER_DROP_DELAY = 1.0

    def __init__(self,
                 trading_pairs: Optional[List[str]] = None,
                 connector: Optional["WazirxExchange"] = None,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN,
                 api_factory: Optional[WebAssistantsFactory] = None):
        super().__init__(trading_pairs or [])
        self._connector = connector
        self._api_factory = api_factory
        self._domain = domain
        self._pair_by_symbol: Dict[str, str] = {stream_symbol(pair): pair for pair in self._trading_pairs}
        self._unknown_symbols: Set[str] = set()
        self._last_update_ids: Dict[str, int] = {}
        # When the stream last sent each pair's book, and when REST was last asked for it (time.time()).
        self._book_from_stream_at: Dict[str, float] = {}
        self._book_from_rest_at: Dict[str, float] = {}
        self._failing_rest_pairs: Set[str] = set()
        # Each pair's last trade price, and when it was learned (see get_last_traded_prices).
        self._last_trade_prices: Dict[str, Tuple[float, float]] = {}
        self._stream_up = False
        self._subscribed_at: Optional[float] = None  # when WazirX accepted the current connection's subscription
        self._connected_at = 0.0
        self._last_message_at = 0.0
        self._ended_because: Optional[str] = None

    async def get_last_traded_prices(self, trading_pairs: List[str], domain: Optional[str] = None) -> Dict[str, float]:
        """
        Each pair's last trade price. A price the trade stream keeps current is answered from memory; the others are
        read over REST in one call, which raises if it can't answer for every pair (OrderBookTracker retries later).
        """
        prices = {pair: self._last_trade_prices[pair][0] for pair in trading_pairs if self._stream_keeps_price(pair)}
        missing = [pair for pair in trading_pairs if pair not in prices]
        if missing:
            asked_at = self._time()
            from_rest = await self._connector.get_last_traded_prices(trading_pairs=missing)
            for pair, price in from_rest.items():
                self._remember_last_price(pair, price, asked_at)
            prices.update(from_rest)
        return prices

    def _stream_keeps_price(self, trading_pair: str) -> bool:
        """
        Whether the pair's remembered last price is still its last: learned while the current connection was
        subscribed (so a newer trade would have come through it), and the connection is still sending the pair's data.
        """
        learned = self._last_trade_prices.get(trading_pair)
        if learned is None or not self._stream_up or self._subscribed_at is None or learned[1] < self._subscribed_at:
            return False
        return self._time() - self._book_from_stream_at.get(trading_pair, 0.0) < CONSTANTS.PUBLIC_STREAM_SILENCE_S

    def _remember_last_price(self, trading_pair: str, price: Any, learned_at: float):
        known = self._last_trade_prices.get(trading_pair)
        if known is None or known[1] <= learned_at:
            self._last_trade_prices[trading_pair] = (float(price), learned_at)

    async def get_new_order_book(self, trading_pair: str) -> OrderBook:
        """The pair's order book read over REST, retried when the read fails (see FIRST_ORDER_BOOK_ATTEMPTS)."""
        attempts = max(1, self.FIRST_ORDER_BOOK_ATTEMPTS)
        delay = self.FIRST_ORDER_BOOK_RETRY_DELAY
        for attempt in range(1, attempts + 1):
            try:
                return await super().get_new_order_book(trading_pair)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                error = str(e) or type(e).__name__
                if attempt == attempts:
                    self.logger().error(f"Could not get the {trading_pair} order book after {attempts} attempts: "
                                        f"{error}. At start, this leaves the connector not ready until it restarts "
                                        f"(stop, then start).")
                    raise
                self.logger().warning(f"Could not get the {trading_pair} order book (attempt {attempt} of {attempts}): "
                                      f"{error}. Retrying in {delay:g} s.")
                await self._sleep(delay)
                delay *= 2

    async def _request_order_book_snapshot(self, trading_pair: str) -> Dict[str, Any]:
        rest_assistant = await self._api_factory.get_rest_assistant()
        return await rest_assistant.execute_request(
            url=web_utils.public_rest_url(path_url=CONSTANTS.DEPTH_PATH_URL, domain=self._domain),
            params={"symbol": stream_symbol(trading_pair), "limit": str(CONSTANTS.ORDER_BOOK_DEPTH)},
            method=RESTMethod.GET,
            throttler_limit_id=CONSTANTS.DEPTH_PATH_URL,
        )

    async def _order_book_snapshot(self, trading_pair: str) -> OrderBookMessage:
        """The pair's book read over REST. Raises if the answer has no book: an empty book would wipe the real one."""
        self._book_from_rest_at[trading_pair] = self._time()
        snapshot = await self._request_order_book_snapshot(trading_pair)
        bids = snapshot.get("bids") if isinstance(snapshot, dict) else None
        asks = snapshot.get("asks") if isinstance(snapshot, dict) else None
        if not isinstance(bids, list) or not isinstance(asks, list):
            raise IOError(f"Unexpected WazirX order book for {trading_pair}: {str(snapshot)[:200]}")
        return self._snapshot_message(trading_pair, bids, asks)

    def _snapshot_message(self, trading_pair: str, bids: List[Any], asks: List[Any]) -> OrderBookMessage:
        now = self._time()
        return OrderBookMessage(OrderBookMessageType.SNAPSHOT, {
            "trading_pair": trading_pair,
            "update_id": self._next_update_id(trading_pair, now),
            "bids": bids,
            "asks": asks,
        }, timestamp=now)

    def _next_update_id(self, trading_pair: str, now: float) -> int:
        """
        A new id for each of the pair's books, increasing whichever source it comes from. The stream's "E" can't serve:
        it is in seconds and stays the same while the book doesn't change, and a book sent again is still news (the
        book is current).
        """
        update_id = max(int(now * 1e3), self._last_update_ids.get(trading_pair, 0) + 1)
        self._last_update_ids[trading_pair] = update_id
        return update_id

    # ------------------------------------------------------------------------------------------ the stream

    async def listen_for_subscriptions(self):
        """
        Keeps the market stream connected: connects, subscribes to each pair's book and trades, and queues the
        messages until the connection ends, then reconnects. A connection WazirX accepted the subscription on is
        reconnected after RECONNECT_AFTER_DROP_DELAY; one that failed before that is retried after WS_RECONNECT_DELAY,
        doubled after each next failure up to WS_MAX_RECONNECT_DELAY.
        """
        failures = 0
        while True:
            ws: Optional[WSAssistant] = None
            reason = "WazirX closed the connection"
            self._subscribed_at = None
            self._ended_because = None
            try:
                ws = await self._connected_websocket_assistant()
                await self._subscribe_channels(ws)
                await self._process_websocket_messages(websocket_assistant=ws)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                reason = str(e) or type(e).__name__
            finally:
                await self._on_order_stream_interruption(websocket_assistant=ws)
            reason = self._ended_because or reason
            if self._subscribed_at is not None:
                failures = 0
                delay = self.RECONNECT_AFTER_DROP_DELAY
                lasted = self._time() - self._connected_at
                if lasted >= CONSTANTS.WS_CONNECTION_LIFETIME - 60:
                    self.logger().info(f"The WazirX market stream closed after {lasted / 60:.0f} minutes, as WazirX "
                                       f"closes every connection after 30; reconnecting.")
                else:
                    self.logger().warning(f"The WazirX market stream stopped after {lasted:.0f} s ({reason}); "
                                          f"reconnecting.")
            else:
                failures += 1
                delay = min(CONSTANTS.WS_RECONNECT_DELAY * 2 ** (failures - 1), CONSTANTS.WS_MAX_RECONNECT_DELAY)
                self.logger().warning(f"Could not connect to the WazirX market stream ({reason}); retrying in "
                                      f"{delay:g} s. Order books are read over REST meanwhile.")
            await self._sleep(delay)

    async def _connected_websocket_assistant(self) -> WSAssistant:
        ws = await self._api_factory.get_ws_assistant()
        await ws.connect(ws_url=CONSTANTS.WSS_URL, ping_timeout=CONSTANTS.WS_HEARTBEAT_TIME_INTERVAL)
        self._connected_at = self._time()
        return ws

    async def _subscribe_channels(self, ws: WSAssistant):
        """Subscribes to every pair's book and trades in one message (WazirX allows 5 messages a second)."""
        streams = [stream.format(symbol=stream_symbol(pair)) for pair in self._trading_pairs
                   for stream in (CONSTANTS.DEPTH_STREAM, CONSTANTS.TRADES_STREAM)]
        if streams:
            await ws.send(WSJSONRequest(payload={"event": CONSTANTS.WS_SUBSCRIBE_EVENT, "streams": streams}))
            self.logger().info(f"Subscribing to the WazirX order book and trade streams of "
                               f"{', '.join(self._trading_pairs)}.")

    async def _process_websocket_messages(self, websocket_assistant: WSAssistant):
        """Queues the stream's books and trades until the connection ends; pings it, and drops it when it goes silent."""
        self._stream_up = True
        self._last_message_at = self._time()
        helpers = [asyncio.create_task(self._ping_loop(websocket_assistant)),
                   asyncio.create_task(self._watch_for_silence(websocket_assistant))]
        try:
            async for ws_response in websocket_assistant.iter_messages():
                data = ws_response.data
                if not isinstance(data, dict):
                    continue
                now = self._time()
                self._last_message_at = now
                channel = self._channel_originating_message(event_message=data)
                if channel == self._snapshot_messages_queue_key:
                    body = data.get("data")
                    pair = self._pair_for_symbol(body.get("s") if isinstance(body, dict) else None)
                    if pair is not None:
                        self._book_from_stream_at[pair] = now
                        self._message_queue[channel].put_nowait(data)
                elif channel == self._trade_messages_queue_key:
                    self._message_queue[channel].put_nowait(data)
                else:
                    await self._process_message_for_unknown_channel(
                        event_message=data, websocket_assistant=websocket_assistant)
        finally:
            self._stream_up = False
            for helper in helpers:
                helper.cancel()
            await asyncio.gather(*helpers, return_exceptions=True)

    def _channel_originating_message(self, event_message: Dict[str, Any]) -> str:
        stream = event_message.get("stream")
        if not isinstance(stream, str):
            return ""
        if stream.endswith(DEPTH_STREAM_SUFFIX):
            return self._snapshot_messages_queue_key
        if stream.endswith(TRADES_STREAM_SUFFIX):
            return self._trade_messages_queue_key
        return ""

    async def _process_message_for_unknown_channel(self, event_message: Dict[str, Any],
                                                   websocket_assistant: WSAssistant):
        """The control messages: the subscription's acknowledgement and errors. "connected" and pongs need nothing."""
        event = event_message.get("event")
        if event == CONSTANTS.WS_SUBSCRIBED_EVENT:
            self._subscribed_at = self._time()
            self.logger().debug(f"WazirX accepted the market stream subscription: {event_message.get('data')}")
        elif event == CONSTANTS.WS_ERROR_EVENT:
            self.logger().warning(f"The WazirX market stream reported an error: {event_message.get('data')}")

    async def _ping_loop(self, websocket_assistant: WSAssistant):
        """Sends {"event": "ping"} every WS_PING_INTERVAL seconds: its pong shows the connection is alive."""
        while True:
            await self._sleep(CONSTANTS.WS_PING_INTERVAL)
            try:
                await websocket_assistant.send(WSJSONRequest(payload={"event": CONSTANTS.WS_PING_EVENT}))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # the connection is closing; reading it ends the session
                self.logger().debug(f"Could not ping the WazirX market stream: {e}")
                return

    async def _watch_for_silence(self, websocket_assistant: WSAssistant):
        """Drops the connection once it has sent nothing, not even a pong, for PUBLIC_STREAM_SILENCE_S seconds."""
        while True:
            await self._sleep(1.0)
            silent_for = self._time() - self._last_message_at
            if silent_for >= CONSTANTS.PUBLIC_STREAM_SILENCE_S:
                self._ended_because = f"it sent nothing for {silent_for:.0f} s"
                try:
                    await websocket_assistant.disconnect()
                except Exception as e:
                    self.logger().debug(f"Could not close the silent WazirX market stream: {e}")
                return

    def _pair_for_symbol(self, symbol: Any) -> Optional[str]:
        """The trading pair of a stream message's symbol, or None (warned once) for a symbol of no pair here."""
        if not isinstance(symbol, str):
            return None
        pair = self._pair_by_symbol.get(symbol.lower())
        if pair is None and symbol not in self._unknown_symbols:
            self._unknown_symbols.add(symbol)
            self.logger().warning(f"Ignoring WazirX market data for {symbol}, which isn't one of this connector's "
                                  f"pairs.")
        return pair

    # ------------------------------------------------------------------------------------------ messages

    async def listen_for_order_book_snapshots(self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue):
        """Passes the stream's books on as snapshots, and runs the REST backup (see _rest_backup_loop)."""
        backup = safe_ensure_future(self._rest_backup_loop())
        message_queue = self._message_queue[self._snapshot_messages_queue_key]
        try:
            while True:
                raw_message = await message_queue.get()
                try:
                    await self._parse_order_book_snapshot_message(raw_message=raw_message, message_queue=output)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self.logger().exception("Unexpected error when processing a WazirX order book.")
        finally:
            backup.cancel()

    async def _parse_order_book_snapshot_message(self, raw_message: Any, message_queue: asyncio.Queue):
        if isinstance(raw_message, OrderBookMessage):  # a book read over REST (_read_backup_snapshot)
            message_queue.put_nowait(raw_message)
            return
        body = raw_message.get("data") if isinstance(raw_message, dict) else None
        if not isinstance(body, dict):
            return
        pair = self._pair_for_symbol(body.get("s"))
        bids, asks = body.get("b"), body.get("a")
        if pair is not None and isinstance(bids, list) and isinstance(asks, list):
            message_queue.put_nowait(self._snapshot_message(pair, bids, asks))

    async def _parse_trade_message(self, raw_message: Dict[str, Any], message_queue: asyncio.Queue):
        """One message can hold several trades; they are passed on oldest first."""
        body = raw_message.get("data") if isinstance(raw_message, dict) else None
        trades = body.get("trades") if isinstance(body, dict) else None
        if not isinstance(trades, list):
            return
        received_at = self._time()
        rows = [trade for trade in trades
                if isinstance(trade, dict) and trade.get("p") is not None and trade.get("q") is not None]
        for trade in sorted(rows, key=lambda row: (exchange_time_seconds(row.get("E")) or 0.0, as_number(row.get("t")))):
            pair = self._pair_for_symbol(trade.get("s"))
            if pair is None:
                continue
            timestamp = exchange_time_seconds(trade.get("E")) or received_at
            message_queue.put_nowait(OrderBookMessage(OrderBookMessageType.TRADE, {
                "trading_pair": pair,
                "trade_type": float(self._taker_side(trade).value),
                "trade_id": trade.get("t"),
                "update_id": int(timestamp * 1e3),
                "price": trade["p"],
                "amount": trade["q"],
            }, timestamp=timestamp))
            self._remember_last_price(pair, trade["p"], received_at)

    @staticmethod
    def _taker_side(trade: Dict[str, Any]) -> TradeType:
        """The side that took: "m" says whether the buyer was the maker. "S" (to be dropped, says WazirX) is a fallback."""
        buyer_is_maker = trade.get("m")
        if isinstance(buyer_is_maker, bool):
            return TradeType.SELL if buyer_is_maker else TradeType.BUY
        return TradeType.SELL if str(trade.get("S") or "").lower() in ("sell", "ask") else TradeType.BUY

    # ------------------------------------------------------------------------------------------ REST backup

    async def _rest_backup_loop(self):
        """
        Reads each pair's book over REST every REST_CHECK_INTERVAL seconds, or every STALE_BOOK_REST_INTERVAL seconds
        while the stream hasn't sent it for PUBLIC_STREAM_SILENCE_S (the stream is down, or only that pair is quiet).
        """
        started = self._time()
        for pair in self._trading_pairs:
            self._book_from_rest_at.setdefault(pair, started)
        while True:
            await self._sleep(1.0)
            for pair in self._trading_pairs:
                try:
                    if self._rest_read_due(pair):
                        await self._read_backup_snapshot(pair)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self.logger().exception(f"Unexpected error in the REST backup of the {pair} order book.")

    def _rest_read_due(self, trading_pair: str) -> bool:
        now = self._time()
        stale = now - self._book_from_stream_at.get(trading_pair, 0.0) >= CONSTANTS.PUBLIC_STREAM_SILENCE_S
        interval = CONSTANTS.STALE_BOOK_REST_INTERVAL if stale else CONSTANTS.REST_CHECK_INTERVAL
        return now - self._book_from_rest_at.get(trading_pair, 0.0) >= interval

    async def _read_backup_snapshot(self, trading_pair: str) -> str:
        """
        Reads the pair's book over REST and queues it behind the stream's, unless the stream sent the pair's book
        while the read was in flight: that book is newer. Returns "used", "skipped" or "failed".
        """
        sent_at = self._time()
        try:
            message = await self._order_book_snapshot(trading_pair)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if trading_pair not in self._failing_rest_pairs:
                self._failing_rest_pairs.add(trading_pair)
                self.logger().warning(f"Could not read the {trading_pair} order book over REST: "
                                      f"{str(e) or type(e).__name__}. Retrying.")
            return "failed"
        if trading_pair in self._failing_rest_pairs:
            self._failing_rest_pairs.discard(trading_pair)
            self.logger().info(f"The {trading_pair} order book is read over REST again.")
        if self._book_from_stream_at.get(trading_pair, 0.0) >= sent_at:
            return "skipped"
        self._message_queue[self._snapshot_messages_queue_key].put_nowait(message)
        return "used"

    @classmethod
    def logger(cls) -> HummingbotLogger:
        if cls._logger is None:
            cls._logger = logging.getLogger(HummingbotLogger.logger_name_for_class(cls))
        return cls._logger
