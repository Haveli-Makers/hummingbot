import asyncio
import json
import time
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set

import aiohttp
import socketio

from hummingbot.connector.exchange.coindcx import coindcx_constants as CONSTANTS, coindcx_web_utils as web_utils
from hummingbot.connector.exchange.coindcx.coindcx_order_book import CoinDCXOrderBook
from hummingbot.connector.exchange.coindcx.coindcx_utils import coindcx_pair_to_hb_pair
from hummingbot.core.data_type.order_book import OrderBook
from hummingbot.core.data_type.order_book_message import OrderBookMessage
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory

if TYPE_CHECKING:
    from hummingbot.connector.exchange.coindcx.coindcx_exchange import CoinDCXExchange


def unwrap_frame(message: Any) -> Optional[Dict[str, Any]]:
    """
    Returns the body of a CoinDCX Socket.IO message as a dict, or None if it has none.

    CoinDCX sends every message as {"event": ..., "data": "<JSON text>"}: "data" is a JSON string, not an object.
    A dict in "data", or a bare body, is accepted too.
    """
    if isinstance(message, str):
        try:
            message = json.loads(message)
        except ValueError:
            return None
    if not isinstance(message, dict):
        return None
    body = message.get("data", message)
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except ValueError:
            return None
    return body if isinstance(body, dict) else None


class CoinDCXAPIOrderBookDataSource(OrderBookTrackerDataSource):
    """
    Data source for CoinDCX order book and trade data.

    The order book is built from the stream's depth-snapshot messages, which carry the top ORDER_BOOK_DEPTH levels per
    side. CoinDCX sends one about every 3 seconds per pair, right after a depth-update of the same version. The
    depth-updates are not used: OrderBookTracker re-applies its window of past diffs on top of every snapshot, which
    can put back levels that are gone.
    """

    # A pair whose stream sends no depth-snapshot for this long has its order book read from REST, and again every
    # this many seconds until the stream sends it again (see listen_for_order_book_snapshots). CoinDCX sends one about
    # every 3 s per pair, quiet markets included.
    FULL_ORDER_BOOK_RESET_DELTA_SECONDS = 10
    # OrderBookTracker reads the last traded price of each pair without a recent trade, and reads again at once while a
    # pair is missing from the answer. A pair CoinDCX's ticker doesn't list (new, delisted or suspended) would have it
    # read the ticker back to back, so after an answer that leaves a pair out the next read waits until this many
    # seconds after it.
    LAST_TRADED_PRICE_RETRY_DELAY = 5.0
    # A connection with no message at all for this long is stuck, and is dropped so that it reconnects. Seen through a
    # proxy on 28 Nov 2026: the stream went quiet for about 15 s before the connection dropped by itself.
    STREAM_SILENCE_TIMEOUT = 15.0
    # OrderBookTracker reads each pair's first order book once, at start, and never again if that read fails: the
    # connector would then never be ready. So get_new_order_book tries up to FIRST_ORDER_BOOK_ATTEMPTS times, waiting
    # FIRST_ORDER_BOOK_RETRY_DELAY seconds after the first failure and twice as long after each next one.
    FIRST_ORDER_BOOK_ATTEMPTS = 5
    FIRST_ORDER_BOOK_RETRY_DELAY = 1.0

    def __init__(self,
                 trading_pairs: List[str],
                 connector: 'CoinDCXExchange',
                 api_factory: WebAssistantsFactory,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN,
                 proxy_url: Optional[str] = None):
        super().__init__(trading_pairs)
        self._connector = connector
        self._snapshot_messages_queue_key = CONSTANTS.DEPTH_SNAPSHOT_EVENT_TYPE
        self._trade_messages_queue_key = CONSTANTS.TRADE_EVENT_TYPE
        self._diff_messages_queue_key = CONSTANTS.DIFF_EVENT_TYPE
        self._domain = domain
        self._api_factory = api_factory
        self._proxy_url = proxy_url
        # The proxied aiohttp session of the current connection, if there is a proxy. Closed in _disconnect.
        self._http_session: Optional[aiohttp.ClientSession] = None
        self._client: Optional[socketio.AsyncClient] = None
        # Trades name the market by its pair code ("I-SOL_INR"); depth messages use its symbol ("SOLINR"). Filled in
        # as the channels are joined, from the connector's pair codes.
        self._pair_code_to_trading_pair: Dict[str, str] = {}
        self._unknown_symbols: Set[str] = set()
        self._last_message_time = 0.0
        # When each pair's order book last came, from the stream or (tried) from REST; see
        # listen_for_order_book_snapshots. Pairs whose stream has stopped sending them, warned about once.
        self._last_snapshot_time: Dict[str, float] = {}
        self._stalled_pairs: Set[str] = set()
        # See LAST_TRADED_PRICE_RETRY_DELAY. Pairs the ticker had no price for, warned about once.
        self._next_last_traded_price_read = 0.0
        self._pairs_without_last_price: Set[str] = set()

    async def get_last_traded_prices(self,
                                     trading_pairs: List[str],
                                     domain: Optional[str] = None) -> Dict[str, float]:
        """
        Each pair's last traded price, from CoinDCX's ticker. A pair the ticker has no price for is left out, and the
        next read then waits (see LAST_TRADED_PRICE_RETRY_DELAY).
        """
        wait = self._next_last_traded_price_read - self._time()
        if wait > 0:
            await self._sleep(wait)
        prices = await self._connector.get_last_traded_prices(trading_pairs=trading_pairs)
        missing = [trading_pair for trading_pair in trading_pairs if trading_pair not in prices]
        if missing:
            self._next_last_traded_price_read = self._time() + self.LAST_TRADED_PRICE_RETRY_DELAY
            newly_missing = [trading_pair for trading_pair in missing if trading_pair not in self._pairs_without_last_price]
            if newly_missing:
                self.logger().warning(f"CoinDCX's ticker has no last traded price for {', '.join(newly_missing)}. "
                                      f"Reading it again every {self.LAST_TRADED_PRICE_RETRY_DELAY:g} s; meanwhile the "
                                      f"last price comes from the trade stream only.")
        self._pairs_without_last_price = (self._pairs_without_last_price | set(missing)) - set(prices)
        return prices

    async def get_new_order_book(self, trading_pair: str) -> OrderBook:
        """
        The pair's order book read over REST, retried when the read fails (see FIRST_ORDER_BOOK_ATTEMPTS). On
        2026-11-27 a proxy reset a few connections while the bot started; one of them was this read, and the connector
        never became ready.
        """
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
        coindcx_pair = await self._connector.exchange_pair_code(trading_pair)

        params = {
            "pair": coindcx_pair
        }

        rest_assistant = await self._api_factory.get_rest_assistant()
        data = await rest_assistant.execute_request(
            url=web_utils.public_rest_url(path_url=CONSTANTS.ORDER_BOOK_PATH_URL, domain=self._domain),
            params=params,
            method=RESTMethod.GET,
            throttler_limit_id=CONSTANTS.ORDER_BOOK_PATH_URL,
        )

        return data

    async def listen_for_order_book_snapshots(self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue):
        """
        Passes on the stream's depth snapshots, and reads from REST the order book of each pair that has had none for
        FULL_ORDER_BOOK_RESET_DELTA_SECONDS. The base class waits for a snapshot of any pair instead, so a pair whose
        channel went quiet while the others kept streaming would never be refreshed.
        """
        message_queue = self._message_queue[self._snapshot_messages_queue_key]
        while True:
            try:
                wait = self._seconds_until_an_order_book_is_stale()
                if wait > 0:
                    try:
                        snapshot_event = await asyncio.wait_for(message_queue.get(), timeout=wait)
                    except asyncio.TimeoutError:
                        continue
                    await self._parse_order_book_snapshot_message(raw_message=snapshot_event, message_queue=output)
                else:
                    await self._refresh_stale_order_books(output)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().exception("Unexpected error when processing public order book snapshots from exchange")
                await self._sleep(1.0)

    def _seconds_until_an_order_book_is_stale(self) -> float:
        """
        How long until a pair has had no order book for FULL_ORDER_BOOK_RESET_DELTA_SECONDS; 0 if one already has.
        A pair counts from the first time it is checked here.
        """
        now = self._time()
        last_times = [self._last_snapshot_time.setdefault(trading_pair, now) for trading_pair in self._trading_pairs]
        if not last_times:
            return float(self.FULL_ORDER_BOOK_RESET_DELTA_SECONDS)
        return max(0.0, min(last_times) + self.FULL_ORDER_BOOK_RESET_DELTA_SECONDS - now)

    async def _refresh_stale_order_books(self, output: asyncio.Queue):
        """
        Reads from REST the order book of each pair that has had none for FULL_ORDER_BOOK_RESET_DELTA_SECONDS. A failed
        read is tried again after that long too, not at once.
        """
        now = self._time()
        for trading_pair in list(self._trading_pairs):
            silent_for = now - self._last_snapshot_time.setdefault(trading_pair, now)
            if silent_for < self.FULL_ORDER_BOOK_RESET_DELTA_SECONDS:
                continue
            if trading_pair not in self._stalled_pairs:
                self._stalled_pairs.add(trading_pair)
                self.logger().warning(
                    f"CoinDCX's stream sent no {trading_pair} order book for {silent_for:.0f} s. Reading it from REST "
                    f"every {self.FULL_ORDER_BOOK_RESET_DELTA_SECONDS:g} s until the stream sends it again.")
            self._last_snapshot_time[trading_pair] = now
            try:
                output.put_nowait(await self._order_book_snapshot(trading_pair=trading_pair))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.logger().warning(f"Could not read the {trading_pair} order book from REST: {str(e) or type(e).__name__}. "
                                      f"Trying again in {self.FULL_ORDER_BOOK_RESET_DELTA_SECONDS:g} s.")

    async def listen_for_subscriptions(self):
        """
        Connects to Socket.IO and subscribes to order book and trade channels.
        """
        while True:
            try:
                self._client = self._build_client()
                await self._client.connect(CONSTANTS.WSS_URL, transports=["websocket"])
                await self._subscribe_channels(self._client)
                self.logger().info("Subscribed to public order book and trade channels")
                self._last_message_time = time.time()
                helpers = [asyncio.create_task(self._ping_task())]
                if self._trading_pairs:
                    helpers.append(asyncio.create_task(self._watch_for_silence(self._client)))
                try:
                    await self._client.wait()
                finally:
                    for helper in helpers:
                        helper.cancel()
                        try:
                            await helper
                        except asyncio.CancelledError:
                            pass
            except asyncio.CancelledError:
                await self._disconnect()
                raise
            except Exception:
                self.logger().exception("Unexpected error occurred when listening to order book streams. Retrying in 5 seconds...")
                await self._disconnect()
                await asyncio.sleep(5.0)
            finally:
                await self._disconnect()
                await asyncio.sleep(1.0)

    def _build_client(self) -> socketio.AsyncClient:
        """
        Build Socket.IO client with event handlers for order book snapshots and trades.
        """
        self._http_session = web_utils.build_proxy_session(self._proxy_url)
        client = socketio.AsyncClient(
            logger=False,
            reconnection=False,
            http_session=self._http_session,
        )

        @client.event
        async def connect():
            self.logger().info("Connected to CoinDCX order book stream")

        @client.event
        async def disconnect():
            self.logger().warning("CoinDCX order book stream disconnected")

        @client.on(CONSTANTS.DEPTH_SNAPSHOT_EVENT_TYPE)
        async def on_depth_snapshot(message):
            self._queue_message(message, self._snapshot_messages_queue_key)

        @client.on(CONSTANTS.TRADE_EVENT_TYPE)
        async def on_new_trade(message):
            self._queue_message(message, self._trade_messages_queue_key)

        return client

    def _queue_message(self, message: Any, queue_key: str):
        """
        Queue the message body for the base class's listen_for_* loop, which parses it. Queueing an already parsed
        message would get it parsed twice and dropped.
        """
        self._last_message_time = time.time()
        body = unwrap_frame(message)
        if body is None:
            self.logger().debug(f"Ignoring CoinDCX stream message without a JSON body: {message!r}")
            return
        self._message_queue[queue_key].put_nowait(body)

    async def _watch_for_silence(self, client: socketio.AsyncClient):
        """
        Drops the connection once it has sent nothing for STREAM_SILENCE_TIMEOUT seconds, so that it reconnects.
        """
        while True:
            await self._sleep(1.0)
            silent_for = time.time() - self._last_message_time
            if silent_for >= self.STREAM_SILENCE_TIMEOUT:
                self.logger().warning(f"CoinDCX order book stream sent nothing for {silent_for:.0f} s; reconnecting.")
                await client.disconnect()
                return

    async def _disconnect(self):
        """
        Disconnect the Socket.IO client and clean up resources.
        """
        if self._client is not None:
            try:
                await self._client.disconnect()
            except Exception:
                self.logger().debug("CoinDCX order book stream disconnect failed", exc_info=True)
            self._client = None
        if self._http_session is not None:
            # engine.io never closes a session it was given.
            await self._http_session.close()
            self._http_session = None

    async def _subscribe_channels(self, client: socketio.AsyncClient):
        """
        Subscribe to order book and trade channels for all trading pairs. The channels are named by the market's
        pair code from markets_details ("I-ETH_INR", "B-BTC_USDT"), as CoinDCX's docs say.
        """
        for trading_pair in self._trading_pairs:
            coindcx_pair = await self._connector.exchange_pair_code(trading_pair)
            self._pair_code_to_trading_pair[coindcx_pair] = trading_pair
            orderbook_channel = f"{coindcx_pair}@orderbook@{CONSTANTS.ORDER_BOOK_DEPTH}"
            trades_channel = f"{coindcx_pair}@trades"
            await client.emit("join", {"channelName": orderbook_channel})
            await asyncio.sleep(0.05)
            await client.emit("join", {"channelName": trades_channel})
            await asyncio.sleep(0.05)

    async def _connected_websocket_assistant(self):
        """
        Placeholder for websocket assistant connection.
        CoinDCX uses Socket.IO instead of traditional WebSocket.
        """
        pass

    async def _order_book_snapshot(self, trading_pair: str) -> OrderBookMessage:
        """
        Fetch and create an order book snapshot message for the trading pair.
        """
        snapshot: Dict[str, Any] = await self._request_order_book_snapshot(trading_pair)
        snapshot_timestamp: float = time.time()
        # The REST book has no "vs" sequence; the default (timestamp ms) would exceed every stream "vs" and make
        # the tracker reject all diffs, so start from 0 and let streamed depth-snapshots take over.
        snapshot.setdefault("vs", 0)
        snapshot_msg: OrderBookMessage = CoinDCXOrderBook.snapshot_message_from_exchange(
            snapshot,
            snapshot_timestamp,
            metadata={"trading_pair": trading_pair}
        )
        return snapshot_msg

    async def _parse_trade_message(self, raw_message: Dict[str, Any], message_queue: asyncio.Queue):
        """
        Parse and enqueue a trade message from the exchange.
        """
        trading_pair = await self._trading_pair_for(raw_message.get("s"))
        if trading_pair is not None:
            message_queue.put_nowait(CoinDCXOrderBook.trade_message_from_exchange(
                raw_message, {"trading_pair": trading_pair}))

    async def _parse_order_book_snapshot_message(self, raw_message: Dict[str, Any], message_queue: asyncio.Queue):
        """
        Parse and enqueue an order book snapshot message from the stream.
        """
        trading_pair = await self._trading_pair_for(raw_message.get("s"))
        if trading_pair is not None:
            message_queue.put_nowait(CoinDCXOrderBook.snapshot_message_from_exchange(
                raw_message, time.time(), {"trading_pair": trading_pair}))
            self._last_snapshot_time[trading_pair] = self._time()
            if trading_pair in self._stalled_pairs:
                self._stalled_pairs.discard(trading_pair)
                self.logger().info(f"CoinDCX's stream is sending the {trading_pair} order book again.")

    async def _trading_pair_for(self, symbol: Optional[str]) -> Optional[str]:
        """
        Map a stream message's "s" to a trading pair. It is a pair code ("I-SOL_INR") on trades and a market symbol
        ("SOLINR") on depth messages. Returns None for markets it can't map, with one warning per symbol.
        """
        if not symbol:
            return None
        trading_pair = self._pair_code_to_trading_pair.get(symbol)
        if trading_pair is None and "-" in symbol and "_" in symbol:
            # A pair code of a channel not joined yet: "I-SOL_INR" is SOL-INR, if that is one of this source's pairs.
            from_code = coindcx_pair_to_hb_pair(symbol)
            trading_pair = from_code if from_code in self._trading_pairs else None
        if trading_pair is None:
            try:
                trading_pair = await self._connector.trading_pair_associated_to_exchange_symbol(symbol=symbol)
            except KeyError:
                if symbol not in self._unknown_symbols:
                    self._unknown_symbols.add(symbol)
                    self.logger().warning(f"Ignoring CoinDCX market data for unknown symbol {symbol}.")
                return None
        return trading_pair

    async def _parse_order_book_snapshot_message(self, raw_message: Dict[str, Any], message_queue: asyncio.Queue):
        """
        Parse and enqueue a streamed depth-snapshot (sent about once a second) to resync the local book.
        """
        trading_pair = await self._trading_pair_for_symbol(self._symbol_of(raw_message))
        if trading_pair:
            message_queue.put_nowait(CoinDCXOrderBook.snapshot_message_from_exchange(
                raw_message, time.time(), {"trading_pair": trading_pair}))

    @staticmethod
    def _symbol_of(raw_message: Dict[str, Any]) -> str:
        symbol = raw_message.get("s") or raw_message.get("symbol") or ""
        if not symbol and "@orderbook" in raw_message.get("channel", ""):
            symbol = raw_message["channel"].split("@")[0]
        return symbol

    async def _ping_task(self):
        """
        Periodically send ping messages to keep the WebSocket connection alive.
        """
        try:
            while True:
                await asyncio.sleep(CONSTANTS.WS_HEARTBEAT_TIME_INTERVAL)
                if self._client and self._client.connected:
                    try:
                        await self._client.emit("ping", {"data": "Ping message"})
                    except Exception as e:
                        self.logger().debug(f"Error sending ping: {e}")
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self.logger().debug(f"Ping task error: {e}")
