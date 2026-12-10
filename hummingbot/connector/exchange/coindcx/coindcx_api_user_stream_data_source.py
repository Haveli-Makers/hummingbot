import asyncio
from typing import TYPE_CHECKING, List, Optional, Tuple

import aiohttp
import socketio

from hummingbot.connector.exchange.coindcx import coindcx_constants as CONSTANTS, coindcx_web_utils as web_utils
from hummingbot.connector.exchange.coindcx.coindcx_auth import CoinDCXAuth
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.logger import HummingbotLogger

if TYPE_CHECKING:
    from hummingbot.connector.exchange.coindcx.coindcx_exchange import CoinDCXExchange


class CoinDCXAPIUserStreamDataSource(UserStreamTrackerDataSource):
    """
    CoinDCX user stream uses Socket.IO.
    """

    _logger: Optional[HummingbotLogger] = None

    def __init__(self,
                 auth: CoinDCXAuth,
                 trading_pairs: List[str],
                 connector: 'CoinDCXExchange',
                 api_factory,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN,
                 proxy_url: Optional[str] = None):
        super().__init__()
        self._auth: CoinDCXAuth = auth
        self._domain = domain
        self._connector = connector
        self._api_factory = api_factory
        self._trading_pairs = trading_pairs
        self._proxy_url = proxy_url
        # The proxied aiohttp session of the current connection, if there is a proxy. Closed in _disconnect.
        self._http_session: Optional[aiohttp.ClientSession] = None
        self._client: Optional[socketio.AsyncClient] = None
        self._last_recv_time = 0.0
        # Whether the stream has joined before: a later join is a reconnect, after a gap (see _catch_up_after_gap).
        self._joined_before = False
        self._warned_no_ping_hook = False

    @property
    def last_recv_time(self) -> float:
        """
        When the stream last heard from CoinDCX: the last packet its server sent, a message or an engine.io ping (see
        _note_server_packets), or, while it is connected, the latest time engine.io's heartbeat vouches for (see
        _heartbeat_vouches_for).

        The connector polls REST every 5 s once its user stream has been quiet for a minute, and every 2 minutes
        otherwise. An account with no activity gets no messages, so without the server's pings its healthy stream
        would look dead and keep the fast polling on. Pings this client sends don't count: sending one succeeds even
        on a dead connection.
        """
        return max(self._last_recv_time, self._heartbeat_vouches_for())

    def _heartbeat_vouches_for(self) -> float:
        """
        The latest time engine.io's heartbeat guarantees the server was heard from; 0 if not connected. A fallback
        for when the server's pings can't be seen (see _note_server_packets).

        The server sends a ping every ping_interval seconds and engine.io drops a connection that receives nothing for
        ping_interval + ping_timeout seconds (both values come from the server when the connection opens). So a
        connection that is still up heard from the server within that time. A half-open connection hears nothing and
        is dropped then, and the reconnect has the connector catch up over REST (see _catch_up_after_gap). CoinDCX's
        values (45 s + 60 s, seen live on 8 Dec 2026) add up to more than the connector's minute, so on their own
        they can't keep an idle account off the fast polling.
        """
        if self._client is None or self._client.connected is not True:
            return 0.0
        ping_interval, ping_timeout = self._heartbeat_settings()
        if ping_interval is None or ping_timeout is None:
            return 0.0
        return self._time() - (ping_interval + ping_timeout)

    def _heartbeat_settings(self) -> Tuple[Optional[float], Optional[float]]:
        """The current connection's engine.io ping interval and ping timeout in seconds, as the server set them."""
        eio = getattr(self._client, "eio", None)
        settings = (getattr(eio, "ping_interval", None), getattr(eio, "ping_timeout", None))
        return tuple(value if isinstance(value, (int, float)) else None for value in settings)

    async def listen_for_user_stream(self, output: asyncio.Queue):
        """
        Connect to CoinDCX user stream and listen for account updates.
        """
        while True:
            try:
                self._client = self._build_client(output)
                await self._client.connect(CONSTANTS.WSS_URL, transports=["websocket"])
                ping_interval, ping_timeout = self._heartbeat_settings()
                self.logger().info(f"CoinDCX user stream connected successfully (server heartbeat: a ping every "
                                   f"{ping_interval} s, dropped after {ping_timeout} s more of silence)")
                ping_task = asyncio.create_task(self._ping_task())
                try:
                    await self._client.wait()
                finally:
                    ping_task.cancel()
                    try:
                        await ping_task
                    except asyncio.CancelledError:
                        pass
            except asyncio.CancelledError:
                await self._disconnect()
                raise
            except Exception as e:
                self.logger().warning(f"CoinDCX user stream connection failed: {str(e) or type(e).__name__}. "
                                      f"Retrying in 5 s.")
                await self._disconnect()
                await self._sleep(5.0)
            else:
                await self._disconnect()
                await self._sleep(1.0)

    def _build_client(self, output: asyncio.Queue) -> socketio.AsyncClient:
        """
        Build Socket.IO client with authentication and event handlers.
        """
        self._http_session = web_utils.build_proxy_session(self._proxy_url)
        client = socketio.AsyncClient(
            logger=False,
            reconnection=False,
            http_session=self._http_session,
        )
        self._note_server_packets(client)
        auth_payload = self._auth.generate_ws_auth_payload()

        @client.event
        async def connect():
            await client.emit("join", auth_payload)
            self._last_recv_time = self._time()
            if self._joined_before:
                self._catch_up_after_gap()
            self._joined_before = True

        @client.event
        async def disconnect():
            self.logger().warning("CoinDCX user stream disconnected")

        @client.on(CONSTANTS.BALANCE_UPDATE_EVENT_TYPE)
        async def on_balance(message):
            await self._handle_message(message, CONSTANTS.BALANCE_UPDATE_EVENT_TYPE, output)

        @client.on(CONSTANTS.ORDER_UPDATE_EVENT_TYPE)
        async def on_order(message):
            await self._handle_message(message, CONSTANTS.ORDER_UPDATE_EVENT_TYPE, output)

        @client.on(CONSTANTS.TRADE_UPDATE_EVENT_TYPE)
        async def on_trade(message):
            await self._handle_message(message, CONSTANTS.TRADE_UPDATE_EVENT_TYPE, output)

        @client.on("error")
        async def on_error(message):
            self.logger().warning(f"CoinDCX user stream error: {message}")

        return client

    def _note_server_packets(self, client: socketio.AsyncClient):
        """
        Counts every packet the server sends as hearing from it, engine.io's pings included. The server pings every
        ping_interval seconds (45 s on CoinDCX, seen live on 8 Dec 2026), so a healthy connection is heard from that
        often even when the account is idle: within the minute after which the connector polls REST every 5 s.

        engine.io has no public hook for the pings it receives, so this wraps its client's packet handler, which every
        packet from the server goes through (python-engineio 4.x). If a later version has no such handler, nothing is
        wrapped, and last_recv_time counts the messages and the heartbeat window only.
        """
        eio = getattr(client, "eio", None)
        receive_packet = getattr(eio, "_receive_packet", None)
        if receive_packet is None:
            if not self._warned_no_ping_hook:
                self._warned_no_ping_hook = True
                self.logger().warning("This engine.io client has no _receive_packet, so CoinDCX's pings can't count "
                                      "as hearing from the user stream: an idle account polls REST every 5 s.")
            return

        async def receive_and_note(pkt):
            self._last_recv_time = self._time()
            await receive_packet(pkt)
        eio._receive_packet = receive_and_note

    def _catch_up_after_gap(self):
        """
        After a reconnect, has the connector read over REST what the stream may have missed: CoinDCX doesn't resend
        messages sent while a connection was down. (Seen through a proxy on 28 Nov 2026: the stream went quiet for
        about 15 s, then dropped and reconnected.)
        """
        sync = getattr(self._connector, "_sync_after_user_stream_gap", None)
        if asyncio.iscoroutinefunction(sync):
            safe_ensure_future(sync())

    async def _handle_message(self, message, event_type: str, output: asyncio.Queue):
        """
        Process and enqueue a message from the user stream.s
        """
        self._last_recv_time = self._time()
        if isinstance(message, dict):
            message["event"] = event_type
        await output.put(message)

    async def _ping_task(self):
        """
        Periodically send ping messages to keep the user stream connection alive. Sending one doesn't count as
        hearing from the stream: see last_recv_time.
        """
        try:
            while True:
                await self._sleep(CONSTANTS.WS_HEARTBEAT_TIME_INTERVAL)
                if self._client and self._client.connected:
                    try:
                        await self._client.emit("ping", {"data": "Ping message"})
                    except Exception as e:
                        self.logger().debug(f"Error sending ping: {e}")
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self.logger().debug(f"Ping task error: {e}")

    async def _disconnect(self):
        """
        Disconnect the user stream Socket.IO client and clean up resources.
        """
        if self._client is not None:
            try:
                await self._client.disconnect()
            except Exception:
                self.logger().debug("CoinDCX user stream disconnect failed", exc_info=True)
            self._client = None
        if self._http_session is not None:
            # engine.io never closes a session it was given.
            await self._http_session.close()
            self._http_session = None

    async def stop(self):
        """
        Stop the user stream data source and disconnect.
        """
        await self._disconnect()
        await super().stop()
