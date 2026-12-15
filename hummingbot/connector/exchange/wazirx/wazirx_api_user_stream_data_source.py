import asyncio
import logging
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from hummingbot.connector.exchange.wazirx import wazirx_constants as CONSTANTS
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.core.web_assistant.ws_assistant import WSAssistant
from hummingbot.logger import HummingbotLogger

if TYPE_CHECKING:
    from hummingbot.connector.exchange.wazirx.wazirx_exchange import WazirxExchange


class WazirxAPIUserStreamDataSource(UserStreamTrackerDataSource):
    """
    The WazirX account stream: order updates (orderUpdate), the account's own trades (ownTrade) and balance changes
    (outboundAccountPosition), for the whole account.

    Subscribing takes an auth key from the signed create_auth_token endpoint, asked for again on each connection.
    WazirX answers the ping sent every WS_PING_INTERVAL seconds with a pong, so a connection that sends nothing for
    PRIVATE_STREAM_SILENCE_S is dead; it is dropped and reconnected. WazirX doesn't resend what it sent while a
    connection was down, so after each subscription the connector reads the account over REST
    (WazirxExchange._sync_after_user_stream_gap).
    """

    _logger: Optional[HummingbotLogger] = None

    # A connection that was subscribed is reconnected this many seconds after it ends.
    RECONNECT_AFTER_DROP_DELAY = 1.0

    def __init__(self,
                 auth: Any,
                 trading_pairs: Optional[List[str]] = None,
                 connector: Optional["WazirxExchange"] = None,
                 api_factory: Optional[WebAssistantsFactory] = None,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN):
        super().__init__()
        self._auth = auth
        self._trading_pairs = trading_pairs or []
        self._connector = connector
        self._api_factory = api_factory
        self._domain = domain
        self._connected_at = 0.0
        self._last_message_at = 0.0
        self._subscribed_before = False
        self._ended_because: Optional[str] = None
        # Account messages that came before the subscription's acknowledgement, queued first.
        self._early_messages: List[Dict[str, Any]] = []

    async def listen_for_user_stream(self, output: asyncio.Queue):
        """
        Keeps the account stream connected: connects, subscribes, and queues the account's messages until the
        connection ends, then reconnects. A subscribed connection is reconnected after RECONNECT_AFTER_DROP_DELAY; a
        connection or subscription that failed is retried after WS_RECONNECT_DELAY, doubled after each next failure up
        to WS_MAX_RECONNECT_DELAY. Meanwhile the connector reads the account over REST every few seconds.
        """
        failures = 0
        while True:
            subscribed = False
            reason = "WazirX closed the connection"
            self._ended_because = None
            try:
                self._ws_assistant = await self._connected_websocket_assistant()
                await self._subscribe_channels(websocket_assistant=self._ws_assistant)
                subscribed = True
                failures = 0
                self._catch_up(reconnected=self._subscribed_before)
                self._subscribed_before = True
                await self._process_websocket_messages(websocket_assistant=self._ws_assistant, queue=output)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                reason = str(e) or type(e).__name__
            finally:
                await self._on_user_stream_interruption(websocket_assistant=self._ws_assistant)
                self._ws_assistant = None
            reason = self._ended_because or reason
            if subscribed:
                delay = self.RECONNECT_AFTER_DROP_DELAY
                lasted = self._time() - self._connected_at
                if lasted >= CONSTANTS.WS_CONNECTION_LIFETIME - 60:
                    self.logger().info(f"The WazirX account stream closed after {lasted / 60:.0f} minutes, as WazirX "
                                       f"closes every connection after 30; reconnecting.")
                else:
                    self.logger().warning(f"The WazirX account stream stopped after {lasted:.0f} s ({reason}); "
                                          f"reconnecting.")
            else:
                failures += 1
                delay = min(CONSTANTS.WS_RECONNECT_DELAY * 2 ** (failures - 1), CONSTANTS.WS_MAX_RECONNECT_DELAY)
                self.logger().warning(f"Could not subscribe to the WazirX account stream ({reason}); retrying in "
                                      f"{delay:g} s. The account is read over REST meanwhile.")
            await self._sleep(delay)

    async def _connected_websocket_assistant(self) -> WSAssistant:
        ws = await self._api_factory.get_ws_assistant()
        await ws.connect(ws_url=CONSTANTS.WSS_URL, ping_timeout=CONSTANTS.WS_HEARTBEAT_TIME_INTERVAL)
        self._connected_at = self._time()
        return ws

    async def _subscribe_channels(self, websocket_assistant: WSAssistant):
        """
        Subscribes to the account's streams with a new auth key, and waits for WazirX to accept the subscription.
        Raises if WazirX refuses it or doesn't answer within WS_SUBSCRIBE_TIMEOUT seconds.
        """
        auth_key = await self._get_auth_key()
        await websocket_assistant.send(WSJSONRequest(payload={
            "event": CONSTANTS.WS_SUBSCRIBE_EVENT,
            "streams": list(CONSTANTS.PRIVATE_STREAMS),
            "auth_key": auth_key,
        }))
        try:
            await asyncio.wait_for(self._wait_for_subscription(websocket_assistant),
                                   timeout=CONSTANTS.WS_SUBSCRIBE_TIMEOUT)
        except asyncio.TimeoutError:
            raise IOError(f"WazirX didn't answer the subscription within {CONSTANTS.WS_SUBSCRIBE_TIMEOUT:g} s")
        self.logger().info("Subscribed to the WazirX account stream (orders, own trades, balances).")

    async def _get_auth_key(self) -> str:
        """A key for the private streams from create_auth_token (signed, through the connector's API key pool)."""
        response = await self._connector._wazirx_request(
            method="POST", path=CONSTANTS.CREATE_AUTH_TOKEN_PATH_URL, is_auth_required=True)
        auth_key = response.get("auth_key") if isinstance(response, dict) else None
        if not isinstance(auth_key, str) or not auth_key:
            fields = sorted(response) if isinstance(response, dict) else type(response).__name__
            raise IOError(f"WazirX answered create_auth_token without an auth key (got {fields})")
        return auth_key

    async def _wait_for_subscription(self, websocket_assistant: WSAssistant):
        self._early_messages = []
        while True:
            response = await websocket_assistant.receive()
            if response is None:
                raise ConnectionError("the connection closed before WazirX answered the subscription")
            data = response.data
            if not isinstance(data, dict):
                continue
            event = data.get("event")
            if event == CONSTANTS.WS_SUBSCRIBED_EVENT:
                return
            if event == CONSTANTS.WS_ERROR_EVENT:
                raise IOError(f"WazirX refused the subscription: {data.get('data')}")
            if data.get("stream") in CONSTANTS.PRIVATE_STREAMS:
                self._early_messages.append(data)

    def _catch_up(self, reconnected: bool):
        """Has the connector read over REST what the stream may have missed before this subscription."""
        sync = getattr(self._connector, "_sync_after_user_stream_gap", None)
        if asyncio.iscoroutinefunction(sync):
            safe_ensure_future(sync(reconnected=reconnected))

    async def _process_websocket_messages(self, websocket_assistant: WSAssistant, queue: asyncio.Queue):
        """Queues the account's messages until the connection ends; pings it, and drops it when it goes silent."""
        self._last_message_at = self._time()
        for data in self._early_messages:
            queue.put_nowait(data)
        self._early_messages = []
        helpers = [asyncio.create_task(self._ping_loop(websocket_assistant)),
                   asyncio.create_task(self._watch_for_silence(websocket_assistant))]
        try:
            async for ws_response in websocket_assistant.iter_messages():
                data = ws_response.data
                if not isinstance(data, dict):
                    continue
                self._last_message_at = self._time()
                if data.get("stream") in CONSTANTS.PRIVATE_STREAMS:
                    queue.put_nowait(data)
                elif data.get("event") == CONSTANTS.WS_ERROR_EVENT:
                    self.logger().warning(f"The WazirX account stream reported an error: {data.get('data')}")
        finally:
            for helper in helpers:
                helper.cancel()
            await asyncio.gather(*helpers, return_exceptions=True)

    async def _send_ping(self, websocket_assistant: WSAssistant):
        await websocket_assistant.send(WSJSONRequest(payload={"event": CONSTANTS.WS_PING_EVENT}))

    async def _ping_loop(self, websocket_assistant: WSAssistant):
        """Pings every WS_PING_INTERVAL seconds: WazirX closes a private stream after 30 minutes without a ping."""
        while True:
            await self._sleep(CONSTANTS.WS_PING_INTERVAL)
            try:
                await self._send_ping(websocket_assistant)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # the connection is closing; reading it ends the session
                self.logger().debug(f"Could not ping the WazirX account stream: {e}")
                return

    async def _watch_for_silence(self, websocket_assistant: WSAssistant):
        """Drops the connection once it has sent nothing, not even a pong, for PRIVATE_STREAM_SILENCE_S seconds."""
        while True:
            await self._sleep(1.0)
            silent_for = self._time() - self._last_message_at
            if silent_for >= CONSTANTS.PRIVATE_STREAM_SILENCE_S:
                self._ended_because = f"it sent nothing for {silent_for:.0f} s"
                try:
                    await websocket_assistant.disconnect()
                except Exception as e:
                    self.logger().debug(f"Could not close the silent WazirX account stream: {e}")
                return

    @classmethod
    def logger(cls) -> HummingbotLogger:
        if cls._logger is None:
            cls._logger = logging.getLogger(HummingbotLogger.logger_name_for_class(cls))
        return cls._logger
