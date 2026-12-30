from hummingbot.core.api_throttler.data_types import RateLimit
from hummingbot.core.data_type.in_flight_order import OrderState

DEFAULT_DOMAIN = ""

HBOT_ORDER_ID_PREFIX = "haveli-"
MAX_ORDER_ID_LEN = 36

REST_URL = "https://api.wazirx.com/sapi"
WSS_URL = "wss://stream.wazirx.com/stream"

TICKERS_PATH_URL = "/v1/tickers/24hr"
TICKER_24HR_PATH_URL = "/v1/ticker/24hr"
DEPTH_PATH_URL = "/v1/depth"
TRADE_HISTORY_PATH_URL = "/v1/trades"
EXCHANGE_INFO_PATH_URL = "/v1/exchangeInfo"
PING_PATH_URL = "/v1/ping"
SERVER_TIME_PATH_URL = "/v1/time"

USER_BALANCES_PATH_URL = "/v1/funds"
CREATE_ORDER_PATH_URL = "/v1/order"
ORDER_STATUS_PATH_URL = "/v1/order"
CANCEL_ORDER_PATH_URL = "/v1/order"
OPEN_ORDERS_PATH_URL = "/v1/openOrders"
MY_TRADES_PATH_URL = "/v1/myTrades"
CREATE_AUTH_TOKEN_PATH_URL = "/v1/create_auth_token"

# The websocket: one connection for market data (order books and trades) and one for the account (orders, own
# trades, balances). WazirX allows each connection at most 5 messages a second from the client (pings and
# subscriptions included), and closes it after 30 minutes; the data sources then reconnect.
WS_HEARTBEAT_TIME_INTERVAL = 30     # seconds between websocket-level pings (aiohttp drops a connection that misses one)
WS_PING_INTERVAL = 20.0             # seconds between {"event": "ping"} messages; WazirX answers each with a pong
WS_SUBSCRIBE_EVENT = "subscribe"
WS_SUBSCRIBED_EVENT = "subscribed"
WS_PING_EVENT = "ping"
WS_PONG_EVENT = "pong"
WS_ERROR_EVENT = "error"
# A full top-20 book, not a diff: WazirX sends it within 100 ms of a change, and again about every 10 s when the book
# doesn't change (seen live 3 Dec 2026). Its "E" is in seconds and stays the same while the book doesn't change.
DEPTH_STREAM = "{symbol}@depth20@100ms"
TRADES_STREAM = "{symbol}@trades"
ORDER_UPDATE_STREAM = "orderUpdate"
OWN_TRADE_STREAM = "ownTrade"
ACCOUNT_POSITION_STREAM = "outboundAccountPosition"
PRIVATE_STREAMS = (ORDER_UPDATE_STREAM, OWN_TRADE_STREAM, ACCOUNT_POSITION_STREAM)
ORDER_BOOK_DEPTH = 20               # levels per side; REST reads ask for as many, so the book's depth never jumps
# A connection that sends nothing (not even a pong) for this long is dead, and is dropped so that it reconnects.
PUBLIC_STREAM_SILENCE_S = 30.0      # the market stream sends each book at least every ~10 s, and a pong every 20 s
PRIVATE_STREAM_SILENCE_S = 60.0     # a quiet account gets only the pongs
WS_SUBSCRIBE_TIMEOUT = 10.0         # how long the account stream waits for WazirX to accept its subscription
WS_RECONNECT_DELAY = 5.0            # after a failed connection; doubled after each next failure, up to the maximum
WS_MAX_RECONNECT_DELAY = 60.0
WS_CONNECTION_LIFETIME = 30 * 60.0  # WazirX closes every connection after 30 minutes
# REST backs up the streams: the account is read every REST_CHECK_INTERVAL seconds while its stream is up, and each
# order book is read that often too. A book its stream hasn't sent for PUBLIC_STREAM_SILENCE_S is read every
# STALE_BOOK_REST_INTERVAL seconds until the stream sends it again.
REST_CHECK_INTERVAL = 60.0
STALE_BOOK_REST_INTERVAL = 10.0
# Account stream listeners (WazirxExchange.add_account_stream_listener) are told this after the stream reconnects.
ACCOUNT_STREAM_RECONNECTED = "reconnected"

SIDE_BUY = "BUY"
SIDE_SELL = "SELL"

ORDER_TYPE_LIMIT = "LIMIT"
ORDER_TYPE_MARKET = "MARKET"

ONE_SECOND = 1

ORDER_STATE = {
    "idle": OrderState.PENDING_CREATE,
    "wait": OrderState.OPEN,
    "done": OrderState.FILLED,
    "cancel": OrderState.CANCELED,
}
# get_open_orders() names WazirX's open states as the account monitor and the api-server do. "idle" is a stop-limit
# order whose trigger price hasn't been reached; a "wait" order that has filled in part is "partially_filled".
OPEN_ORDER_STATUS = {"wait": "open", "idle": "untriggered"}
# The same for every state, for the account stream's order messages.
ORDER_STATUS_NAMES = {**OPEN_ORDER_STATUS, "done": "filled", "cancel": "cancelled"}

MY_TRADES_PAGE_LIMIT = 1000  # myTrades' largest page

# WazirX rate-limits each API key separately; an account can have up to 5 keys.
MAX_API_KEYS = 5
DEFAULT_RATE_LIMIT_COOLDOWN = 2.0   # seconds a key rests after a 429 without Retry-After
MAX_REST_WAIT = 5.0                 # longest a request waits for a resting key before failing
DEFAULT_IP_BAN_COOLDOWN = 120.0     # seconds signed requests pause after a 418 IP ban
API_KEY_CHECK_TIMEOUT = 10.0
SIGNED_REQUEST_TIMEOUT = 10.0
TIMESTAMP_SAFETY_MARGIN_MS = 2000   # WazirX rejects timestamps more than 1 s early (error 2098)

RATE_LIMITED_HTTP_STATUS = 429
IP_BANNED_HTTP_STATUS = 418
UNAUTHORIZED_HTTP_STATUS = 401
# WazirX refused the key itself: wrong signature, permission denied, key missing,
# IP not whitelisted, invalid key.
API_KEY_REJECTED_ERROR_CODES = (2005, 2078, 2112, 2128, 3606)

# /v1/order has separate limits for create, query and cancel.
CREATE_ORDER_LIMIT_ID = "SAPI_CREATE_ORDER"
ORDER_STATUS_LIMIT_ID = "SAPI_QUERY_ORDER"
CANCEL_ORDER_LIMIT_ID = "SAPI_CANCEL_ORDER"
ORDER_LIMIT_IDS = {
    ("POST", CREATE_ORDER_PATH_URL): CREATE_ORDER_LIMIT_ID,
    ("GET", ORDER_STATUS_PATH_URL): ORDER_STATUS_LIMIT_ID,
    ("DELETE", CANCEL_ORDER_PATH_URL): CANCEL_ORDER_LIMIT_ID,
}

# Signed limits are counted per key by WazirxApiKeyPool. WazirX counts requests on
# arrival, so their windows are stretched to 1.5 s.
SIGNED_RATE_LIMIT_WINDOW = 1.5

RATE_LIMITS = [
    RateLimit(limit_id=PING_PATH_URL, limit=1, time_interval=ONE_SECOND),
    RateLimit(limit_id=SERVER_TIME_PATH_URL, limit=1, time_interval=ONE_SECOND),
    RateLimit(limit_id=EXCHANGE_INFO_PATH_URL, limit=1, time_interval=ONE_SECOND),
    RateLimit(limit_id=TICKERS_PATH_URL, limit=1, time_interval=ONE_SECOND),
    RateLimit(limit_id=TICKER_24HR_PATH_URL, limit=1, time_interval=ONE_SECOND),
    # WazirX documents 2 a second, but answered 21% of calls with HTTP 429 at that pace (live, 22 Sep 2026).
    RateLimit(limit_id=DEPTH_PATH_URL, limit=1, time_interval=ONE_SECOND),
    RateLimit(limit_id=TRADE_HISTORY_PATH_URL, limit=1, time_interval=ONE_SECOND),
    RateLimit(limit_id=USER_BALANCES_PATH_URL, limit=1, time_interval=SIGNED_RATE_LIMIT_WINDOW),
    RateLimit(limit_id=CREATE_ORDER_LIMIT_ID, limit=10, time_interval=SIGNED_RATE_LIMIT_WINDOW),
    RateLimit(limit_id=ORDER_STATUS_LIMIT_ID, limit=2, time_interval=SIGNED_RATE_LIMIT_WINDOW),
    RateLimit(limit_id=CANCEL_ORDER_LIMIT_ID, limit=10, time_interval=SIGNED_RATE_LIMIT_WINDOW),
    RateLimit(limit_id=OPEN_ORDERS_PATH_URL, limit=1, time_interval=ONE_SECOND),
    RateLimit(limit_id=MY_TRADES_PATH_URL, limit=2, time_interval=SIGNED_RATE_LIMIT_WINDOW),
    RateLimit(limit_id=CREATE_AUTH_TOKEN_PATH_URL, limit=1, time_interval=ONE_SECOND),
]
