from typing import Any, Callable, Optional

from hummingbot.connector.derivative.coinswitch_perpetual import coinswitch_perpetual_constants as CONSTANTS
from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.connector.utils import TimeSynchronizerRESTPreProcessor
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


def public_rest_url(path_url: str, domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    """Paths carry the full /trade/api/v2 prefix; spot and futures share the host."""
    return CONSTANTS.REST_URL + path_url


def private_rest_url(path_url: str, domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    return public_rest_url(path_url=path_url, domain=domain)


def wss_url(domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    return CONSTANTS.WSS_URL


def build_api_factory(
        throttler: Optional[AsyncThrottler] = None,
        time_synchronizer: Optional[TimeSynchronizer] = None,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
        time_provider: Optional[Callable] = None,
        auth: Optional[AuthBase] = None,
        proxy_url: Optional[str] = None,
        connections_factory: Optional[Any] = None,
) -> WebAssistantsFactory:
    """
    ``connections_factory`` (else one built from ``proxy_url``) carries every
    request, the server-time calls of the time synchronizer included, so a
    proxied connector never reaches CoinSwitch directly.
    """
    throttler = throttler or create_throttler()
    time_synchronizer = time_synchronizer or TimeSynchronizer()
    connections_factory = connections_factory or build_connections_factory(proxy_url)
    time_provider = time_provider or (lambda: get_current_server_time(
        throttler=throttler, domain=domain, connections_factory=connections_factory))
    return WebAssistantsFactory(
        throttler=throttler,
        auth=auth,
        connections_factory=connections_factory,
        rest_pre_processors=[
            TimeSynchronizerRESTPreProcessor(synchronizer=time_synchronizer, time_provider=time_provider),
        ],
    )


def build_api_factory_without_time_synchronizer_pre_processor(
        throttler: AsyncThrottler,
        connections_factory: Optional[Any] = None,
) -> WebAssistantsFactory:
    return WebAssistantsFactory(throttler=throttler, connections_factory=connections_factory)


def build_connections_factory(proxy_url: Optional[str]):
    """
    A proxied session when the connector is configured with a proxy URL (for API
    keys restricted to whitelisted IPs, see ``docs/PROXY_SERVER_GUIDE.md``),
    otherwise the shared default factory. The proxy import is lazy so non-proxy
    users never load ``aiohttp_socks``.
    """
    if proxy_url:
        from hummingbot.core.web_assistant.connections.proxy_connections_factory import ProxyConnectionsFactory
        return ProxyConnectionsFactory(proxy_url=proxy_url)

    from hummingbot.core.web_assistant.connections.connections_factory import ConnectionsFactory
    return ConnectionsFactory()


def create_throttler() -> AsyncThrottler:
    return AsyncThrottler(CONSTANTS.RATE_LIMITS)


async def get_current_server_time(
        throttler: Optional[AsyncThrottler] = None,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
        connections_factory: Optional[Any] = None,
) -> float:
    """
    Server time in milliseconds from the unsigned ``/trade/api/v2/time``. Pass the
    connector's ``connections_factory`` so the call uses its proxy (if any) and
    its open session; without it the call goes direct.
    """
    throttler = throttler or create_throttler()
    api_factory = build_api_factory_without_time_synchronizer_pre_processor(
        throttler=throttler, connections_factory=connections_factory)
    rest_assistant = await api_factory.get_rest_assistant()
    response = await rest_assistant.execute_request(
        url=public_rest_url(path_url=CONSTANTS.SERVER_TIME_PATH_URL, domain=domain),
        method=RESTMethod.GET,
        throttler_limit_id=CONSTANTS.SERVER_TIME_PATH_URL,
    )
    if isinstance(response, dict):
        server_time = response.get("serverTime")
        if server_time is None and isinstance(response.get("data"), dict):
            server_time = response["data"].get("serverTime")
        if server_time is not None:
            return float(server_time)
    raise IOError(f"CoinSwitch returned no serverTime: {response}")
