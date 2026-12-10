"""Local-only request guards against DNS rebinding and cross-site requests.

The app binds 127.0.0.1, but a browser can still be steered at it: a rebinding page reaches it
under an attacker-controlled Host, and any page can send a cross-origin POST or open a WebSocket.
Both would let a page drive the API, e.g. `POST /api/clusters/test?existing=<name>` with an
attacker bootstrap, which sends the stored SASL password to the attacker, or read a live stream.
So: only local Host headers are served (LocalHostMiddleware), and unsafe methods and WebSocket
handshakes are refused unless their Origin is the request's own origin. "Local" is not enough:
another local process (a dev server, a notebook) on another port is another origin. Requests
without an Origin (curl, same-origin GETs) are allowed.

Every HTTP response also forbids framing (`X-Frame-Options: DENY`, CSP `frame-ancestors 'none'`),
so no other page can embed the UI and clickjack its one-click actions (connect, disconnect).
"""

from urllib.parse import SplitResult, urlsplit

from starlette.datastructures import Headers, MutableHeaders
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from kafka_web.errors import AppError, Forbidden, error_response

LOCAL_HOSTS = ("127.0.0.1", "localhost")
UNSAFE_METHODS = frozenset({"POST", "PUT", "DELETE", "PATCH"})

# ASGI scope scheme -> the web origin scheme a same-origin page has
_ORIGIN_SCHEMES = {"http": "http", "ws": "http", "https": "https", "wss": "https"}
_DEFAULT_PORTS = {"http": 80, "https": 443}


def _host_port(parts: SplitResult, scheme: str) -> tuple[str, int] | None:
    """`(lowercased host, port with the scheme's default filled in)`; None if malformed."""
    try:
        port = parts.port  # raises ValueError for a malformed or out-of-range port
    except ValueError:
        return None
    if parts.hostname is None:
        return None
    return parts.hostname, port if port is not None else _DEFAULT_PORTS[scheme]


def _has_extras(parts: SplitResult) -> bool:
    """Whether an Origin carries anything beyond `scheme://host[:port]`."""
    return (
        parts.username is not None
        or parts.password is not None
        or bool(parts.path)
        or bool(parts.query)
        or bool(parts.fragment)
    )


def is_same_origin(origin: str | None, host: str | None, scheme: str) -> bool:
    """True for no Origin, or an Origin equal to the request's own `scheme://host:port`.

    `host` is the request's Host header and `scheme` its ASGI scope scheme (`http`, `https`,
    `ws`, `wss`). Default ports are normalised; `localhost` and `127.0.0.1` stay distinct, as
    they are for the browser. The origin must also be a local host (defence in depth).
    """
    if origin is None:
        return True
    expected_scheme = _ORIGIN_SCHEMES.get(scheme)
    if expected_scheme is None or host is None:
        return False
    parts = urlsplit(origin)
    if parts.scheme.lower() != expected_scheme or _has_extras(parts):
        return False
    theirs = _host_port(parts, expected_scheme)
    ours = _host_port(urlsplit(f"//{host}"), expected_scheme)
    return theirs is not None and theirs == ours and theirs[0] in LOCAL_HOSTS


def request_is_same_origin(scope: Scope) -> bool:
    headers = Headers(scope=scope)
    return is_same_origin(headers.get("origin"), headers.get("host"), scope["scheme"])


class LocalHostMiddleware:
    """Refuse a request whose Host header is not a local host with a JSON 400 (`invalid_host`).

    Which hosts pass is decided by Starlette's `TrustedHostMiddleware` over `LOCAL_HOSTS`,
    unchanged: it runs with this request's real app but a send that drops its own plain-text
    refusal, and if it never called through, the app's error shape is sent instead. Covers
    WebSocket handshakes too (the 400 becomes a handshake denial).
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        accepted = False

        async def call_app(scope: Scope, receive: Receive, _: Send) -> None:
            nonlocal accepted
            accepted = True
            await self.app(scope, receive, send)

        async def drop(message: Message) -> None:
            pass

        check = TrustedHostMiddleware(call_app, allowed_hosts=list(LOCAL_HOSTS), www_redirect=False)
        await check(scope, receive, drop)
        if not accepted:  # only http and websocket scopes are ever refused
            response = error_response(
                AppError("Host header not allowed", code="invalid_host"), status=400
            )
            await response(scope, receive, send)


class LocalOriginMiddleware:
    """Refuse POST/PUT/DELETE/PATCH whose Origin header is present and not this origin (403)."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] == "http"
            and scope["method"] in UNSAFE_METHODS
            and not request_is_same_origin(scope)
        ):
            response = error_response(
                Forbidden(
                    "Write requests from other origins are not allowed", code="forbidden_origin"
                )
            )
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)


class NoFramingMiddleware:
    """Add `X-Frame-Options: DENY` and CSP `frame-ancestors 'none'` to every HTTP response.

    The CSP is deliberately limited to `frame-ancestors`, so it cannot block anything the UI
    itself loads. WebSocket scopes pass through untouched.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["X-Frame-Options"] = "DENY"
                headers["Content-Security-Policy"] = "frame-ancestors 'none'"
            await send(message)

        await self.app(scope, receive, send_with_headers)
