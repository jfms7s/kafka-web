"""FastAPI application factory: wiring, error handlers and lifecycle."""

import logging
import os
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import Response
from starlette.routing import get_route_path
from starlette.staticfiles import PathLike
from starlette.types import Scope

from kafka_web.api import clusters, groups, messages, search, stream, topics
from kafka_web.api.security import LocalHostMiddleware, LocalOriginMiddleware, NoFramingMiddleware
from kafka_web.config.paths import config_dir
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.errors import AppError, ValidationFailed, error_response, validation_failed_from
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.services.clusters import ClusterManager
from kafka_web.services.stream import POLL_INTERVAL_S

logger = logging.getLogger(__name__)

_HTTP_CODES = {404: "not_found", 405: "method_not_allowed"}


async def _app_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, AppError)
    return error_response(exc)


async def _request_validation_error(request: Request, exc: Exception) -> JSONResponse:
    """FastAPI's own parsing errors (malformed JSON, wrong param types) in the app's error shape.

    The offending input is never echoed: it may be a secret.
    """
    assert isinstance(exc, RequestValidationError)
    errors = exc.errors()
    if not errors:
        return error_response(ValidationFailed("Invalid request"))
    first = errors[0]
    if first.get("type") == "json_invalid":
        return error_response(ValidationFailed("Request body is not valid JSON"))
    # loc_start=1 drops "body" / "query" / "path"
    return error_response(validation_failed_from(errors, loc_start=1))


async def _http_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, StarletteHTTPException)
    code = _HTTP_CODES.get(exc.status_code, "http_error")
    response = error_response(AppError(exc.detail, code=code), status=exc.status_code)
    response.headers.update(exc.headers or {})
    return response


async def _unexpected_error(request: Request, exc: Exception) -> JSONResponse:
    # Starlette re-raises after this handler, so uvicorn still logs the traceback (on purpose).
    logger.error("Unhandled %s on %s %s", type(exc).__name__, request.method, request.url.path)
    return error_response(AppError("Internal server error"))


class SpaStaticFiles(StaticFiles):
    """Serve the built frontend; unknown paths under the client router's prefixes get `index.html`.

    Every other miss stays a genuine 404: an unknown or mistyped API path (`/API/x`) must not
    come back as HTML, and neither must a missing file (`/favicon.ico`, `/assets/x.js`). "Has a
    file extension" can't tell them apart, since deep links may contain dots (a topic named
    `some.topic`), so the rule is the first path segment instead.
    """

    # First segments of the client routes in frontend/src/App.tsx (`/` itself is served as the
    # directory index). React Router matches paths case-insensitively, so this does too.
    _CLIENT_ROUTE_PREFIXES = frozenset({"c", "clusters"})

    async def get_response(self, path: str, scope: Scope) -> Response:
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as exc:
            # From the request's own path, not `path`: StaticFiles has already collapsed `..` in
            # that one, and a group ID like `../../jobs` (sent as `..%2F..%2Fjobs`) would then
            # look like it is under `jobs`. Only used to choose to serve index.html, never a file.
            first_segment = get_route_path(scope).lstrip("/").split("/", 1)[0].lower()
            if exc.status_code != 404 or first_segment not in self._CLIENT_ROUTE_PREFIXES:
                raise
            return await super().get_response("index.html", scope)

    def file_response(
        self,
        full_path: PathLike,
        stat_result: os.stat_result,
        scope: Scope,
        status_code: int = 200,
    ) -> Response:
        """`index.html` (the root, `/index.html` and every fallback) must be revalidated: after a
        rebuild, a cached copy would point at hashed assets that no longer exist. Set here, not in
        `get_response`, so a 304 for a revalidated copy carries it too."""
        response = super().file_response(full_path, stat_result, scope, status_code)
        if Path(full_path).name == "index.html":
            response.headers["Cache-Control"] = "no-cache"
        return response


def create_app(
    *,
    store: ClusterStore | None = None,
    registry: ConnectionRegistry | None = None,
    static_dir: Path | None = None,
    consumer_factory: Callable[[dict[str, Any]], Consumer] = Consumer,
    stream_poll_interval: float = POLL_INTERVAL_S,
) -> FastAPI:
    """`consumer_factory` builds the live-stream and search consumers (tests inject a fake);
    `stream_poll_interval` is their poll timeout (tests shorten it so a stop is quick)."""
    store = store if store is not None else ClusterStore(config_dir(), SecretStore())
    registry = registry if registry is not None else ConnectionRegistry(store)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        await run_in_threadpool(registry.close_all)  # flushes producers: blocking

    app = FastAPI(title="kafka-web", lifespan=lifespan)
    app.state.store = store
    app.state.registry = registry
    app.state.clusters = ClusterManager(store, registry)
    app.state.consumer_factory = consumer_factory
    app.state.stream_poll_interval = stream_poll_interval
    app.state.active_searches = 0  # running message searches; the route caps them
    app.state.search_clock = time.monotonic  # tests replace it to drive max_seconds

    # Outermost first: a foreign Host is refused before the Origin check or any route runs.
    # NoFramingMiddleware is added last, so it is outermost: their 400 and 403 forbid framing too.
    app.add_middleware(LocalOriginMiddleware)
    app.add_middleware(LocalHostMiddleware)
    app.add_middleware(NoFramingMiddleware)

    app.add_exception_handler(AppError, _app_error)
    app.add_exception_handler(RequestValidationError, _request_validation_error)
    app.add_exception_handler(StarletteHTTPException, _http_error)
    app.add_exception_handler(Exception, _unexpected_error)

    app.include_router(clusters.router, prefix="/api")
    app.include_router(topics.router, prefix="/api")
    app.include_router(groups.router, prefix="/api")
    app.include_router(messages.router, prefix="/api")
    app.include_router(stream.router, prefix="/api")
    app.include_router(search.router, prefix="/api")
    if static_dir is not None:
        app.mount("/", SpaStaticFiles(directory=static_dir, html=True), name="static")
    return app
