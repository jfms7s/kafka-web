"""FastAPI application factory: wiring, error handlers and lifecycle."""

import logging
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
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.responses import Response
from starlette.types import Scope

from kafka_web.api import clusters, groups, messages, stream, topics
from kafka_web.api.security import LOCAL_HOSTS, LocalOriginMiddleware, NoFramingMiddleware
from kafka_web.config.paths import config_dir
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.errors import AppError
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.services.stream import POLL_INTERVAL_S

logger = logging.getLogger(__name__)

_HTTP_CODES = {404: "not_found", 405: "method_not_allowed"}


def _error(status: int, code: str, message: str, field: str | None = None) -> JSONResponse:
    body = {"code": code, "message": message}
    if field is not None:
        body["field"] = field
    return JSONResponse(status_code=status, content=body)


async def _app_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, AppError)
    return JSONResponse(status_code=exc.status, content=exc.to_body())


async def _request_validation_error(request: Request, exc: Exception) -> JSONResponse:
    """FastAPI's own parsing errors (malformed JSON, wrong param types) in the app's error shape.

    The offending input is never echoed: it may be a secret.
    """
    assert isinstance(exc, RequestValidationError)
    errors = exc.errors()
    if not errors:
        return _error(422, "validation_failed", "Invalid request")
    first = errors[0]
    if first.get("type") == "json_invalid":
        return _error(422, "validation_failed", "Request body is not valid JSON")
    path = [str(part) for part in first.get("loc", ())[1:]]  # drop "body" / "query" / "path"
    field = ".".join(path) or None
    message = f"{field}: {first['msg']}" if field else str(first["msg"])
    return _error(422, "validation_failed", message, field)


async def _http_error(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, StarletteHTTPException)
    response = _error(exc.status_code, _HTTP_CODES.get(exc.status_code, "http_error"), exc.detail)
    response.headers.update(exc.headers or {})
    return response


async def _unexpected_error(request: Request, exc: Exception) -> JSONResponse:
    logger.error("Unhandled %s on %s %s", type(exc).__name__, request.method, request.url.path)
    return _error(500, "internal_error", "Internal server error")


class SpaStaticFiles(StaticFiles):
    """Serve the built frontend; unknown client-side routes get `index.html`.

    `/api/...` and `/assets/...` misses stay genuine 404s: an unknown API path must not come
    back as HTML, and a missing hashed asset must not be mistaken for the app shell.
    """

    _NO_FALLBACK_PREFIXES = ("api", "assets")

    async def get_response(self, path: str, scope: Scope) -> Response:
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as exc:
            first_segment = path.split("/", 1)[0]
            if exc.status_code != 404 or first_segment in self._NO_FALLBACK_PREFIXES:
                raise
            return await super().get_response("index.html", scope)


def create_app(
    *,
    store: ClusterStore | None = None,
    registry: ConnectionRegistry | None = None,
    static_dir: Path | None = None,
    consumer_factory: Callable[[dict[str, Any]], Consumer] = Consumer,
    stream_poll_interval: float = POLL_INTERVAL_S,
) -> FastAPI:
    """`consumer_factory` builds the live-stream consumers (tests inject a fake);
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
    app.state.consumer_factory = consumer_factory
    app.state.stream_poll_interval = stream_poll_interval

    # Outermost first: a foreign Host is refused before the Origin check or any route runs.
    # NoFramingMiddleware is added last, so it is outermost: their 400 and 403 forbid framing too.
    app.add_middleware(LocalOriginMiddleware)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=list(LOCAL_HOSTS))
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
    if static_dir is not None:
        app.mount("/", SpaStaticFiles(directory=static_dir, html=True), name="static")
    return app
