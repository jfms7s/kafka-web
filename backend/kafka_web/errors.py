"""Application error hierarchy; every error maps to an HTTP status and a stable code."""

from collections.abc import Mapping, Sequence
from typing import Any

from starlette.responses import JSONResponse


class AppError(Exception):
    status: int = 500
    code: str = "internal_error"

    def __init__(self, message: str, *, code: str | None = None, field: str | None = None):
        super().__init__(message)
        self.message = message
        self.code = code or type(self).code
        self.field = field

    def to_body(self) -> dict[str, str]:
        body = {"code": self.code, "message": self.message}
        if self.field is not None:
            body["field"] = self.field
        return body


def error_response(exc: AppError, *, status: int | None = None) -> JSONResponse:
    """The JSON response for an error: `exc.to_body()` with `exc.status` (or `status`)."""
    return JSONResponse(status_code=status or exc.status, content=exc.to_body())


class ValidationFailed(AppError):
    status = 422
    code = "validation_failed"


class Unauthorized(AppError):
    status = 401
    code = "authentication_failed"


class Forbidden(AppError):
    status = 403
    code = "forbidden"


class NotFound(AppError):
    status = 404
    code = "not_found"


class PayloadTooLarge(AppError):
    status = 413
    code = "payload_too_large"


class Conflict(AppError):
    status = 409
    code = "conflict"


class TooManySearches(AppError):
    status = 429
    code = "too_many_searches"


class BrokerError(AppError):
    status = 502
    code = "broker_error"


class KafkaTimeout(AppError):
    status = 504
    code = "kafka_timeout"


class ConfigFileInvalid(AppError):
    status = 500
    code = "config_file_invalid"


class KeyringUnavailable(AppError):
    status = 500
    code = "keyring_unavailable"


def validation_failed_from(
    errors: Sequence[Mapping[str, Any]], *, loc_start: int = 0, first_segment_only: bool = False
) -> ValidationFailed:
    """Map the first of a pydantic error list onto a `ValidationFailed` naming its field.

    `field` joins the error's `loc` from `loc_start` with dots, or is only its first segment
    (kept even when empty). Only `loc` and `msg` are read: the message never echoes the input, which
    may be a secret. Callers pass a non-empty list, ideally from
    `exc.errors(include_url=False, include_input=False, include_context=False)`.
    """
    first = errors[0]
    loc = [str(part) for part in first.get("loc", ())[loc_start:]]
    joined = ".".join(loc) or None
    field = (loc[0] if loc else None) if first_segment_only else joined
    message = f"{field}: {first['msg']}" if field else str(first["msg"])
    return ValidationFailed(message, field=field)
