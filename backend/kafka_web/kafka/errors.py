"""Map librdkafka / confluent-kafka failures onto the application's HTTP error model."""

import logging
import re
from collections.abc import Callable, Iterable

from confluent_kafka import KafkaError, KafkaException

from kafka_web.errors import (
    AppError,
    BrokerError,
    Conflict,
    Forbidden,
    KafkaTimeout,
    NotFound,
    Unauthorized,
)

logger = logging.getLogger(__name__)

# `password=x`, `password: x`, `password="x"` (JAAS) — the value is replaced, the key kept.
_PASSWORD_VALUE = re.compile(r"""(password\s*[=:]\s*)("[^"]*"|'[^']*'|[^\s,;]+)""", re.IGNORECASE)

_TIMEOUT_CODES = {KafkaError._TIMED_OUT, KafkaError.REQUEST_TIMED_OUT}
_UNREACHABLE_CODES = {KafkaError._TRANSPORT, KafkaError._ALL_BROKERS_DOWN, KafkaError._RESOLVE}
_AUTHENTICATION_CODES = {KafkaError.SASL_AUTHENTICATION_FAILED, KafkaError._AUTHENTICATION}
_AUTHORIZATION_CODES = {
    KafkaError.TOPIC_AUTHORIZATION_FAILED,
    KafkaError.GROUP_AUTHORIZATION_FAILED,
    KafkaError.CLUSTER_AUTHORIZATION_FAILED,
}
_TOPIC_NOT_FOUND_CODES = {KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_TOPIC}


def redact(text: str) -> str:
    return _PASSWORD_VALUE.sub(r"\1***", text)


def _from_kafka_error(err: KafkaError) -> AppError:
    code = err.code()
    message = redact(err.str()) or err.name()
    if code in _TIMEOUT_CODES:
        return KafkaTimeout(message)
    if code in _UNREACHABLE_CODES:
        return BrokerError(message, code="broker_unreachable")
    if code in _AUTHENTICATION_CODES:
        return Unauthorized(message, code="authentication_failed")
    if code in _AUTHORIZATION_CODES:
        return Forbidden(message, code="authorization_failed")
    if code in _TOPIC_NOT_FOUND_CODES:
        return NotFound(message, code="topic_not_found")
    if code == KafkaError.GROUP_ID_NOT_FOUND:
        return NotFound(message, code="group_not_found")
    if code == KafkaError.NON_EMPTY_GROUP:
        return Conflict(message, code="group_not_empty")
    if code == KafkaError._SSL:
        return BrokerError(message, code="tls_error")
    return BrokerError(message)


def kafka_error_of(failure: BaseException | KafkaError) -> KafkaError | None:
    """The `KafkaError` behind a failure: the failure itself, or a `KafkaException`'s first arg."""
    if isinstance(failure, KafkaError):
        return failure
    if isinstance(failure, KafkaException) and failure.args:
        first = failure.args[0]
        return first if isinstance(first, KafkaError) else None
    return None


def map_kafka_exception(exc: BaseException | KafkaError) -> AppError:
    """Translate any exception raised by a Kafka call into an `AppError`.

    Messages are redacted of `password=...` values; callers must not chain the original exception
    (its text or args may embed client configuration).
    """
    if isinstance(exc, AppError):
        return exc
    error = kafka_error_of(exc)
    if error is not None:
        return _from_kafka_error(error)
    if isinstance(exc, TimeoutError):  # concurrent.futures.TimeoutError is TimeoutError (3.11+)
        return KafkaTimeout("The Kafka operation timed out")
    return BrokerError(redact(str(exc)) or f"Kafka client error ({type(exc).__name__})")


def mapped_kafka_call[T](fn: Callable[[], T]) -> T:
    """Run a Kafka call, re-raising any failure as a mapped `AppError`.

    Applies no timeout itself: the caller bounds the call (`timeout=` on the client call or on
    `future.result`); see `kafka/timeouts.py` for the values.
    """
    try:
        return fn()
    except Exception as exc:
        raise map_kafka_exception(exc) from None


_DETAIL_IN_LOG = "(details are in the server log)"
# What a broker that cannot be reached, or rejects the TLS handshake or the login, fails with.
_CONNECT_FAILURES = (BrokerError, KafkaTimeout, Unauthorized)


def explain_connect_failure(failure: AppError, reported: Iterable[KafkaError]) -> AppError:
    """Reduce a failed connectivity check to one of three coarse reasons, logging the detail.

    `list_topics` against a broker that rejects the SASL password or presents an untrusted
    certificate only fails with `_TRANSPORT`; the real cause arrives as an error event
    (`reported`). The response says only whether authentication failed, TLS failed or the brokers
    could not be reached: refused, timed out and unresolvable look the same, so the check cannot
    be used to map which hosts and ports this machine reaches. librdkafka's text goes to the log.
    Other failures (not about reaching or logging in to a broker) are returned unchanged.
    """
    if not isinstance(failure, _CONNECT_FAILURES):
        return failure
    reported = list(reported)
    reported_codes = {err.code() for err in reported}
    if failure.code == "authentication_failed" or reported_codes & _AUTHENTICATION_CODES:
        explained: AppError = Unauthorized(
            "Authentication failed: check the SASL mechanism, username and password "
            + _DETAIL_IN_LOG,
            code="authentication_failed",
        )
    elif failure.code == "tls_error" or KafkaError._SSL in reported_codes:
        explained = BrokerError(
            "TLS handshake failed: check the truststore and that the broker certificates match "
            "their host names " + _DETAIL_IN_LOG,
            code="tls_error",
        )
    else:
        explained = BrokerError(
            "Cannot connect to the brokers: check the bootstrap servers and that they are "
            "reachable from this host " + _DETAIL_IN_LOG,
            code="broker_unreachable",
        )
    details = [failure.message, *(redact(err.str()) for err in reported)]
    logger.warning("Kafka connection check failed (%s): %s", explained.code, "; ".join(details))
    return explained
