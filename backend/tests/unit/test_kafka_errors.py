import concurrent.futures
import logging

import pytest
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
from kafka_web.kafka.errors import (
    explain_connect_failure,
    kafka_error_of,
    map_kafka_exception,
    mapped_kafka_call,
)


def kafka_exc(code: int, reason: str | None = None) -> KafkaException:
    err = KafkaError(code, reason) if reason is not None else KafkaError(code)
    return KafkaException(err)


@pytest.mark.parametrize(
    ("code", "cls", "app_code"),
    [
        (KafkaError._TIMED_OUT, KafkaTimeout, "kafka_timeout"),
        (KafkaError.REQUEST_TIMED_OUT, KafkaTimeout, "kafka_timeout"),
        (KafkaError._TRANSPORT, BrokerError, "broker_unreachable"),
        (KafkaError._ALL_BROKERS_DOWN, BrokerError, "broker_unreachable"),
        (KafkaError._RESOLVE, BrokerError, "broker_unreachable"),
        (KafkaError.SASL_AUTHENTICATION_FAILED, Unauthorized, "authentication_failed"),
        (KafkaError._AUTHENTICATION, Unauthorized, "authentication_failed"),
        (KafkaError.TOPIC_AUTHORIZATION_FAILED, Forbidden, "authorization_failed"),
        (KafkaError.GROUP_AUTHORIZATION_FAILED, Forbidden, "authorization_failed"),
        (KafkaError.CLUSTER_AUTHORIZATION_FAILED, Forbidden, "authorization_failed"),
        (KafkaError.UNKNOWN_TOPIC_OR_PART, NotFound, "topic_not_found"),
        (KafkaError._UNKNOWN_TOPIC, NotFound, "topic_not_found"),
        (KafkaError.GROUP_ID_NOT_FOUND, NotFound, "group_not_found"),
        (KafkaError.NON_EMPTY_GROUP, Conflict, "group_not_empty"),
        (KafkaError._SSL, BrokerError, "tls_error"),
        (KafkaError.INVALID_PARTITIONS, BrokerError, "broker_error"),
    ],
)
def test_kafka_exception_mapping(code: int, cls: type[AppError], app_code: str):
    mapped = map_kafka_exception(kafka_exc(code))
    assert type(mapped) is cls
    assert mapped.code == app_code
    assert mapped.status == cls.status


def test_status_codes_follow_ruling_d():
    assert map_kafka_exception(kafka_exc(KafkaError._TIMED_OUT)).status == 504
    assert map_kafka_exception(kafka_exc(KafkaError._TRANSPORT)).status == 502


def test_bare_kafka_error_is_mapped_like_its_exception():
    mapped = map_kafka_exception(KafkaError(KafkaError.GROUP_ID_NOT_FOUND))  # type: ignore[arg-type]
    assert isinstance(mapped, NotFound)
    assert mapped.code == "group_not_found"


def test_message_comes_from_the_kafka_error():
    mapped = map_kafka_exception(kafka_exc(KafkaError._TRANSPORT, "Broker transport failure"))
    assert "Broker transport failure" in mapped.message


def test_futures_timeout_maps_to_kafka_timeout():
    mapped = map_kafka_exception(concurrent.futures.TimeoutError())
    assert isinstance(mapped, KafkaTimeout)
    assert mapped.code == "kafka_timeout"
    assert mapped.message


def test_arbitrary_exception_maps_to_broker_error():
    mapped = map_kafka_exception(RuntimeError("librdkafka exploded"))
    assert type(mapped) is BrokerError
    assert mapped.code == "broker_error"
    assert "librdkafka exploded" in mapped.message


def test_exception_with_empty_text_still_has_a_message():
    mapped = map_kafka_exception(RuntimeError())
    assert mapped.message


def test_app_error_passes_through_unchanged():
    original = NotFound("nope", code="cluster_not_found")
    assert map_kafka_exception(original) is original


@pytest.mark.parametrize(
    "text",
    [
        "config sasl.password=hunter2 rejected",
        "Invalid value password=hunter2, try again",
        'PlainLoginModule required username="app" password="hunter2";',
        "PASSWORD: hunter2",
    ],
)
def test_message_never_contains_password_values(text: str):
    for exc in (RuntimeError(text), kafka_exc(KafkaError._INVALID_ARG, text)):
        mapped = map_kafka_exception(exc)
        assert "hunter2" not in mapped.message
        assert "hunter2" not in str(mapped)


def test_mapped_kafka_call_returns_value():
    assert mapped_kafka_call(lambda: 42) == 42


def test_mapped_kafka_call_maps_exceptions():
    def boom():
        raise kafka_exc(KafkaError._TIMED_OUT)

    with pytest.raises(KafkaTimeout) as info:
        mapped_kafka_call(boom)
    assert info.value.__cause__ is None  # the original may embed config values


def test_mapped_kafka_call_maps_future_timeouts():
    future: concurrent.futures.Future[int] = concurrent.futures.Future()
    with pytest.raises(KafkaTimeout):
        mapped_kafka_call(lambda: future.result(timeout=0.01))


# --- connect-failure reasons ------------------------------------------------------------------
# librdkafka's list_topics only says "_TRANSPORT" or "_TIMED_OUT"; the real cause is reported via
# error_cb. The response gives one of three coarse reasons; the detail goes to the server log only.


def transport_failure() -> AppError:
    return map_kafka_exception(kafka_exc(KafkaError._TRANSPORT, "Failed to get metadata"))


def timeout_failure() -> AppError:
    return map_kafka_exception(kafka_exc(KafkaError._TIMED_OUT, "Failed to get metadata"))


REFUSED = KafkaError(
    KafkaError._TRANSPORT, "Connect to ipv4#10.0.0.7:22 failed: Connection refused"
)
TIMED_OUT = KafkaError(KafkaError._TRANSPORT, "Connect to ipv4#10.0.0.7:23 failed: timed out")
DOWN = KafkaError(KafkaError._ALL_BROKERS_DOWN, "1/1 brokers are down")


@pytest.mark.parametrize(
    ("failure", "reported"),
    [
        pytest.param(transport_failure(), [REFUSED, DOWN], id="refused"),
        pytest.param(timeout_failure(), [TIMED_OUT, DOWN], id="connect-timed-out"),
        pytest.param(timeout_failure(), [], id="metadata-timed-out"),
        pytest.param(transport_failure(), [], id="transport-no-reports"),
        pytest.param(
            transport_failure(),
            [KafkaError(KafkaError._RESOLVE, "Failed to resolve 'nope:9092'")],
            id="unresolvable",
        ),
        pytest.param(
            map_kafka_exception(kafka_exc(KafkaError.INVALID_PARTITIONS, "odd")), [], id="other"
        ),
    ],
)
def test_every_unreachable_cause_gives_the_same_reason(
    failure: AppError, reported: list[KafkaError]
):
    explained = explain_connect_failure(failure, reported)

    assert type(explained) is BrokerError
    assert (explained.status, explained.to_body()) == (
        502,
        {
            "code": "broker_unreachable",
            "message": "Cannot connect to the brokers: check the bootstrap servers and that "
            "they are reachable from this host (details are in the server log)",
        },
    )


@pytest.mark.parametrize(
    "failure",
    [
        NotFound("gone", code="topic_not_found"),
        Forbidden("Broker: Cluster authorization failed", code="authorization_failed"),
    ],
)
def test_failures_other_than_reaching_or_logging_in_are_returned_unchanged(failure: AppError):
    reported = [KafkaError(KafkaError._AUTHENTICATION, "auth")]
    assert explain_connect_failure(failure, reported) is failure


def test_refused_and_timed_out_are_indistinguishable():
    refused = explain_connect_failure(transport_failure(), [REFUSED, DOWN])
    timed_out = explain_connect_failure(timeout_failure(), [TIMED_OUT, DOWN])

    assert (refused.status, refused.to_body()) == (timed_out.status, timed_out.to_body())
    assert "refused" not in refused.message
    assert "10.0.0.7" not in refused.message


@pytest.mark.parametrize(
    ("failure", "reported"),
    [
        pytest.param(
            transport_failure(),
            [DOWN, KafkaError(KafkaError._AUTHENTICATION, "SASL authentication error")],
            id="reported",
        ),
        pytest.param(
            map_kafka_exception(kafka_exc(KafkaError.SASL_AUTHENTICATION_FAILED, "bad creds")),
            [],
            id="direct",
        ),
        pytest.param(
            transport_failure(),
            [
                KafkaError(KafkaError._SSL, "SSL handshake failed"),
                KafkaError(KafkaError._AUTHENTICATION, "SASL authentication error"),
            ],
            id="beats-tls",
        ),
    ],
)
def test_authentication_failure_has_its_own_reason(failure: AppError, reported: list[KafkaError]):
    explained = explain_connect_failure(failure, reported)

    assert type(explained) is Unauthorized
    assert explained.code == "authentication_failed"
    assert explained.message == (
        "Authentication failed: check the SASL mechanism, username and password "
        "(details are in the server log)"
    )


@pytest.mark.parametrize(
    ("failure", "reported"),
    [
        pytest.param(
            transport_failure(),
            [KafkaError(KafkaError._SSL, "SSL handshake failed: certificate verify failed"), DOWN],
            id="reported",
        ),
        pytest.param(timeout_failure(), [KafkaError(KafkaError._SSL, "bad cert")], id="timeout"),
        pytest.param(map_kafka_exception(kafka_exc(KafkaError._SSL, "bad cert")), [], id="direct"),
    ],
)
def test_tls_failure_has_its_own_reason(failure: AppError, reported: list[KafkaError]):
    explained = explain_connect_failure(failure, reported)

    assert type(explained) is BrokerError
    assert explained.code == "tls_error"
    assert explained.message == (
        "TLS handshake failed: check the truststore and that the broker certificates match "
        "their host names (details are in the server log)"
    )


def test_the_detail_is_logged_redacted(caplog: pytest.LogCaptureFixture):
    reported = [REFUSED, KafkaError(KafkaError._AUTHENTICATION, "SASL error: password=hunter2")]

    with caplog.at_level(logging.WARNING, logger="kafka_web.kafka.errors"):
        explain_connect_failure(transport_failure(), reported)

    assert "authentication_failed" in caplog.text
    assert "Failed to get metadata" in caplog.text
    assert "Connect to ipv4#10.0.0.7:22 failed: Connection refused" in caplog.text
    assert "SASL error: password=***" in caplog.text
    assert "hunter2" not in caplog.text


def test_kafka_error_of_a_bare_and_a_wrapped_kafka_error():
    err = KafkaError(KafkaError._TRANSPORT)

    assert kafka_error_of(err) is err
    assert kafka_error_of(KafkaException(err)) is err


@pytest.mark.parametrize(
    "failure", [RuntimeError("boom"), KafkaException("not a KafkaError"), KafkaException()]
)
def test_kafka_error_of_anything_else_is_none(failure: BaseException):
    assert kafka_error_of(failure) is None
