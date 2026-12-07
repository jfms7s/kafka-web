import json
from typing import Any

import pytest
from confluent_kafka import TIMESTAMP_LOG_APPEND_TIME, TIMESTAMP_NOT_AVAILABLE

from kafka_web.services.decode import decode_bytes, to_message_view
from tests.fakes import FakeMessage


def test_none_decodes_to_null() -> None:
    d = decode_bytes(None)

    assert (d.encoding, d.data, d.is_json) == ("null", None, False)


def test_json_object_is_parsed() -> None:
    d = decode_bytes(b'{"a":1}')

    assert d.encoding == "utf-8"
    assert d.data == '{"a":1}'
    assert d.is_json is True


def test_json_null_scalar_is_json_with_none_value() -> None:
    d = decode_bytes(b"null")

    assert d.encoding == "utf-8"
    assert d.is_json is True


def test_json_number_scalar() -> None:
    d = decode_bytes(b"42")

    assert d.is_json is True


def test_plain_text_is_not_json() -> None:
    d = decode_bytes(b"hello")

    assert (d.encoding, d.data, d.is_json) == ("utf-8", "hello", False)


def test_malformed_json_text_is_not_json() -> None:
    d = decode_bytes(b'{"a":')

    assert (d.encoding, d.is_json) == ("utf-8", False)


def test_non_finite_json_literals_are_not_json() -> None:
    # NaN / Infinity parse in Python but are not JSON and cannot be serialised to a browser.
    assert decode_bytes(b"NaN").is_json is False
    assert decode_bytes(b"[Infinity]").is_json is False
    assert decode_bytes(b"1e999").is_json is False  # overflows to inf


def test_invalid_utf8_is_base64() -> None:
    d = decode_bytes(b"\xff\xfe\x00")

    assert (d.encoding, d.data, d.is_json) == ("base64", "//4A", False)


def test_empty_bytes_is_empty_utf8() -> None:
    d = decode_bytes(b"")

    assert (d.encoding, d.data, d.is_json) == ("utf-8", "", False)


def test_pathologically_nested_json_does_not_raise() -> None:
    d = decode_bytes(b"[" * 100_000 + b"]" * 100_000)

    assert d.encoding == "utf-8"
    assert d.is_json is False


def test_message_view_maps_all_fields() -> None:
    msg = FakeMessage(
        partition=2,
        offset=7,
        key=b"k1",
        value=b'{"x": [1, 2]}',
        headers=[("trace", b"abc"), ("bin", b"\xff")],
    )

    view = to_message_view(msg)

    assert (view.partition, view.offset) == (2, 7)
    assert (view.timestamp, view.timestamp_type) == (1_700_000_000_000, "create")
    assert view.key.data == "k1"
    assert view.value.data == '{"x": [1, 2]}'
    assert view.value.is_json is True
    assert [(h.key, h.value.encoding, h.value.data) for h in view.headers] == [
        ("trace", "utf-8", "abc"),
        ("bin", "base64", "/w=="),
    ]


def test_message_view_none_headers_become_empty_list() -> None:
    assert to_message_view(FakeMessage(headers=None)).headers == []


def test_message_view_header_with_none_value_is_null() -> None:
    view = to_message_view(FakeMessage(headers=[("h", None)]))

    assert view.headers[0].value.encoding == "null"


def test_message_view_tombstone_and_null_key() -> None:
    view = to_message_view(FakeMessage(key=None, value=None))

    assert view.key.encoding == "null"
    assert view.value.encoding == "null"


def test_message_view_timestamp_not_available() -> None:
    view = to_message_view(FakeMessage(timestamp=(TIMESTAMP_NOT_AVAILABLE, -1)))

    assert (view.timestamp, view.timestamp_type) == (None, "none")


def test_message_view_log_append_time() -> None:
    view = to_message_view(FakeMessage(timestamp=(TIMESTAMP_LOG_APPEND_TIME, 5)))

    assert (view.timestamp, view.timestamp_type) == (5, "log_append")


def test_message_view_serialises_to_plain_json() -> None:
    dumped: dict[str, Any] = to_message_view(FakeMessage(value=b"7")).model_dump(mode="json")

    assert dumped["value"] == {"encoding": "utf-8", "data": "7", "is_json": True}


def _nested(depth: int) -> bytes:
    return b"[" * depth + b"]" * depth


def test_json_payload_is_serialised_once() -> None:
    raw = json.dumps({"items": [{"id": i, "name": f"item-{i}"} for i in range(40)]}).encode()
    assert 1000 <= len(raw) < 1500

    view = to_message_view(FakeMessage(value=raw))

    assert len(view.model_dump_json()) < 1.5 * len(raw)
    assert set(view.value.model_dump()) == {"encoding", "data", "is_json"}


# The server only reports whether the text is strict JSON; the browser parses `data` itself (in a
# `try`), so what pydantic could or could not serialise no longer matters.
@pytest.mark.parametrize(
    "raw",
    [
        b'{"a": "\\ud800"}',
        b'["\\udc00"]',
        b'{"\\ud800": 1}',
        b'"\\ude00\\ud83d"',
        b'{"emoji": "\\ud83d\\ude00"}',
        _nested(100),
        _nested(101),
        _nested(255),
        _nested(5000),
        b'{"a":' * 300 + b"1" + b"}" * 300,
    ],
)
def test_surrogates_and_deep_nesting_are_still_json(raw: bytes) -> None:
    d = decode_bytes(raw)

    assert (d.encoding, d.is_json, d.data) == ("utf-8", True, raw.decode())
    json.loads(to_message_view(FakeMessage(value=raw)).model_dump_json())  # the view still builds
