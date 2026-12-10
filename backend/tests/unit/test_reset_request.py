import pytest

from kafka_web.api.schemas import ResetRequest
from kafka_web.errors import ValidationFailed

TO_OFFSET_MESSAGE = "partitions: to_offset needs an offset for each partition"


@pytest.mark.parametrize(
    ("body", "field", "message"),
    [
        (
            {"strategy": "latest", "partitions": [{"partition": 0}, {"partition": 0}]},
            "partitions",
            "partitions: a partition is listed twice",
        ),
        ({"strategy": "to_offset"}, "partitions", TO_OFFSET_MESSAGE),
        (
            {"strategy": "to_offset", "partitions": [{"partition": 0}]},
            "partitions",
            TO_OFFSET_MESSAGE,
        ),
        (
            {
                "strategy": "to_offset",
                "partitions": [{"partition": 0, "offset": 1}, {"partition": 1}],
            },
            "partitions",
            TO_OFFSET_MESSAGE,
        ),
        (
            {"strategy": "latest", "partitions": [{"partition": 0, "offset": 1}]},
            "partitions",
            "partitions: an offset is only allowed with to_offset",
        ),
        (
            {"strategy": "shift_by"},
            "shift",
            "shift: required for shift_by and only allowed there",
        ),
        (
            {"strategy": "latest", "shift": 1},
            "shift",
            "shift: required for shift_by and only allowed there",
        ),
        (
            {"strategy": "shift_by", "shift": 1, "partitions": [{"partition": 0, "offset": 1}]},
            "partitions",
            "partitions: an offset is only allowed with to_offset",
        ),
        (
            {"strategy": "to_offset", "shift": 1, "partitions": [{"partition": 0}]},
            "partitions",
            TO_OFFSET_MESSAGE,
        ),
        (
            {"strategy": "to_offset", "shift": 1, "partitions": [{"partition": 0, "offset": 1}]},
            "shift",
            "shift: required for shift_by and only allowed there",
        ),
    ],
)
def test_reset_request_strategy_errors(body: dict, field: str, message: str) -> None:
    with pytest.raises(ValidationFailed) as caught:
        ResetRequest(topic="orders", **body)
    assert caught.value.field == field
    assert caught.value.message == message


@pytest.mark.parametrize(
    "body",
    [
        {"strategy": "latest"},
        {"strategy": "timestamp", "timestamp": 1},
        {"strategy": "to_offset", "partitions": [{"partition": 0, "offset": 1}]},
        {"strategy": "shift_by", "shift": -2, "partitions": [{"partition": 0}]},
    ],
)
def test_reset_request_valid_combinations(body: dict) -> None:
    assert ResetRequest(topic="orders", **body).strategy == body["strategy"]
