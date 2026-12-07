import pytest

from kafka_web.api.stream import _parse
from kafka_web.errors import NotFound, ValidationFailed, validation_failed_from


def test_subclass_status_and_default_code():
    err = NotFound("x")

    assert err.status == 404
    assert err.code == "not_found"
    assert err.message == "x"


def test_code_override_and_field():
    err = ValidationFailed("bad", code="truststore_empty", field="truststore")

    assert err.to_body() == {
        "code": "truststore_empty",
        "message": "bad",
        "field": "truststore",
    }


def test_body_without_field_has_no_field_key():
    assert NotFound("x").to_body() == {"code": "not_found", "message": "x"}


def test_validation_failed_from_an_error_without_loc_has_no_field_and_no_prefix():
    err = validation_failed_from([{"loc": (), "msg": "Value error, bad"}])

    assert err.to_body() == {"code": "validation_failed", "message": "Value error, bad"}


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({}, "body.extra.k"),
        ({"loc_start": 1}, "extra.k"),
        ({"first_segment_only": True}, "body"),
    ],
)
def test_validation_failed_from_field_shapes(kwargs, field):
    err = validation_failed_from([{"loc": ("body", "extra", "k"), "msg": "bad"}], **kwargs)

    assert (err.field, err.message) == (field, f"{field}: bad")


def test_validation_failed_from_reads_only_the_first_error():
    errors = [{"loc": ("a",), "msg": "first"}, {"loc": ("b",), "msg": "second"}]

    assert validation_failed_from(errors).message == "a: first"


def test_stream_parameter_errors_never_echo_the_input():
    with pytest.raises(ValidationFailed) as exc:
        _parse("offset", "s3cret-offset", None, "0")

    assert "s3cret-offset" not in str(exc.value.to_body())
