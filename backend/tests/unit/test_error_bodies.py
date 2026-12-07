"""The exact bytes of every kind of error body the API sends, pinned across refactors.

The UI maps `field` onto form inputs and shows `message`, so even a reordered key or a changed
fallback text is a visible change.
"""

import asyncio
from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from pydantic import BaseModel, model_validator

from kafka_web.api import app as app_module
from kafka_web.api import stream as stream_api
from kafka_web.api.app import create_app
from kafka_web.api.schemas import StreamRequest
from kafka_web.config.models import ClusterInput
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.errors import ValidationFailed
from kafka_web.kafka.registry import ConnectionRegistry
from tests.conftest import MemoryKeyring

LOCAL = "http://127.0.0.1:8000"
DEV = {"name": "dev", "env": "dev", "bootstrap_servers": "b1:9092"}


class _Probe(BaseModel):
    extra: dict[str, int]


@pytest.fixture
def client(tmp_path: Path, memory_keyring: MemoryKeyring) -> Iterator[TestClient]:
    store = ClusterStore(tmp_path / "cfg", SecretStore(memory_keyring))

    class Exploding(ConnectionRegistry):
        def active(self):
            raise RuntimeError("secret internals")

    app = create_app(store=store, registry=Exploding(store))

    @app.post("/api/probe")
    def probe(body: _Probe, limit: int = 0) -> int:
        return limit

    with TestClient(app, base_url=LOCAL, raise_server_exceptions=False) as client:
        yield client


def assert_body(response, status: int, content: bytes) -> None:
    assert response.status_code == status
    assert response.headers["content-type"] == "application/json"
    assert response.content == content


def test_unknown_api_route(client: TestClient) -> None:
    assert_body(client.get("/api/nope"), 404, b'{"code":"not_found","message":"Not Found"}')


def test_method_not_allowed_keeps_its_allow_header(client: TestClient) -> None:
    response = client.patch("/api/clusters")
    assert_body(response, 405, b'{"code":"method_not_allowed","message":"Method Not Allowed"}')
    assert response.headers["allow"] == "GET"


def test_unexpected_exception(client: TestClient) -> None:
    assert_body(
        client.get("/api/status"),
        500,
        b'{"code":"internal_error","message":"Internal server error"}',
    )


def test_foreign_origin_write(client: TestClient) -> None:
    response = client.post("/api/clusters", json=DEV, headers={"Origin": "http://evil.example"})
    assert_body(
        response,
        403,
        b'{"code":"forbidden_origin",'
        b'"message":"Write requests from other origins are not allowed"}',
    )


def test_malformed_json(client: TestClient) -> None:
    response = client.post(
        "/api/clusters", content=b"{x", headers={"content-type": "application/json"}
    )
    assert_body(
        response, 422, b'{"code":"validation_failed","message":"Request body is not valid JSON"}'
    )


def test_request_error_without_a_field_has_no_prefix(client: TestClient) -> None:
    assert_body(
        client.post("/api/clusters"),
        422,
        b'{"code":"validation_failed","message":"Field required"}',
    )


def test_request_error_on_a_nested_body_field_joins_the_path(client: TestClient) -> None:
    assert_body(
        client.post("/api/probe", json={"extra": {"k": "x"}}),
        422,
        b'{"code":"validation_failed","message":"extra.k: Input should be a valid integer, '
        b'unable to parse string as an integer","field":"extra.k"}',
    )


def test_request_error_on_a_query_parameter(client: TestClient) -> None:
    assert_body(
        client.post("/api/probe?limit=x", json={"extra": {}}),
        422,
        b'{"code":"validation_failed","message":"limit: Input should be a valid integer, '
        b'unable to parse string as an integer","field":"limit"}',
    )


def test_request_error_without_details() -> None:
    handler = app_module._request_validation_error
    response = asyncio.run(handler(None, RequestValidationError([])))  # type: ignore[arg-type]
    assert response.status_code == 422
    assert response.body == b'{"code":"validation_failed","message":"Invalid request"}'


def test_cluster_model_error_names_only_the_top_level_field(client: TestClient) -> None:
    assert_body(
        client.post("/api/clusters", json={**DEV, "extra": {"k": 1}}),
        422,
        b'{"code":"validation_failed","message":"extra: Input should be a valid string",'
        b'"field":"extra"}',
    )
    assert_body(
        client.post("/api/clusters", json={**DEV, "bogus": 1}),
        422,
        b'{"code":"validation_failed","message":"bogus: Extra inputs are not permitted",'
        b'"field":"bogus"}',
    )


def test_cluster_model_error_on_an_empty_key_keeps_an_empty_field(client: TestClient) -> None:
    assert_body(
        client.post("/api/clusters", json={**DEV, "": 1}),
        422,
        b'{"code":"validation_failed","message":"Extra inputs are not permitted","field":""}',
    )


def test_cluster_model_error_raised_directly() -> None:
    with pytest.raises(ValidationFailed) as exc:
        ClusterInput.model_validate({**DEV, "name": "Bad"})
    assert exc.value.to_body() == {
        "code": "validation_failed",
        "message": "name: String should match pattern '^[a-z0-9][a-z0-9-]{0,62}$'",
        "field": "name",
    }


@pytest.mark.parametrize(
    ("query", "body"),
    [
        (
            ("offset", "abc", None, "0"),
            {
                "code": "validation_failed",
                "message": "offset: Input should be a valid integer, unable to parse string as an "
                "integer",
                "field": "offset",
            },
        ),
        (
            ("bogus", None, None, None),
            {
                "code": "validation_failed",
                "message": "start: Input should be 'latest', 'offset' or 'timestamp'",
                "field": "start",
            },
        ),
        (
            ("latest", None, None, str(2**31)),
            {
                "code": "validation_failed",
                "message": "partition: Input should be less than or equal to 2147483647",
                "field": "partition",
            },
        ),
    ],
)
def test_stream_parameter_errors(query: tuple[str, str | None, str | None, str | None], body):
    with pytest.raises(ValidationFailed) as exc:
        stream_api._parse(*query)
    assert exc.value.to_body() == body


def test_stream_model_level_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """`StreamRequest` has no model validator today; if it grows one, its error has no field."""

    class WithModelCheck(StreamRequest):
        @model_validator(mode="after")
        def _check(self):
            raise ValueError("start and partition disagree")

    monkeypatch.setattr(stream_api, "StreamRequest", WithModelCheck)
    with pytest.raises(ValidationFailed) as exc:
        stream_api._parse("latest", None, None, None)
    assert exc.value.to_body() == {
        "code": "validation_failed",
        "message": "Value error, start and partition disagree",
    }
