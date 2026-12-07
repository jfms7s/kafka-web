import json

import pytest

from kafka_web import openapi_dump


def test_dump_prints_the_openapi_document(capsys: pytest.CaptureFixture[str]) -> None:
    openapi_dump.main()
    doc = json.loads(capsys.readouterr().out)
    assert "/api/clusters" in doc["paths"]
    assert "ClusterView" in doc["components"]["schemas"]


def test_dump_includes_the_stream_frames_and_query(capsys: pytest.CaptureFixture[str]) -> None:
    openapi_dump.main()
    schemas = json.loads(capsys.readouterr().out)["components"]["schemas"]
    for name in (
        "MessagesFrameView",
        "DroppedFrameView",
        "ErrorFrameView",
        "ClosedFrameView",
        "StreamRequest",
    ):
        assert name in schemas
    assert "field" in schemas["ErrorFrameView"]["properties"]
    assert "field" not in schemas["ErrorFrameView"]["required"]
