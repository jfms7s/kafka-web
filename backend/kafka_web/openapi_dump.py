"""Print the OpenAPI document to stdout: `uv run python -m kafka_web.openapi_dump`.

Feeds `npm run gen:api`. Builds the app with throwaway collaborators so it touches neither the
real config directory nor the OS keyring.
"""

import json
import sys
import tempfile
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from keyring.backends.null import Keyring as NullKeyring

from kafka_web.api.app import create_app
from kafka_web.api.schemas.search import SCHEMA_MODELS as SEARCH_SCHEMA_MODELS
from kafka_web.api.schemas.stream import SCHEMA_MODELS
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore


def build_openapi(app: FastAPI) -> dict[str, Any]:
    """`app.openapi()` plus the WebSocket frames and query: FastAPI emits no models for those."""
    doc = app.openapi()
    schemas = doc.setdefault("components", {}).setdefault("schemas", {})
    for model in (*SCHEMA_MODELS, *SEARCH_SCHEMA_MODELS):
        schema = model.model_json_schema(ref_template="#/components/schemas/{model}")
        for name, nested in schema.pop("$defs", {}).items():
            schemas.setdefault(name, nested)
        for prop in schema["properties"].values():
            # An absent optional field, not a field that is always sent as null
            if prop.get("default", 0) is None:
                del prop["default"]
        schemas[model.__name__] = schema
    return doc


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        app = create_app(store=ClusterStore(Path(tmp), SecretStore(NullKeyring())))
        sys.stdout.write(json.dumps(build_openapi(app)))


if __name__ == "__main__":
    main()
