"""The allowed `extra` keys are listed in the form hint and the README; keep them in step."""

import re
from pathlib import Path

from kafka_web.config.models import ALLOWED_EXTRA_KEYS

ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_form_hint_lists_every_allowed_key():
    text = _read("frontend/src/views/ClusterForm.tsx")
    assert [key for key in sorted(ALLOWED_EXTRA_KEYS) if key not in text] == []


def test_readme_lists_every_allowed_key():
    text = _read("README.md")
    assert [key for key in sorted(ALLOWED_EXTRA_KEYS) if f"`{key}`" not in text] == []


def test_form_hint_lists_no_key_the_backend_lacks():
    text = _read("frontend/src/views/ClusterForm.tsx")
    start = text.index("const EXTRA_HINT")
    hint = text[start : text.index("\nconst ", start + 1)]
    listed = set(re.findall(r"[a-z][a-z.]*[a-z]", hint.split("Allowed keys:", 1)[1]))
    assert listed == ALLOWED_EXTRA_KEYS
