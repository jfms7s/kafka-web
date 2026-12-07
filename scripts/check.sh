#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
# CI sets COVERAGE_DIR (an absolute path) to also write py.lcov and ts/lcov.info there; unset, nothing changes.
py_cov=() ts_cov=()
if [ -n "${COVERAGE_DIR:-}" ]; then
  mkdir -p "$COVERAGE_DIR"
  export COVERAGE_FILE="$COVERAGE_DIR/.coverage"
  py_cov=(--cov=kafka_web --cov-branch "--cov-report=lcov:$COVERAGE_DIR/py.lcov")
  ts_cov=(-- --coverage.enabled --coverage.provider=v8 --coverage.reporter=lcovonly
    "--coverage.reportsDirectory=$COVERAGE_DIR/ts" '--coverage.include=src/**')
fi
(cd "$root/backend" && uv run ruff check . && uv run ruff format --check . && uv run pytest -q ${py_cov[@]+"${py_cov[@]}"})

# API types: the committed frontend/src/api/{openapi.json,schema.d.ts} must be what `npm run gen:api`
# would write. Generate the same two files into a temp dir (never into the tree) and compare.
api_tmp="$(mktemp -d)"
trap 'rm -rf "$api_tmp"' EXIT
(cd "$root/backend" && uv run python -m kafka_web.openapi_dump > "$api_tmp/openapi.json")
(cd "$root/frontend" && npx --no-install openapi-typescript "$api_tmp/openapi.json" -o "$api_tmp/schema.d.ts" > /dev/null)
api_drift=0
for f in openapi.json schema.d.ts; do
  if ! cmp -s "$api_tmp/$f" "$root/frontend/src/api/$f"; then
    echo "API drift: frontend/src/api/$f does not match what the backend generates." >&2
    api_drift=1
  fi
done
if [ "$api_drift" -ne 0 ]; then
  diff -u "$root/frontend/src/api/schema.d.ts" "$api_tmp/schema.d.ts" | head -n 40 >&2 || true
  echo "Run 'cd frontend && npm run gen:api' and commit both files." >&2
  exit 1
fi

(cd "$root/frontend" && npm run lint && npm run typecheck && npm test ${ts_cov[@]+"${ts_cov[@]}"})
