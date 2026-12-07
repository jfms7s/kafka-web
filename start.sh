#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")" && pwd)"
mode="${1:-dev}"
case "$mode" in
  dev|prod) ;;
  *) echo "usage: $0 [dev|prod]" >&2; exit 2 ;;
esac
if [[ "$mode" == "prod" ]]; then
  dist_index="$root/frontend/dist/index.html"
  rebuild=1
  if [[ "${KAFKA_WEB_REBUILD:-}" != 1 && -f "$dist_index" ]]; then
    # A find error (an input renamed or removed) counts as stale: rebuild rather than abort.
    if stale="$(find "$root/frontend/src" "$root/frontend/index.html" "$root/frontend/package.json" \
      "$root/frontend/package-lock.json" "$root/frontend/vite.config.ts" "$root/frontend"/tsconfig*.json \
      -newer "$dist_index" -print -quit 2>/dev/null)" && [[ -z "$stale" ]]; then
      rebuild=0
    fi
  fi
  if ((rebuild)); then
    (cd "$root/frontend" && npm run build)
  else
    echo "frontend build is current, skipping (KAFKA_WEB_REBUILD=1 forces it)"
  fi
  cd "$root/backend"
  KAFKA_WEB_STATIC_DIR="$root/frontend/dist" exec uv run --locked uvicorn kafka_web.main:app --host 127.0.0.1 --port 8000
fi
pids=()
cleanup() {
  trap - EXIT INT TERM
  if ((${#pids[@]})); then
    kill "${pids[@]}" 2>/dev/null || true
    wait "${pids[@]}" 2>/dev/null || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
(cd "$root/backend" && exec uv run --locked uvicorn kafka_web.main:app --reload --host 127.0.0.1 --port 8000) &
pids+=($!)
(cd "$root/frontend" && exec npm run dev) &
pids+=($!)
# Stop as soon as either process exits; the EXIT trap then stops the other one.
status=0
wait -n || status=$?
exit "$status"
