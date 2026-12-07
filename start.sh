#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")" && pwd)"
mode="${1:-dev}"
case "$mode" in
  dev|prod) ;;
  *) echo "usage: $0 [dev|prod]" >&2; exit 2 ;;
esac
if [[ "$mode" == "prod" ]]; then
  (cd "$root/frontend" && npm run build)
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
