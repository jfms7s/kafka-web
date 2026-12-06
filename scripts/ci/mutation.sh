#!/usr/bin/env bash
# Full mutmut run over the backend modules [tool.mutmut] in backend/pyproject.toml mutates, then the
# score check: run by .github/workflows/mutation.yml, which uploads backend/reports/mutation/.
# Run locally from the repo root (syncs the locked backend install, mutmut included):
#   TMPDIR=$HOME/.cache/mutation-tmp bash scripts/ci/mutation.sh
# Arguments go to `mutmut run` as mutant-name globs, to run part of it: ... mutation.sh 'kafka_web.services.offsets.*'
set -euo pipefail
cd "$(dirname "$0")/../../backend"
# Score = (killed + timeout + suspicious + segfault) / (those + survived + no_tests); skipped is left out.
THRESHOLD="${MUTATION_THRESHOLD:-79}"
# The test guard. The unit tests use fake Kafka clients, an in-memory keyring and tmp_path config
# directories, but a mutant can undo that: `create_app()` falls back to ~/.config/kafka-web and the
# OS keyring. So mutants get a throwaway HOME and keyring's null backend, and inherit no config
# or static directory.
unset KAFKA_WEB_CONFIG_DIR KAFKA_WEB_STATIC_DIR
mutant_home="$(mktemp -d)"
trap 'rm -rf "$mutant_home"' EXIT
# Where unprivileged user namespaces are allowed, the mutants also get a network namespace of their
# own (no network, an unused loopback), so none can reach a broker such as the dev stack on
# localhost:9092. Where they are not, the run uses the host network (CI starts no broker).
netns=()
if unshare --map-current-user --net true 2>/dev/null; then
  netns=(unshare --map-current-user --net)
else
  echo "no network namespace available: mutants run on the host network"
fi
# Every `uv run` uses the install synced here.
export UV_NO_SYNC=1

uv sync --locked
mkdir -p reports/mutation
# mutmut's progress line redraws with \r thousands of times: keep it out of the log and print its
# latest state once a minute, so a run cut off by the job timeout still shows how far it got.
progress() { tr '\r' '\n' < reports/mutation/mutmut-run.log | { grep -v '^[[:space:]]*$' || true; } | tail -n "$1"; }
rc=0
uv run ${netns[@]+"${netns[@]}"} env HOME="$mutant_home" PYTHON_KEYRING_BACKEND=keyring.backends.null.Keyring \
  mutmut run --max-children 2 "$@" > reports/mutation/mutmut-run.log 2>&1 &
pid=$!
while ! timeout 60 tail --pid="$pid" -f /dev/null; do echo "$(date -u +%H:%M:%S) $(progress 1)"; done
wait "$pid" || rc=$?
progress 3
[ "$rc" -eq 0 ] || { echo "mutmut run failed (exit $rc)"; exit "$rc"; }
uv run mutmut export-cicd-stats
cp mutants/mutmut-cicd-stats.json reports/mutation/
# Without the mutants a partial run (globs) left unchecked.
uv run mutmut results | { grep -v ': not checked$' || true; } > reports/mutation/mutmut-results.txt
echo "--- surviving / untested mutants (mutmut show <name> prints the diff) ---"
cat reports/mutation/mutmut-results.txt
echo "--- stats ---"
cat reports/mutation/mutmut-cicd-stats.json; echo
uv run python - "$THRESHOLD" reports/mutation/mutmut-cicd-stats.json <<'PY'
import json, math, sys
threshold = float(sys.argv[1])
s = json.load(open(sys.argv[2]))
caught = s["killed"] + s["timeout"] + s["suspicious"] + s["segfault"]
scored = caught + s["survived"] + s["no_tests"]
score = math.floor(caught / max(scored, 1) * 1000 + 0.5) / 10
print(f"mutation score {score} (threshold {threshold:g})")
sys.exit(0 if score >= threshold else 1)
PY
