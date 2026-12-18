# kafka-web

A local, single-user web UI for browsing and operating Apache Kafka clusters. FastAPI (Python 3.12)
and `confluent-kafka` on the back, React + TypeScript (Vite, Tailwind) on the front. Several clusters
can be open at once, each in its own browser tab.

- Topics: list, filter, config (human-readable sizes and durations), partition/replica/ISR summary.
- Messages: snapshot consume (earliest / latest / offset / timestamp), live stream over a WebSocket,
  single publish and bulk publish (CSV or JSON file). Text, JSON and binary (base64) payloads.
- Search: a topic's **Search** tab scans the whole topic (or one partition, from earliest, an offset
  or a timestamp, optionally up to an end time) for messages whose key equals or contains, value
  contains, or header `name` equals a text (case-sensitive, on the raw bytes). It streams matches
  and progress over a WebSocket and stops at the end of the range or at a cap: by default 1,000,000
  messages scanned, 60 s or 200 matches (at most 10,000,000, 300 s and 1,000), the same on every
  cluster. Key, value and header values over 64 KiB are cut in the results and marked. At most two
  searches run at once; a search never follows new messages (that is the live stream).
- Consumer groups: list, members, committed offsets and lag, create, delete, and reset offsets of
  one topic, on all or chosen partitions, to earliest, latest, a timestamp, an explicit offset per
  partition or a shift by N. A reset is previewed first (`POST .../reset/preview`): targets outside
  a partition's `[earliest, end]` are clamped into it and flagged, and partitions not chosen keep
  their offsets. The UI then commits exactly the previewed targets (as `to_offset`), so nothing
  that moved after the preview changes what is committed.
  **Load lag** on the groups list fills in every group's member count and total lag (up to 500
  groups, read-only, so it also works on read-only clusters); **Download offsets CSV** saves one
  row per committed partition (`group,topic,partition,committed,end,lag,captured_at,error`) and
  asks you to narrow the filter above 500 groups. A topic's **Consumers** tab lists the groups
  that read it.
- Browsing leaves no trace on the cluster: consumers use a throwaway `kafka-web-<uuid>` group id,
  `assign()` instead of `subscribe()`, and never commit.

Not goals: Schema Registry / Avro / Protobuf, topic create/delete, ACLs, multi-user or remote use.

## Prerequisites

- [uv](https://docs.astral.sh/uv/) (it installs Python 3.12 and the backend dependencies)
- Node 24 (the version in `.nvmrc`) and npm
- A working OS keyring (Secret Service / GNOME Keyring / KWallet on Linux, Keychain on macOS). Needed
  as soon as you save a cluster with a SASL password.
- podman (or Docker) only for the dev Kafka stack and the integration tests

## Run

```bash
cd frontend && npm ci && cd ..   # once
./start.sh                       # dev: uvicorn --reload on :8000 + Vite on :5173 (open :5173)
./start.sh prod                  # builds the frontend if stale, serves UI and /api from :8000
```

`./start.sh prod` skips the frontend build when `frontend/dist/index.html` is newer than `frontend/src`,
`index.html`, `package.json`, `package-lock.json`, `vite.config.ts` and `tsconfig*.json`; set
`KAFKA_WEB_REBUILD=1` to force a build.

The server binds `127.0.0.1` only. Open <http://127.0.0.1:8000> (prod) or <http://localhost:5173>
(dev), add a cluster in the UI and connect.

### Trust model: local use only

kafka-web is a local tool for one person on their own machine. It is not built to be served to
anyone else, and this is a deliberate choice, not a gap waiting to be filled.

- **Use it locally only.** Run it on your own workstation and open it in a browser on that same
  machine.
- **Never bind it beyond loopback.** `./start.sh` binds `127.0.0.1` (the backend on `:8000`, and
  in dev mode Vite on `:5173`). Do not edit the `--host 127.0.0.1` in `start.sh` or `server.host`
  in `frontend/vite.config.ts` to `0.0.0.0` or a LAN address, and do not put it behind a reverse
  proxy, a tunnel or a port forward. The loopback bind is what keeps other machines out. The
  `Host` allowlist below is not a substitute: it stops browsers being steered at the app by DNS
  rebinding, but any other client can send `Host: localhost`.
- **Every local process is trusted.** There is no login, session or token, and none is planned:
  any process that can open a connection to `127.0.0.1:8000` gets the whole API. That includes
  other programs you run, other user accounts on the same machine and containers that share the
  host network. Such a process can read messages and open live streams on every saved cluster;
  publish, create and delete consumer groups and reset offsets on every cluster that is not
  `read_only`; add, edit or delete clusters; and connect to or test a saved cluster with its stored
  SASL password (kafka-web only sends that password to the brokers, protocol and mechanism it was
  saved for, see [Security behaviour](#security-behaviour)). The `Origin` check below stops
  other *web pages* in your browser; it does not stop a local program, which simply sends no
  `Origin` header. A process running as your own user can also read `~/.config/kafka-web` and,
  usually, your keyring directly, without going through kafka-web at all.
- **`read_only` and the typed confirmations guard against mistakes, not against other
  processes.** The confirmations only ask for a name the caller already knows, so a local program
  can also make a read-only cluster writable through the API. Still mark clusters you must not
  change by accident `read_only: true` (production envs default to it, see
  [Write protection](#write-protection)).
- **If kafka-web is ever served to other people,** it first needs real authentication (OIDC or
  sessions), a per-user owner on each cluster and its keyring entries, and a configurable
  allowed-host list. That would be a new design, not a setting.

### Security behaviour

- Only `127.0.0.1` and `localhost` are accepted as the `Host` header (TrustedHost), and every
  state-changing request (POST/PUT/DELETE/PATCH) and the live-stream WebSocket must come from a
  same-origin page when it sends an `Origin` (`Origin` matches the `Host`); a request without an
  `Origin`, such as `curl`, passes. Together this defends against DNS rebinding and cross-site
  requests from other web pages in your browser. There is no login: anyone who can reach
  `127.0.0.1:8000` can use your clusters (see [Trust model](#trust-model-local-use-only)).
- Other web pages cannot frame the UI: every backend response sends `X-Frame-Options: DENY` and
  `Content-Security-Policy: frame-ancestors 'none'`, which stops clickjacking of one-click actions
  such as connect and disconnect. This protects prod mode (`./start.sh prod`) only; in dev mode the
  page is served by Vite, which does not send these headers.
- Secrets (SASL password) live **only** in the OS keyring (service `kafka-web`, user
  `<cluster>:sasl_password`). There is no plaintext fallback: without a usable keyring, saving a
  cluster with a password fails with a clear error. No endpoint returns a secret and none is logged.
  A saved password is reused only for the same bootstrap servers, security protocol and SASL
  mechanism; changing any of them on the edit form requires entering the password again.
- A failed connection test or connect reports only one of three reasons: the brokers cannot be
  reached (refused, timed out and unresolvable look the same), the TLS handshake failed, or
  authentication failed. librdkafka's detailed error goes to the server log, so the test cannot be
  used to map which hosts and ports this machine reaches.
- Truststore passwords are used once for conversion and never stored.
- TLS certificate and hostname verification cannot be turned off: for `SSL` and `SASL_SSL` clusters
  every client runs with `enable.ssl.certificate.verification=true` and
  `ssl.endpoint.identification.algorithm=https`, whatever `extra` says. The API rejects either key
  in `extra`; an older `clusters.yaml` entry that sets one still loads, and the forced value wins.

## Configuration

Clusters are stored in `~/.config/kafka-web/clusters.yaml` (directory `0700`, files `0600`); it holds
no secrets and can be edited by hand. A hand edit of the Kafka settings (bootstrap servers,
security, SASL, truststore, `extra`) takes effect the next time the cluster connects, for every
view (topics, groups, publish, snapshot and live stream alike): an open connection keeps the
settings it was opened with, so press Disconnect on the cluster or restart kafka-web to apply it.
Three things follow the file at once instead: the `read_only` flag (the write guard reads it on
every request, so a hand edit to `read_only: false` allows writes immediately), and the cluster
list and status panel, which show the file's values even while a connection still uses the old
ones. Edits made in the UI apply at once, because saving closes the connection.
Set `KAFKA_WEB_CONFIG_DIR` to use another directory, e.g. for
a scratch run:

```bash
KAFKA_WEB_CONFIG_DIR=$(mktemp -d) ./start.sh prod
```

A cluster has a lowercase name (`^[a-z0-9][a-z0-9-]{0,62}$`, immutable), an `env` tag (`dev`, `stg`,
`prd`, ...), optional `region`, `bootstrap_servers` (a comma-separated list of at most 20
`host:port` entries: a host name, IPv4 address or bracketed IPv6 address such as `[::1]:9092`, and a
port from 1 to 65535, with no `PLAINTEXT://`-style prefix; the API answers 422 for anything else, while
an older `clusters.yaml` entry still loads), `security_protocol`
(`PLAINTEXT` | `SSL` | `SASL_PLAINTEXT` | `SASL_SSL`), `sasl_mechanism` (`PLAIN` | `SCRAM-SHA-256` |
`SCRAM-SHA-512`), `sasl_username`, `read_only`, and optional librdkafka tuning properties in
`extra`. Only these keys are accepted (exact match):
`client.rack`, `debug`, `isolation.level`, `socket.timeout.ms`, `socket.keepalive.enable`,
`socket.connection.setup.timeout.ms`, `metadata.max.age.ms`, `topic.metadata.refresh.interval.ms`,
`request.timeout.ms`, `message.timeout.ms`, `fetch.max.bytes`, `max.partition.fetch.bytes`,
`fetch.wait.max.ms`, `fetch.min.bytes`, `receive.message.max.bytes`, `message.max.bytes`,
`linger.ms`, `batch.size`, `batch.num.messages`, `compression.type`, `broker.address.family`,
`reconnect.backoff.ms`, `reconnect.backoff.max.ms`. The API answers 422 for any other key. An older
`clusters.yaml` entry with another key still loads, but the key is ignored when the cluster
connects, with a warning in the log that names the key (never its value).
Deleting a cluster removes its YAML entry, keyring secret and PEM file and closes its connection and
streams.

### Truststores

`SSL` and `SASL_SSL` clusters **require a truststore**; there is no fallback to system CAs. Upload it
in the form (or paste base64) in any of these formats: **JKS, JCEKS, PKCS12, DER (single
certificate) or PEM**. The format is detected from the content and converted once, at save time, to
a PEM bundle under `truststores/<cluster>.pem`, because librdkafka only reads PEM. Provide the
truststore password when the store needs one. A wrong password, an unknown format, or a file with
no certificates fails the save. A cluster whose PEM file is missing, or whose SASL secret is missing
from the keyring, is shown as *unusable* with the reason.

### Write protection

- A cluster with `read_only: true` rejects every write with `403 read_only_cluster`: publish
  (single and bulk), reset offsets, create group, delete group.
- `read_only` defaults to `true` when `env` is a production env (`prd`, `prod` or `production`, any
  case) and to `false` otherwise when a cluster is added: the form, `POST /api/clusters` without
  `read_only`, or a hand-written `clusters.yaml` entry without it. An explicit `read_only: false`
  still wins. Saving writes the resolved value to `clusters.yaml`.
- `PUT /api/clusters/<name>` without `read_only` (or with `null`) keeps the saved value, except that
  moving a cluster to a production `env` makes it `true` unless it already was a writable production
  cluster.
- A cluster can only be, or stay, writable on production without typing its name if it already was
  writable on production. An edit whose result is writable needs `confirm_name` equal to the cluster
  name (the form asks you to type it) when the saved cluster was read-only and the saved or the new
  `env` is a production env, or when the new `env` is a production env and the saved cluster was not
  writable on production. Without a matching name it is `422 confirmation_mismatch` on `confirm_name`
  and nothing is saved.
- Otherwise the destructive actions need a **typed confirmation** (the UI asks you to type the name;
  the API field is `confirm`): reset offsets and delete group take the group id, bulk publish takes the
  topic name. A mismatch is `422 confirmation_mismatch`.

### Limits and timeouts

- Bulk upload: 10 MB per file and 100,000 rows. A format starting with `[` is JSON, anything else is
  CSV.
- Snapshot consume: `count` 1 to 10,000, `timeout` 1 to 60 s. The request may take up to 10 s of
  setup (metadata, offsets) plus `timeout` of collection, and stops early once every partition has
  reached the end offset seen at the start.
- Live stream: a bounded queue (1,000 messages, 64 MiB). A `latest` tail drops the oldest messages
  under pressure and tells the client how many. A replay (`offset` or `timestamp` start) drops
  nothing: while the queue is full the worker stops polling (it holds the one message it already
  has) until the browser has made room, and librdkafka's bounded prefetch then stops fetching, so
  a replay runs at the pace the browser takes messages. librdkafka reads ahead up to 8 MiB or
  100,000 messages, whichever comes first (with very small messages that can be tens of MiB).
  A stalled browser means a stalled replay: a broker failure is only noticed once polling
  resumes (a stop is honoured at once). If all brokers become unreachable the stream ends with an
  error frame instead of hanging.
- Group ids: creating a group refuses ids containing `/` and the ids `.` and `..` (`422` on
  `group_id`), because the group routes take the id as one path segment. A group with `/` in its id
  that another tool created is listed but can't be opened, reset or deleted in kafka-web; use
  `kafka-consumer-groups.sh` for it.
- Every admin call has a 10 s timeout (`504 kafka_timeout`); other broker problems are
  `502 broker_unreachable` and similar.

## Dev Kafka stack

`dev/compose.yaml` runs one KRaft broker (`apache/kafka:3.9.1`) with two listeners on `127.0.0.1`:

| Port | Protocol | Credentials |
|---|---|---|
| 9092 | PLAINTEXT | none |
| 9094 | SASL_SSL, SASL/PLAIN | `app` / `app-secret` (also `admin` / `admin-secret`) |

Topic auto-creation is off; create topics with the broker's CLI. The ports are published on
`127.0.0.1` only, so librdkafka logs a harmless `Connect to ipv6#[::1]:9094 failed: Connection
refused` line before it falls back to IPv4.

```bash
dev/gen-certs.sh                                  # once: dev/certs/{ca.pem,broker.pem,truststore.jks}
uvx podman-compose -f dev/compose.yaml up -d      # no compose provider is installed by default
podman exec kafka-web-dev /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic demo --partitions 3
uvx podman-compose -f dev/compose.yaml down       # stop and remove
```

(`docker compose -f dev/compose.yaml ...` works the same.) `gen-certs.sh` refuses to overwrite
existing certificates unless you pass `--force`; it needs only `openssl` and the backend's `uv`
environment (the JKS is written with pyjks, no Java).

In the UI add two clusters:

- PLAINTEXT, bootstrap `localhost:9092`.
- SASL_SSL, bootstrap `localhost:9094`, mechanism `PLAIN`, user `app`, password `app-secret`,
  truststore `dev/certs/truststore.jks` with password `changeit` (this exercises JKS to PEM).

Notes: the SASL_SSL listener is named `EXTERNAL` in the broker config because the image entrypoint
refuses a PEM keystore on a listener whose name looks like `SSL://`/`SASL_*`; the security protocol
map still makes it SASL_SSL. The `:Z` flag on the certs mount relabels it for SELinux (Fedora).
Dev SASL uses `PLAIN` because the image cannot pre-provision SCRAM users simply; the app itself
supports all three mechanisms. The integration-test SASL_SSL broker enables `PLAIN` and
`SCRAM-SHA-512` and creates its SCRAM user through the admin API
(`alter_user_scram_credentials`) after start, so the SCRAM path is tested against a real broker;
the dev stack still uses `PLAIN` only.

## Tests

```bash
scripts/check.sh                       # ruff + unit tests (backend), eslint + tsc + vitest (frontend)
cd backend && uv run pytest -m integration   # real brokers in containers
```

CI (`.github/workflows/ci.yml`) runs both on every push to `main` and every pull request: one job
runs `scripts/check.sh`, the other the integration suite against the runner's Docker. Locally the
integration tests need a container engine of your own.

Integration tests start Kafka containers (`apache/kafka:3.9.1` by default, see below) through
Testcontainers and need a container engine API. On Fedora with rootless podman, enable the socket
once:

```bash
systemctl --user enable --now podman.socket
```

The tests default `DOCKER_HOST` to your user's rootless podman socket,
`unix:///run/user/<your UID>/podman/podman.sock` (set `DOCKER_HOST` to use another engine), and
disable the Ryuk reaper. Pull the image beforehand (`podman pull apache/kafka:3.9.1`). Unit tests
need neither Kafka nor a real keyring.

Two broker images are supported: `apache/kafka:3.9.1`, the default and the one CI runs, and
`apache/kafka:4.4.0`. Set `KAFKA_IT_IMAGE` to start every broker of a run from another image. The
test for a group whose member uses the KIP-848 `consumer` group protocol runs only on 4.x and is
skipped on 3.x. For example, the groups tests on 4.4.0:

```bash
podman pull apache/kafka:4.4.0
cd backend && KAFKA_IT_IMAGE=apache/kafka:4.4.0 uv run pytest -m integration tests/integration/test_groups_it.py
```

## Mutation testing

[mutmut](https://github.com/boxed/mutmut) 3.10.0 (in the backend's `dev` group) mutates the
backend except the live stream and runs the unit tests against each mutant. The frontend is not
mutated.

```bash
TMPDIR=$HOME/.cache/mutation-tmp bash scripts/ci/mutation.sh  # full run + score check, ~35 min
bash scripts/ci/mutation.sh 'kafka_web.services.offsets.*'     # only the mutants matching a glob
cd backend && uv run mutmut show <mutant name>                 # one mutant's diff
cd backend && uv run mutmut browse                             # inspect results interactively
```

Re-run mutants through `scripts/ci/mutation.sh '<glob>'`, not from `mutmut browse`: only the script gives mutants a throwaway `HOME`, the null keyring and (where `unshare` works) no network, so a mutant that falls back to the default config dir can't reach your real `~/.config/kafka-web` or keyring.

- **Scope** (`[tool.mutmut]` in `backend/pyproject.toml`): `backend/kafka_web/` except the live
  stream, `api/stream.py` and `services/stream.py` (`do_not_mutate`). They are left out to keep a
  local run under 45 minutes: a mutant that breaks the stream leaves its test blocked on a
  WebSocket receive until mutmut's wall timeout (about 2 minutes each), and a run over the whole
  package was on course for well over an hour. The entry points stay mutated: `main.py` has no
  function to mutate, and `openapi_dump.main` is tested.
- **Tests:** `pytest_add_cli_args_test_selection` runs `tests/unit` only (about 25 s unmutated).
  They use fake Kafka clients, an in-memory keyring and temporary config directories. The
  integration suite (`tests/integration`) needs Kafka containers and is left out, so the score is
  a lower bound: some survivors may be killed by an integration test. A mutant can still undo a
  test's isolation, so the script gives the mutants a throwaway `HOME` (never
  `~/.config/kafka-web`), keyring's null backend (never the OS keyring) and, where the system
  allows it (`unshare --map-current-user --net`), a network namespace of their own, so no mutant
  reaches a broker such as the dev stack. Without one the run uses the host network (CI starts
  no broker).
- **Baseline (2026-12-06):** 3786 mutants, 3192 killed, 10 timeouts, 584 survived, none without
  tests, score **84.6%** = (killed + timeout + suspicious + segfault) / (those + survived + no
  tests); 34 minutes locally with 2 workers. Each timeout is a mutant that makes a test hang (an
  endless loop or a wait nobody ends). Many survivors only change error-message text.
- **Threshold:** 79 (`MUTATION_THRESHOLD` in `scripts/ci/mutation.sh`); the run fails below it.
- **CI:** `.github/workflows/mutation.yml`, weekly (`27 4 * * 3`) and on manual dispatch, never on
  a push or pull request (mutmut has no diff mode) and not a required check. It uploads the
  `mutation-report` artifact (`mutmut-cicd-stats.json`, `mutmut-results.txt`) for 14 days. Locally
  the report lands in `backend/reports/mutation/` and the mutated tree in `backend/mutants/`; both
  are git-ignored.
- **Equivalent mutants:** when a surviving mutant cannot change behaviour, mark the line with
  `# pragma: no mutate` and a reason, e.g. `... # pragma: no mutate: <why no test can tell>`
  (`# pragma: no mutate block` on a `def` skips the whole function).

## Layout

```
backend/    FastAPI app (kafka_web/), tests/{unit,integration}
frontend/   Vite + React app; API types generated with `npm run gen:api`
dev/        compose.yaml, gen-certs.sh (local Kafka, certs)
scripts/    check.sh, ci/mutation.sh
start.sh
```
