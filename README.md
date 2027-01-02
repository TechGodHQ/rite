# Rite

> **Iris transports things. Rite reacts to things.**

Rite is a self-hostable, minimal event-to-action runtime. It receives authenticated events, normalizes them, matches TOML-configured handlers, and forwards matching events to actions.

```text
GitHub webhook      ──> Rite ──> configured HTTP action
Uptime Kuma webhook ──> Rite ──> configured HTTP action
Iris event          ──> Rite ──> configured HTTP action
```

## Quick start

Create `rite.toml`:

```toml
[[rites]]
name = "github-pr-opened"
source = "github"
match = { event_type = "pull_request", action = "opened" }
action = { type = "http_post", url = "https://example.test/hooks/pr" }

[sources.iris]
enabled = true
base_url = "http://127.0.0.1:9876"

# Required when this ingress source is enabled.
[sources.uptime_kuma]
enabled = true
secret = "change-me"
```

Run it:

```bash
RITE_GITHUB_WEBHOOK_SECRET=change-me cargo run -p rite-cli -- --config rite.toml
```

Endpoints:

- `GET /health` — returns `ok`
- `GET /status` — live process-local event/action counters (HTTP-only)
- `GET /sources` — configured source adapters
- `GET /watches` — configured dead-man watches projected from the committed durable snapshot
- `GET /watches/{name}` — one configured dead-man watch projected from the committed durable snapshot
- `POST /event/github` — authenticated GitHub webhook ingress using `X-Hub-Signature-256`
- `POST /event/uptime_kuma` — authenticated Uptime Kuma webhook ingress using base64 `Signature` HMAC-SHA256
- `POST /mcp` — stateless MCP Streamable HTTP endpoint serving the generated read tools (`list_sources`, `list_handlers`, `get_handler`, `list_watches`, `get_watch`) on the same listener

### Process status

`GET /status` returns a JSON snapshot from the running Rite process with exactly
these fields: `events_received`, `events_matched`, `actions_succeeded`,
`actions_failed`, `uptime_seconds`, and `handlers_loaded`. The counters and
uptime are process-local and reset when Rite restarts; they are not persisted,
aggregated, or a view into another running server.

Status is intentionally HTTP-only. `rite-cli` reads local configuration rather
than connecting to a running server, so it does not expose potentially
misleading live metrics; the MCP manifest likewise has no status tool.

## CLI and MCP

Rite's agent-facing read operations are generated from `api/operations.yaml` and run through the
same `execute_operation` dispatch as HTTP. They load the local configuration and print JSON, so
no HTTP server or webhook secret is required:

```bash
cargo run -p rite-cli -- list-sources --config rite.example.toml
cargo run -p rite-cli -- list-handlers --config rite.example.toml
cargo run -p rite-cli -- get-handler github-pr-opened --config rite.example.toml
cargo run -p rite-cli -- list-watches --config rite.toml
cargo run -p rite-cli -- get-watch builder-01 --config rite.toml
```

`list-watches` and `get-watch` project the last committed durable watch snapshot
read-only. Each response carries `observation_kind: "durable_snapshot"`,
`snapshot_version` and `snapshot_written_at`; per-watch fields include `name`,
`enabled`, `window_secs`, `last_seen`, `next_deadline` (the persisted silence
boundary, never recomputed at read time), `last_fired_at`, `pending`,
`last_outcome` and `status` (`armed`, `firing` or `degraded`). Timestamps are
integer Unix milliseconds UTC. The read path never locks, creates, repairs,
arms or evaluates watch state; missing, corrupt, unsupported or incomplete
state returns one structured state-unavailable error. Zero configured watches
returns an empty list, and an unconfigured name is not found.

`rite serve --config rite.toml --github-webhook-secret "$RITE_GITHUB_WEBHOOK_SECRET"` explicitly
starts the server; omitting the subcommand remains equivalent for compatibility.

The same running server exposes an MCP Streamable HTTP endpoint at `POST /mcp` on the shared
listener. It serves the committed `generated/mcp.json` manifest through the `hydra-mcp-http`
runtime with server name `rite`: `tools/list` returns exactly `list_sources`, `list_handlers`,
`get_handler`, `list_watches`, and `get_watch`, and `tools/call` dispatches through the same
`execute_operation` implementation as
the HTTP and CLI surfaces. Requests must be JSON-RPC 2.0 POSTs with `Content-Type:
application/json`, `Accept: application/json, text/event-stream`, `MCP-Protocol-Version:
2026-07-28`, and the matching `Mcp-Method` (plus `Mcp-Name` for tool calls); any request that
presents an `Origin` header is rejected. `/status` remains HTTP-only and is deliberately not an
MCP tool. No separate MCP process, listener, or credential is required.

When enabled, the Iris source subscribes to `GET /v1/events` in the background. Set
`sources.iris.api_token` (or `RITE_IRIS_API_TOKEN` in Docker) when Iris requires bearer
authentication; Rite sends it only as the subscription's `Authorization: Bearer` header, including
on reconnects. Without a token Rite warns at startup so legacy unauthenticated Iris deployments
remain supported. It reconnects with exponential backoff (1–60 seconds), so Rite remains healthy
while Iris is unavailable. Iris messages become `source = "iris"` events. `event_type` is the Iris message kind and metadata
contains `provider`, `source_id`, `sender`, `kind`, `iris_metadata`, and the complete original
Iris message under `message` for future matching needs.

### Durable Iris receipts

Durable notification mode is an explicit opt-in local state boundary:

```toml
[sources.iris]
enabled = true
base_url = "http://iris.internal:9876"
api_token = "..."

[sources.iris.receipt_state]
path = "/var/lib/rite/iris-receipts.json"
max_receipts = 4096
```

With `receipt_state` configured, every received Iris message is committed to a versioned JSON
state file (mode `0600`, one process lock) together with its opaque replay cursor before the
event is acknowledged or the reconnect checkpoint may advance. The state directory must not be
group- or world-writable, so another local account cannot replace the state or lock file. The
same atomic replacement pins the complete handler-configuration fingerprint and the selected
handler plan (each handler name plus its action fingerprint), so a restart never re-plans a
checkpointed message against changed configuration: if the running handlers differ from the
pinned plan, startup replay refuses that receipt, logs the secret-free mismatch reason, and
leaves the receipt pending for explicit operator reconciliation or reset. The deduplication
identity is the persisted subscription identity (`iris:<normalized base_url>`) plus the stable
Iris message ID, so replayed frames and recovery sweeps never dispatch a second action for the
same message; a recognized replay is recorded with the explicit
`deduplicated_no_second_receipt` disposition. `max_receipts` is the bounded retention and
deduplication horizon: only terminally handled records are pruned, oldest first, and pending
receipts are never discarded.

On first start Rite records a retained-history baseline through Iris's generated `/v2` reader
without dispatching historical messages, so enabling durable mode on an existing inbox does not
replay old work. A rejected or expired replay cursor (`400 invalid_replay_cursor`, `409
replay_cursor_expired`) and an `inbox_live_buffer_overflow` control record are persisted as
visible degraded states (logged and recorded in the state file, never a silent future-only
reset). Recovery reconnects without the stale cursor, reconciles missing inbound messages from
Iris-managed retained history, and clears the degraded record. Retained coverage declared
`partial` with reason `source_limited` is the declared boundary of Iris-managed ingest storage;
any other non-complete coverage fails closed with the reason recorded as the unresolved gap.

Corrupt, unsupported-schema, group-readable state, a group/world-writable state directory, or
subscription-mismatched state fails startup.
The explicit reset procedure is: stop Rite, move or delete the state file (and its `.lock`
sibling), then restart; Rite then records a fresh baseline. Pending receipts are replayed against
their pinned handler plan at startup, and receipts whose handler deliveries are all final are
finalized on reopen. The state file can contain pending message bodies, so treat it as private.
The initial retained-history baseline must fit within `max_receipts`; otherwise startup fails
closed with a visible `retained_history_reconciliation_failed` degraded record.

### Durable per-handler deliveries

The same opt-in receipt state carries a per-handler delivery ledger. Before any send, Rite
persists one delivery record per planned handler, with a stable delivery ID derived from the
subscription identity, message identity, handler name and pinned action fingerprint. The
`attempting` state is persisted before the request leaves Rite, so a crash between a send and its
recorded outcome can never be mistaken for a provably non-dispatched attempt. Records carry
bounded states (`pending`, `attempting`, `accepted`, `retry_wait`, `uncertain`, `terminal`),
attempt counts, the next permitted retry and content-free diagnostics (error class and HTTP
status only). URLs, headers, bodies and credential values are never written into a delivery
record.

Retry is deliberately narrow. Only a connect-class failure proves the request never reached the
receiving boundary; those attempts retry with capped exponential backoff up to
`delivery_max_attempts`. A non-success HTTP response, a post-dispatch timeout (including a
timeout after the receiver accepted the request), any other transport failure after dispatch,
and an `attempting` record found at startup become `uncertain` and are never retried
automatically: Rite cannot prove that a remote side effect did not occur, and Iris
`send_message` declares no receiving idempotency contract. Invalid action construction and
exhausted safe retries become `terminal`. Accepted or uncertain siblings are never re-run; each
handler delivery is independent.

Delivery policy bounds are optional under `[sources.iris.receipt_state]`:

```toml
delivery_timeout_ms = 10000      # 100..=300000; default 10000
delivery_max_attempts = 5        # 1..=10; default 5
delivery_base_backoff_ms = 500   # >=10; default 500
delivery_max_backoff_ms = 60000  # >= base; default 60000
```

`GET /status` exposes read-only health under `durable_deliveries` (whether the ledger is active)
and `deliveries` (`pending`, `attempting`, `retry_wait`, `due_retry_wait`, `accepted`,
`uncertain`, `terminal`, `pending_receipts`). Uncertain and terminal deliveries remain visible
there and in the state file. This slice adds no automatic and no mutating operator operation.
The documented operator decision path is: stop Rite, inspect the content-free delivery records
and `/status`, decide whether the original notification must be re-sent out-of-band while
acknowledging the duplicate risk, then either restore the exact pinned handler configuration for
an already-scheduled retry or follow the explicit reset procedure above. Rite never claims a
delivery it cannot prove.

The webhook `POST /event/{source}` path is unchanged: it executes matching handlers synchronously
and remains non-durable. Durable delivery mode is opt-in for the Iris subscription's durable
receipts only.


### BotSitter change stream

BotSitter publishes an ordered change stream and never wakes anyone itself; Rite is the
consumer. When enabled, Rite follows `GET /changes` from the BotSitter contract, keeps a
durable position and reconnects with exponential backoff (1–60 seconds). Reads are
unauthenticated until BotSitter's own auth slice lands, so `api_key` is optional; when set
it is sent only as the request's `Authorization` header and never appears in logs, status
or durable state.

```toml
[sources.botsitter]
enabled = true
base_url = "http://botsitter.internal:9877"
api_key = "..."

[sources.botsitter.receipt_state]
path = "/var/lib/rite/botsitter-receipts.json"
max_receipts = 4096
```

Changes become `source = "botsitter"` events with `event_type` `message`, `question`,
`answer`, `status` or `task`; metadata carries `topic_id`, `task_id`, `author_id`,
`author_kind` (`person` or `agent`) and the change cursor. Topic and folder changes only
advance the position. The first start with no durable position records a baseline at the
current head so enabling the source never replays history; a `409 unknown_cursor` is
recorded as a visible degraded state and rebaselines visibly. Reply only to people with a
handler such as `match = { event_type = "message", author_kind = "person" }` (see
`rite.example.toml`).

With `receipt_state` configured, every deliverable change is committed with its cursor
before the checkpoint advances, reusing the same durable receipt and per-handler delivery
ledger as Iris under a `botsitter:<base_url>` subscription identity: a restarted stream
resumes at the committed cursor, replayed change identities never dispatch a second action,
and accepted per-handler deliveries are never repeated. Delivery policy fields are the
same as under `[sources.iris.receipt_state]`, and `GET /status` reports the combined
`durable_deliveries` and `deliveries` health of every active durable subscription.


## Self-hosting with Docker

Published images are available from GitHub Container Registry after a release tag:
`ghcr.io/techgodhq/rite:<version>` (or `:latest`). Supply a webhook secret and,
when Rite should subscribe to Iris events, its private Iris URL:

```bash
docker run --rm \
  --name rite \
  --publish 127.0.0.1:8080:8080 \
  --env RITE_GITHUB_WEBHOOK_SECRET="${RITE_GITHUB_WEBHOOK_SECRET}" \
  --env RITE_IRIS_BASE_URL="http://iris.internal:9876" \
  --env RITE_IRIS_API_TOKEN="${RITE_IRIS_API_TOKEN}" \
  ghcr.io/techgodhq/rite:latest
```

`RITE_GITHUB_WEBHOOK_SECRET` is required for authenticated GitHub webhook
ingress. Omit `RITE_IRIS_BASE_URL` when you do not want an Iris subscription. Set
`RITE_IRIS_API_TOKEN` whenever that Iris instance has `IRIS_API_TOKEN` configured; it is not
written to logs.
For a complete private-network example with both services, use the Iris
repository's [`deploy/docker-compose.yml`](https://github.com/TechGodHQ/iris/blob/main/deploy/docker-compose.yml).

## HTTP actions

`http_post` forwards the normalized event as JSON by default. A handler may
instead set `body_template` to render a deterministic text body using
`{{event_type}}`, `{{action}}`, `{{title}}`, `{{body}}`, or nested event
metadata such as `{{metadata.provider}}`; missing fields render empty. Optional
`headers` are forwarded verbatim. Templated bodies default to
`Content-Type: text/plain` unless that header is explicitly set.

For a JSON API that needs a custom object, use `body_json` instead of
`body_template` (the two modes are mutually exclusive). It accepts nested TOML
tables and arrays, strings, booleans, integers, finite floats, and scalar roots.
TOML datetimes and non-finite floats are rejected; TOML has no null value, and
Rite does not invent a null sentinel. Only configured string leaves are
interpolated. The supported placeholders are the same event fields above;
malformed or unknown placeholders are rejected while loading configuration.
Each inserted value is treated as opaque string data and is never rescanned or
parsed as JSON. A missing or null referenced value fails that action without
sending it; non-string metadata is represented as JSON text within the string
leaf. Static object keys, URLs, headers, and credentials remain configuration
owned.

Structured mode sets `Content-Type: application/json` by default. An explicit
content type may be `application/json` or `application/json; charset=utf-8`
(case-insensitive; quoted UTF-8 is also accepted). Other media types, parameters,
charsets, or duplicate case-insensitive content-type headers are rejected during
configuration loading. These rules apply only to `body_json`; legacy text and
no-template request behavior is unchanged.

```toml
[[rites]]
name = "deploy-alert"
source = "iris"
match = { body_contains = "URGENT" }
action = { type = "http_post", url = "https://hooks.example.test/alerts", body_template = "{{title}}: {{body}}" }

[[rites]]
name = "structured-iris-message"
source = "iris"
match = { event_type = "text" }
action = { type = "http_post", url = "https://api.example.test/messages/synthetic-thread", body_json = { body = "{{body}}", provider = "telegram.synthetic" } }
```

The second example keeps the provider instance fixed in configuration while
preserving arbitrary message text as a JSON string. Rite remains a generic HTTP
action runner and does not add provider-specific action types.

## Compound matching

Flat `match` tables AND every entry. For OR or negation, compose conditions
with `all_of`, `any_of`, and `not` — arbitrarily nestable, with leaf keys
keeping exactly the semantics above:

```toml
[[rites]]
name = "page-on-critical"
source = "iris"
match = { any_of = [{ severity = "critical" }, { body_contains = "URGENT" }] }
action = { type = "http_post", url = "https://hooks.example.test/pages" }

[[rites]]
name = "real-prs-only"
source = "github"
match = { all_of = [{ event_type = "pull_request" }, { not = { draft = true } }] }
action = { type = "http_post", url = "https://hooks.example.test/reviews" }

[[rites]]
name = "inbox-attention"
source = "iris"
match = { all_of = [{ path_equals = { path = ["metadata", "message", "source"], value = "agent_hook" } }, { path_equals = { path = ["metadata", "message", "metadata", "schema_version"], value = 1 } }, { path_equals = { path = ["metadata", "message", "metadata", "installation_id"], value = "synthetic-alpha" } }, { path_equals = { path = ["metadata", "message", "metadata", "event_kind"], value = "attention_required" } }, { path_equals = { path = ["metadata", "message", "metadata", "direction"], value = "inbound" } }, { path_equals = { path = ["metadata", "message", "metadata", "content_opt_in"], value = true } }] }
action = { type = "http_post", url = "https://hooks.example.test/inbox" }
```

`path_equals` takes a literal array of object keys rooted at the normalized
`RiteEvent` JSON shape and a scalar string, integer, or boolean value. It never
splits keys on dots, traverses arrays, or infers a source/provider. A missing
path, `null`, or wrong JSON type is a non-match; malformed paths and
non-scalar expected values are rejected while loading configuration.

`all_of` and `any_of` take nonempty arrays of condition tables; `not` takes
one condition table. A table mixing operators with other keys — or using two
operators as siblings — is rejected at config load with an actionable error.
Structured values must use their declared grammar: an inline table under
`all_of`/`any_of`, an array under `not`, or any table/array under an ordinary
leaf key is rejected rather than silently becoming a non-matching leaf. A
scalar under an operator-named key (for example, `not = "draft"`) remains an
ordinary metadata lookup exactly as before, so existing scalar configurations
never change meaning.

## Dead-man watches

`[[watches]]` arms an internal dead-man switch when Rite starts and re-arms it
whenever an authenticated GitHub/Uptime Kuma webhook or admitted Iris event
matches both `watch_source` and `match`. A deadline creates one internal
`monitor:deadline_exceeded` firing for that watch's configured generic action;
it is not sent through ordinary handlers or back through event admission.
Overdue windows coalesce, and a heartbeat never cancels a firing already
committed for delivery.

Watches require an explicit durable state path and windows of at least four
seconds (the evaluator ticks once per second):

```toml
[watch_state]
path = "./rite-watch-state.json"

[[watches]]
name = "builder-heartbeat"
watch_source = ["iris"]
match = { all_of = [{ event_type = "text" }, { body_contains = "builder-01 heartbeat" }] }
window_secs = 60
action = { type = "http_post", url = "https://hooks.example.test/dead-man" }

[sources.iris]
enabled = true
base_url = "http://127.0.0.1:9876"
```

State is versioned, written with private file permissions, atomically replaced
and synced, and protected by a process-lifetime exclusive lock. A second Rite
serve process using the same state path fails closed. Generated read-only CLI
operations do not create or initialize watch state. Required state failures
stop the whole Rite process; they are not warnings while serving continues.

Deadlines are saved as absolute UTC Unix-millisecond boundaries and a durable
nondecreasing high-water mark. On recovery, Rite requires a representable host
UTC sample at least as large as that mark, then maps saved boundaries once into
the new process's monotonic epoch. During that epoch all new logical times come
from the paired host/monotonic sample, not from later wall-clock reads. This
assumes the host UTC clock reflects elapsed time across shutdowns and reboots;
Rite cannot detect every hidden forward step or cross-boot clock manipulation.
If valid saved obligations cannot be compared to host time, startup fails before
the listener binds and the saved bytes/deadlines are left untouched.

Each logical firing retains one event identity and at most three durably
reserved HTTP attempts. Each request is bounded to ten seconds; an observed
unacknowledged result waits five seconds after attempt one or thirty seconds
after attempt two. A crash during an attempt resumes only after its saved
reservation time plus the ten-second bound and that ordinal's delay. HTTP 2xx
is considered accepted only after that outcome is durably recorded. An
uncertain attempt may have reached its receiver, so retrying can cause
duplicates; a later success retains that uncertainty. No exactly-once or
eventual-delivery guarantee is implied.
The pending record keeps the synthetic event and a SHA-256 action-configuration
fingerprint, not the source heartbeat body or credential values. A changed
action cannot silently redirect an already-pending firing after restart.

## Development

```bash
cargo build --all-targets
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
cargo fmt --all -- --check
```

Rite normalizes GitHub `push` and `pull_request` payloads plus Uptime Kuma heartbeats, matches configured handlers, and executes `http_post` actions with the normalized event as JSON. Uptime Kuma heartbeats require a configured secret; `status` maps deterministically to `up` (info), `down` (critical), `pending` (warning), or `maintenance` (info). Matching-safe metadata includes `monitor_name`, `monitor_id`, `status`, plus present URL/timing fields; Kuma's `msg` becomes the optional event body.
