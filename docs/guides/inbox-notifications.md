# Agent-message inbox notifications (v1)

This guide documents the verified v1 path from an existing Claude Code session
to one static notification destination:

```
Claude Code hook
  -> iris-claude-hooks bridge (durable local spool)
  -> Iris ingest (durable normalized message)
  -> Iris public SSE / retained history
  -> Rite Iris source (durable receipt/checkpoint + per-handler deliveries)
  -> generic http_post action
  -> one static user-chosen destination
```

The path is **one-way**. A Stop event means a turn ended; it does not mean the
turn succeeded. An attention event is a static notification; it never approves
a permission request, answers a question, starts or resumes an agent, or
changes a session. Replies to a delivered notification do not control Claude,
the bridge, Iris or Rite in v1.

This guide is source-only documentation from the COD-503 verification slice of
the COD-498 contract. It does not deploy anything, does not publish a release,
does not repin a consumer and does not authorize live message forwarding. The
separately explicit live recipe at the end is opt-in and remains blocked
whenever its runtime, token or network prerequisites are absent.

## Component ownership

| Responsibility | Owner | Boundary |
| --- | --- | --- |
| Local hook receipt, durable pre-ingest spool, fixed occurrence identity | `iris-claude-hooks` bridge | Receives local hooks only; never reads transcripts, tool payloads, raw working directories or credentials; exits without network I/O from the hook callback. |
| Source normalization, authenticated ingest, durable inbox history, committed-event publication | Iris | Source mapper and per-source ingest gate; generated public operations. |
| Selection, static destination policy, durable subscription receipt/checkpoint, per-handler delivery outcomes and operator recovery | Rite | Generic `http_post` action only; no agent-specific core branch or provider-named action type. |
| Destination acceptance | Destination | Rite observes only its named HTTP receiving boundary; it cannot claim a human read receipt. |

Metadata is a selector, never an authorization boundary. Source
authorization and credential policy beyond the per-source ingest gate are not
added by this guide.

## Version prerequisites

The exact revisions used by the committed COD-503 acceptance run are:

- Rite: this repository at the PR's exact head (COD-499/500/501/502 merged;
  `rite` binary built with `--locked`).
- Iris: `b6fb813cd06f269a2e8ce163902b08279612a817` (COD-497 packaging of the
  Claude Code bridge; includes COD-494/497 ingest and publication work).
- Bridge hook contract: `claude-hooks/v1`.
- Claude Code: the bridge package deliberately records the installed version as
  `unverified`. Run `iris-claude-hooks probe-version --json` and treat the
  result as diagnostics, not as proof that a particular hook payload field set
  exists.

Build the three executables from the pinned sources:

```sh
cargo build --locked -p iris-cli --bin iris
cargo build --locked -p iris-mcp
cargo build --locked -p iris-claude-hooks --bin iris-claude-hooks
```

## Hook payload support matrix

The bridge maps one hook receipt to at most one Iris message. `Message.kind`
stays `text`; the semantic kind is carried only at the literal metadata path
`metadata.event_kind` inside the normalized Iris message.

| Hook input | v1 outcome | Notes |
| --- | --- | --- |
| `Stop` with `stop_hook_active` absent/false | `turn_ended` | Body is `last_assistant_message` only when content consent is enabled; otherwise empty. |
| `Stop` with `stop_hook_active: true` | ignored | A continuing stop hook is not a new notification. |
| `Notification` with `notification_type` in `permission_prompt`, `idle_prompt`, `agent_needs_input`, `elicitation_dialog`, `elicitation_url_dialog`, `elicitation_response` | `attention_required` | Body is `message` only when content consent is enabled; otherwise empty. |
| `Notification` with any other type | ignored | No fabricated attention event. |
| `StopFailure` | unsupported | Reported locally as `stop_failure_unverified`; never turned into `execution_error`. |
| Any other event | unsupported | Reported as `unsupported_hook_event`. |
| Malformed JSON / missing required identity | rejected | Local diagnostic only; the hook still exits 0 by default. |

`Stop` is distinct from attention and from failure. Nothing in the bridge
implements permission approval, denial, session start/resume or task-success
claims.

## Source identity and credential separation

The bridge reads identity from its process environment, not from Claude Code
settings:

| Variable | Required | Meaning |
| --- | --- | --- |
| `IRIS_HOOK_SOURCE` | yes | Configured ingest source namespace (`agent_hook` in the examples). |
| `IRIS_HOOK_INSTALLATION_ID` | yes | Stable installed-bridge identity; must match an `[[ingest.scopes]]` registration on Iris. |
| `IRIS_HOOK_STATE_DIR` | no | Durable bridge state root; keep it on a service-user-owned path with restrictive permissions. |
| `IRIS_HOOK_CONTENT_OPT_IN` | no | `true` includes reply/alert text; default `false`. |
| `IRIS_HOOK_PROJECT_LABEL` | no | Explicit label; never derived from `cwd`. |
| `IRIS_HOOK_OWNER_ORIGINATED` | no | Explicit source-authoritative direction fact; default `false` (inbound). Requires `IRIS_HOOK_OWNER_ORIGINATION_EVIDENCE`. |

The sender is a supervised separate process:

| Variable | Required | Meaning |
| --- | --- | --- |
| `IRIS_INGEST_URL` | yes | Generic ingest endpoint; plain HTTP is accepted only on loopback. |
| `IRIS_INGEST_TOKEN_ENV` | no | Name of the environment variable holding the per-source ingest secret; default `IRIS_INGEST_TOKEN`. |

Credential separation is intentional:

- The bridge sends the **per-source ingest secret**. It never reads or stores
  the deployment-wide Iris API token.
- The Rite Iris reader token (`[sources.iris].api_token`) is a separate reader
  credential. When Iris sets `IRIS_API_TOKEN`, that token gates every HTTP
  route, including ingest, before the per-source gate; the separate-credential
  composition for that deployment is owned by COD-493. Do not reuse the
  bridge's ingest secret as the reader token.
- Tokens never belong in a tracked Claude Code settings file, repository,
  ticket or log. Put the sender token in a mode-0600 environment file owned by
  the service user, or inject it from the operator's secret store.

## Selection, filtering and loop prevention

Rite selects a notification only when all configured conditions match:

1. source allowlist (`metadata.message.source` = `agent_hook`, for example);
2. installation allowlist (`metadata.message.metadata.installation_id`);
3. `metadata.message.metadata.schema_version = 1`;
4. semantic event-kind allowlist (`turn_ended`, `attention_required` or
   `execution_error` as applicable);
5. direction/provenance rule (`inbound`; `owner_originated` is explicitly
   outbound and is never routed as an inbound notification);
6. `content_opt_in = true` before a text-bearing notification is selected.

The approved generic nested predicate expresses these checks directly:

```toml
match = { all_of = [
  { path_equals = { path = ["metadata", "message", "source"], value = "agent_hook" } },
  { path_equals = { path = ["metadata", "message", "metadata", "schema_version"], value = 1 } },
  { path_equals = { path = ["metadata", "message", "metadata", "installation_id"], value = "claude-code-workstation-1" } },
  { path_equals = { path = ["metadata", "message", "metadata", "event_kind"], value = "turn_ended" } },
  { path_equals = { path = ["metadata", "message", "metadata", "direction"], value = "inbound" } },
  { path_equals = { path = ["metadata", "message", "metadata", "content_opt_in"], value = true } },
] }
```

Missing or malformed provenance fails closed. Mirrored outbound events (an
occurrence Rite itself caused, or a bridge-declared owner-originated event)
never loop back into a notification action. Rite also skips any Iris delivery
whose normalized message is outbound before planning handlers.

## Destinations and JSON bodies

Destinations, target identifiers, credentials and headers are static local
configuration. They are never interpolated from a message. No message-derived
URL, header, recipient, token or command is permitted.

Use the generic `http_post` action and a structured `body_json` when the
destination expects JSON. String leaves are JSON-templated, so a reply
containing quotes, newlines, tabs and backslashes is inserted as one JSON
string value and cannot become JSON syntax:

```toml
action = { type = "http_post", url = "https://notify.example.test/inbox", headers = { "content-type" = "application/json" }, body_json = { body = "{{metadata.message.body}}", event_kind = "{{metadata.message.metadata.event_kind}}" } }
```

The older `body_template` mode remains text-only and is not a substitute for
structured JSON. The complete parse-tested example is
`tests/integration/inbox_notifications/example-config.toml`.

## Persisted state and delivery guarantees

| Label | Meaning |
| --- | --- |
| **Bridge accepted** | The bridge durably enqueued the occurrence locally. It does not mean Iris committed it or Rite saw it. |
| **Iris committed** | Iris durably committed the normalized message. |
| **Rite received** | Rite persisted the subscription identity, stable Iris message ID and opaque replay checkpoint. |
| **Handler planned** | One named handler has durable pending work; sibling handlers are independent. |
| **Destination accepted** | The named receiving boundary returned a positive acknowledgement. This is not a human read. |
| **Uncertain** | Dispatch might have crossed the destination boundary but a timeout, connection loss or crash prevents a safe conclusion. |

The bridge spool is bounded at 1 MiB per normalized event, 10,000 live entries
and 256 MiB on disk. Acknowledged entries are retained 7 days and pruned; a
retry reuses the same receipt key and exact batch bytes, so Iris replay
deduplication applies.

Rite's opt-in `[sources.iris.receipt_state]` stores a versioned 0600 receipt
file with a process lock. Its deduplication key is
`(subscription_identity, iris_message_id)`, not a cursor, timestamp or body.
`max_receipts` is both the bounded receipt count and the replay/deduplication
horizon; keep it at least 512. Configuration is pinned into the handler plan at
receipt time, so a changed handler configuration does not silently replan a
checkpointed message.

## Retention, replay expiry and reconciliation

Bridge replay is at-least-once with replay-key deduplication at Iris. The
public Iris replay cursor is incarnation-bound: after an Iris restart an old
cursor is rejected with `replay_cursor_expired` (or `invalid_replay_cursor`).
Rite persists a visible degraded state with that stable reason and then
attempts retained-history reconciliation against the fresh incarnation. A
successful reconciliation advances the checkpoint and clears the degraded
state; it is not a silent success, because the reason is logged and persisted
while it is active.

If reconciliation cannot establish coverage, Rite records the unresolved gap
and keeps already-durable work. There is no hidden future-only reset and no
claim of lossless catch-up. The operator response is explicit:

1. Stop Rite before editing durable state.
2. Preserve a copy of the receipt file and note the recorded degraded reason.
3. Choose the documented reconciliation outcome: accept retained-history
   recovery when coverage is complete, or reset the subscription by removing
   the receipt file to start a fresh baseline. Resetting loses the old
   deduplication horizon and can duplicate an uncertain send; record that risk.
4. Start Rite again and verify `/status` plus the receipt state before
   declaring recovery.

Rite exposes no generated mutating recovery operation in this slice; reset is
an operator action, not an API. Never scrape Iris private snapshots or treat
outbound history as the receipt-of-send proof.

## Failure and uncertainty semantics

Per-handler outcomes are distinct and durable:

- **Accepted** — a 2xx from the named receiving boundary.
- **Safe retry / terminal** — a provably non-dispatched connect failure is
  retried with bounded exponential backoff and becomes terminal
  `attempts_exhausted` when the configured attempt cap is reached.
- **Uncertain** — a received non-success status, a timeout after dispatch, an
  unknown transport error after dispatch, or an interrupted attempt found on
  restart. Uncertain deliveries are never automatically retried.
- **Sibling isolation** — an accepted sibling never re-runs because another
  handler failed, timed out or was interrupted.

Only an explicit operator decision may requeue uncertain work, and only with
acknowledgement of duplicate-delivery risk. Exactly-once delivery, lossless
history catch-up and human read receipts are not claimed.

## Status and diagnostics

`GET /status` (generated `get_status`, HTTP-only) reports process-local
counters plus durable delivery health: pending, attempting, retry-wait,
accepted, uncertain, terminal and pending receipts. Durable delivery records
carry only secret-free error classes and terminal reasons. Bridge
`iris-claude-hooks status --json --entries` reports counts, byte usage, state
codes, receipt-key hashes and terminal causes without payload text. Logs from
the bridge and Rite are content-free with respect to reply bodies and
credentials; the acceptance harness asserts this on the exercised path.

## Cleanup and uninstall

1. `iris-claude-hooks uninstall --settings <path> --apply` removes only
   bridge-owned hook groups; custom hooks and unrelated settings remain.
2. Stop and disable the supervised sender.
3. Optionally remove `IRIS_HOOK_STATE_DIR`; this deletes undelivered events and
   local diagnostics. Iris-side messages already committed are unaffected and
   remain readable through retained history.
4. Stop Rite; preserve or remove the receipt state as part of the
   reconciliation/reset decision above.
5. Remove the bridge environment file and revoke/rotate the per-source ingest
   secret in the server's secret store. Remove the reader token if it is no
   longer used.
6. Do not delete Iris ingest data via private snapshots. Use the generated
   reader surfaces and the deployment's documented retention policy.

## Reproducible acceptance harness

The committed harness is `tests/integration/inbox_notifications/run.sh` and
`harness.py` (stdio JSON, standard-library Python only). It starts the real
built `iris`, `iris-mcp`, `iris-claude-hooks` and `rite` processes on loopback
with per-run state and synthetic credentials. It covers:

- **A** happy path with quoted/multiline body preservation and the mock
  provider's captured send at Iris's generated send boundary;
- **B** attention-kind filtering, StopFailure non-events, and explicit
  owner-originated loop suppression;
- **C** bridge enqueue while Iris is down, restart replay producing exactly one
  Iris message, and HTTP/CLI/MCP retained reads after a second restart;
- **D** Rite restart replay from the durable receipt cursor;
- **E** Iris incarnation change, visible `replay_cursor_expired` degraded
  state, retained-history recovery, and a post-recovery live delivery;
- **F** one attention receipt with three static handlers producing accepted,
  terminal connect-failure and uncertain timeout outcomes, with no retry of
  the uncertain delivery;
- **G** a crash after one sibling was accepted, reopened as `uncertain`
  (`interrupted_before_outcome`) with no re-send of the accepted sibling;
- **H** status and log inspection for secret-free and body-free diagnostics.

Run it with the built binaries:

```sh
export TMPDIR=/opt/data/tmp
export RITE_BIN=/opt/data/tmp/cod503-rite-target/debug/rite
export IRIS_BIN=/opt/data/repos/iris/target/debug/iris
export IRIS_MCP_BIN=/opt/data/repos/iris/target/debug/iris-mcp
export HOOKS_BIN=/opt/data/repos/iris/target/debug/iris-claude-hooks
tests/integration/inbox_notifications/run.sh
```

The harness prints one JSON result with every check and phase summary and exits
non-zero on the first failure. Scratch state and logs are under `TMPDIR` and are
removed on success unless `KEEP=1` is set. It binds only `127.0.0.1` and uses
no real credential, destination or message.

The harness does not run the live recipe below. Its mock-provider capture is a
real Iris service boundary, not a fabricated report, but it is not a
production-delivery claim.

## Separately explicit opt-in live recipe

This step is intentionally not run by default and was not run by the COD-503
acceptance harness. It requires an installed Claude Code runtime, an Iris
deployment reachable from the hook host, a sender token and a real
user-chosen destination. Any missing prerequisite blocks the step; fixture
success never becomes a production-delivery claim.

1. Configure an Iris ingest source and installation scope for the bridge, with
   a per-source secret supplied by the operator's secret store. Do not reuse
   the deployment-wide API token as the bridge secret.
2. Build and install the bridge, then install only the bridge-owned hook
   groups into a throwaway user settings file:
   `iris-claude-hooks install --settings <path> --apply`.
3. Configure the sender service with `IRIS_INGEST_URL`, the token environment
   variable, the source, installation identity and `IRIS_HOOK_CONTENT_OPT_IN=true`
   for this synthetic test. Start the sender.
4. Configure one Rite handler for `turn_ended` (and optionally one for
   `attention_required`) with a static, user-chosen destination and a durable
   receipt state. Start Rite and confirm `/health` and `/status`.
5. In an isolated synthetic project, run one short Claude Code session, let it
   finish a turn, and trigger one permission prompt. Confirm exactly one
   `turn_ended` and one `attention_required` Iris message and one destination
   notification each. Do not answer, approve or resume anything through the
   notification path.
6. Record the installed Claude Code version probe, the exact source and
   installation IDs, the destination boundary and the observed message IDs.
   Report the live step as run only when all prerequisites were actually
   present.

No deployment, release, tag, consumer repin, real-message forwarding or
production configuration is authorized by completing this recipe.

## Gates

Rite's documented gates for this change:

```sh
cargo build --locked --all-targets
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo fmt --all -- --check
cargo run --locked -p rite-codegen -- check
creed diff
git diff --check
```

The harness itself is deterministic but requires the external pinned Iris
binaries; it is an acceptance harness, not a Cargo unit test. The example
configuration is additionally parsed by
`crates/rite-server/tests/inbox_notification_example_config.rs` with the
production loader and validator.
