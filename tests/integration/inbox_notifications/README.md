# Inbox-notification cross-service acceptance harness

This directory contains the COD-503 deterministic acceptance harness for the
one-way agent-message notification path. The full contract and operator guide
is [`docs/guides/inbox-notifications.md`](../../../docs/guides/inbox-notifications.md).

The harness starts the real built services on loopback:

- `iris-claude-hooks` — the Claude Code hook bridge;
- `iris` — the Iris HTTP server;
- `iris-mcp` — the Iris stdio MCP surface;
- `rite` — the Rite server.

It drives synthetic Claude Code hook payloads through the bridge spool, the
real Iris ingest/publication boundary, Rite's real SSE subscription and durable
receipt state, and either Iris's generated send operation backed by the mock
provider capture or a local receiving server. No report is substituted for a
service boundary.

## Prerequisites

Build the binaries from the pinned revisions:

```sh
# Rite (this repository)
cargo build --locked -p rite-cli --bin rite

# Iris at b6fb813cd06f269a2e8ce163902b08279612a817
cargo build --locked -p iris-cli --bin iris
cargo build --locked -p iris-mcp
cargo build --locked -p iris-claude-hooks --bin iris-claude-hooks
```

Python 3 (standard library only) is required to run the harness. The harness
uses no network access beyond loopback and no real credentials.

## Run

```sh
export TMPDIR=/opt/data/tmp
export RITE_BIN=/path/to/repo/target/debug/rite
export IRIS_BIN=/path/to/iris/target/debug/iris
export IRIS_MCP_BIN=/path/to/iris/target/debug/iris-mcp
export HOOKS_BIN=/path/to/iris/target/debug/iris-claude-hooks
tests/integration/inbox_notifications/run.sh
```

`run.sh` defaults `TMPDIR` to `/opt/data/tmp` on the hosted runner when the
variable is unset and that directory exists; otherwise pass an explicit
`TMPDIR`. The harness creates one scratch directory per run, keeps it on
failure, and deletes it on success unless `KEEP=1` is set.

## Phases

| Phase | Evidence |
| --- | --- |
| A | Stop hook -> bridge -> Iris -> Rite -> Iris generated send with mock-provider capture; quoted, multiline, tab, backslash and Unicode body is byte-equal at the destination. |
| B | Attention does not match a turn-ended handler; `StopFailure` is not persisted; an explicitly owner-originated event is stored as outbound and never loops. |
| C | Bridge enqueues while Iris is down, restarts and replays exactly one Iris message; HTTP, CLI and MCP retained reads return the same stable IDs and event kind after a second restart. |
| D | A message published while Rite is down is delivered once from the durable receipt cursor after restart. |
| E | An Iris restart invalidates the persisted cursor; Rite logs and persists `replay_cursor_expired`, recovers from retained history, and delivers one new live message. |
| F | One attention receipt with three static handlers produces accepted, terminal (`connect_failed`, `attempts_exhausted`) and uncertain (`timeout_after_dispatch`) outcomes; the uncertain delivery is not retried. |
| G | Rite is killed after one sibling was accepted and another request reached its receiver; restart records `interrupted_before_outcome` and never re-sends the accepted sibling. |
| H | Rite status and bridge status plus all service logs contain no synthetic secret and no message body. |

The harness prints one JSON object with 100+ named checks and phase summaries.
Exit code 0 means every check passed.

## Files

- `harness.py` — the orchestrator.
- `run.sh` — hosted-friendly wrapper.
- `fixtures/` — canonical synthetic hook payloads used by the harness
  (`stop-quoted.json`, `notification-attention.json`, `stop-failure.json`,
  `owner-originated.json`).
- `example-config.toml` — documented Rite configuration, parsed by
  `crates/rite-server/tests/inbox_notification_example_config.rs` with the
  production loader and validator.

## Limitations

- The Claude Code live recipe is documentation only. It needs an installed
  `claude` runtime, a reachable Iris deployment and a real user-chosen
  destination; missing infrastructure blocks it and must never be reported as
  run.
- The pinned Iris revision has an `iris-mcp` stdio binary; the harness uses it
  directly. MCP over HTTP is served by `iris serve` but is not exercised here.
- The mock provider capture is a real Iris send boundary; it is not a
  production-delivery claim and does not prove human read behavior.
- The harness is not part of `cargo test --all-targets` because it requires
  externally built Iris binaries. The example configuration parse gate is part
  of the normal Rite test suite.
