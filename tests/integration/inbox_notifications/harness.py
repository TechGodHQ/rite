#!/usr/bin/env python3
"""Deterministic cross-service acceptance harness for COD-503.

This harness drives the real built binaries of the Claude Code hook bridge
(`iris-claude-hooks`), Iris (`iris`, `iris-mcp`) and Rite (`rite`) over
loopback only. It does not mock a report in place of a service boundary: the
bridge writes its durable spool, Iris commits and publishes the message, Rite
consumes the public SSE stream and dispatches through its configured generic
HTTP action, and the destination is either Iris's generated send operation
(backed by its mock provider) or a local receiving server.

Phases
------
A. Happy path: Stop hook -> bridge -> Iris -> Rite -> Iris generated send
   (mock provider capture), with quoted/multiline body preservation.
B. Selection and loop suppression: attention does not match a turn-ended
   handler, StopFailure is unsupported by the bridge, and an explicitly
   owner-originated occurrence is not re-delivered.
C. Bridge offline replay: enqueue while Iris is down, restart Iris, replay one
   occurrence exactly once; then verify the retained records after a second
   restart through HTTP, CLI and MCP.
D. Rite restart: a message published while Rite is down is delivered once from
   the durable receipt cursor after restart.
E. Expired cursor: restarting Iris invalidates the persisted incarnation; Rite
   records a visible degraded state and recovers through retained-history
   reconciliation, then delivers a new live message.
F. Failure matrix: one receipt with three handlers produces accepted, terminal
   (connect failure, bounded retries exhausted) and uncertain (timeout after
   dispatch) outcomes without retrying the uncertain delivery.
G. Crash after send: Rite is killed after the receiver accepted one sibling;
   restart converts the interrupted attempt to uncertain and never re-sends
   the accepted sibling.

The harness is stdlib-only and prints one JSON result object to stdout. It
exits non-zero on the first failed assertion. All services bind 127.0.0.1 on
ephemeral ports; all state, logs and fixtures are per-run scratch.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parents[2]
FIXTURES = ROOT / "fixtures"

SOURCE = "agent_hook"
INSTALLATION = "synthetic-installation"
SESSION = "synthetic-session-1"
NOTIFICATION_THREAD = "synthetic-notifications"
QUOTED_BODY = 'Synthetic reply with "quotes"\nand\ttabs \\ backslashes — π'
ATTENTION_BODY = "Synthetic attention text"

# Generated per run; never a committed credential.
SECRET = "cod503-agent-hook-" + os.urandom(16).hex()
GITHUB_SECRET = "cod503-github-webhook-" + os.urandom(16).hex()


class HarnessError(RuntimeError):
    """A failed acceptance assertion."""


class Checker:
    def __init__(self) -> None:
        self.checks: list[dict[str, object]] = []

    def check(self, name: str, condition: bool, detail: object = None) -> None:
        if not condition:
            raise HarnessError(f"{name}: {detail!r}")
        self.checks.append({"name": name, "detail": detail})

    def equal(self, name: str, actual: object, expected: object) -> None:
        self.check(name, actual == expected, {"actual": actual, "expected": expected})


def free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def http_request(
    url: str,
    method: str = "GET",
    body: object | None = None,
    timeout: float = 5.0,
) -> tuple[int, bytes]:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        request.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def http_json(url: str, timeout: float = 5.0) -> dict:
    status, payload = http_request(url, timeout=timeout)
    if status != 200:
        raise HarnessError(f"GET {url} returned {status}: {payload[:400]!r}")
    return json.loads(payload)


def fixture_hook(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


def wait_until(
    predicate,
    description: str,
    timeout: float = 30.0,
    interval: float = 0.1,
):
    deadline = time.time() + timeout
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as error:  # noqa: BLE001 - pollers keep the last failure
            last_error = error
        time.sleep(interval)
    raise HarnessError(f"timed out waiting for {description}: {last_error}")


def read_json(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def read_text_from(path: Path, offset: int) -> str:
    try:
        with path.open("rb") as handle:
            handle.seek(offset)
            return handle.read().decode(errors="replace")
    except FileNotFoundError:
        return ""


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def toml_quote(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def run(
    argv: list[str],
    env: dict[str, str] | None = None,
    stdin: bytes | None = None,
    timeout: float = 120.0,
) -> subprocess.CompletedProcess:
    return subprocess.run(
        argv,
        input=stdin,
        capture_output=True,
        env=env,
        timeout=timeout,
        check=False,
    )


class Process:
    def __init__(self, name: str, argv: list[str], env: dict[str, str], log: Path):
        self.name = name
        self.argv = argv
        self.env = env
        self.log = log
        self._handle = None

    def start(self) -> None:
        self.log.parent.mkdir(parents=True, exist_ok=True)
        stream = self.log.open("ab")
        self._handle = subprocess.Popen(
            self.argv,
            env=self.env,
            stdout=stream,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    @property
    def pid(self) -> int:
        if self._handle is None:
            raise HarnessError(f"{self.name} was not started")
        return self._handle.pid

    def alive(self) -> bool:
        return self._handle is not None and self._handle.poll() is None

    def stop(self, timeout: float = 15.0) -> None:
        if self._handle is None or self._handle.poll() is not None:
            return
        try:
            os.killpg(self._handle.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            self._handle.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(self._handle.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self._handle.wait()

    def kill(self) -> None:
        if self._handle is None or self._handle.poll() is not None:
            return
        try:
            os.killpg(self._handle.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self._handle.wait()

    def wait_http(self, url: str, timeout: float = 30.0) -> None:
        wait_until(
            lambda: http_request(url, timeout=2.0)[0] == 200,
            f"{self.name} health at {url}",
            timeout=timeout,
        )


def iris_config_text(secret_env: str = "IRIS_INGEST_AGENT_HOOK_SECRET") -> str:
    return f"""# Synthetic COD-503 harness configuration. No real credentials or endpoints.
[ingest]
sources = ["{SOURCE}"]

[ingest.secrets]
{SOURCE} = {{ env = "{secret_env}" }}

[[ingest.scopes]]
source = "{SOURCE}"
installation_id = "{INSTALLATION}"
registration_id = "reg-{INSTALLATION}"

# The mock provider's capture scope makes its accepted sends visible through
# Iris's retained-history reader instead of a fabricated report.
[[ingest.scopes]]
source = "mock"
installation_id = "mock"
registration_id = "reg-mock-outbound"

[providers.mock]
enabled = true
"""


def predicates(event_kind: str, installation: str = INSTALLATION) -> str:
    parts = [
        '{ path_equals = { path = ["metadata", "message", "source"], value = "%s" } }' % SOURCE,
        '{ path_equals = { path = ["metadata", "message", "metadata", "schema_version"], value = 1 } }',
        '{ path_equals = { path = ["metadata", "message", "metadata", "installation_id"], value = "%s" } }' % installation,
        '{ path_equals = { path = ["metadata", "message", "metadata", "event_kind"], value = "%s" } }' % event_kind,
        '{ path_equals = { path = ["metadata", "message", "metadata", "direction"], value = "inbound" } }',
        '{ path_equals = { path = ["metadata", "message", "metadata", "content_opt_in"], value = true } }',
    ]
    return "all_of = [" + ", ".join(parts) + "]"


def handler_block(
    name: str,
    match: str,
    url: str,
    *,
    body_json: str | None = None,
    body_template: str | None = None,
    headers: dict[str, str] | None = None,
) -> str:
    action_parts = ['type = "http_post"', f"url = {toml_quote(url)}"]
    if headers:
        rendered = ", ".join(f"{toml_quote(k)} = {toml_quote(v)}" for k, v in headers.items())
        action_parts.append(f"headers = {{ {rendered} }}")
    if body_json is not None:
        action_parts.append(f"body_json = {body_json}")
    elif body_template is not None:
        action_parts.append(f"body_template = {toml_quote(body_template)}")
    return (
        "[[rites]]\n"
        f"name = {toml_quote(name)}\n"
        'source = "iris"\n'
        f"match = {{ {match} }}\n"
        f"action = {{ {', '.join(action_parts)} }}\n"
    )


def rite_config_text(
    *,
    iris_base_url: str,
    state_path: Path,
    handlers: list[str],
    delivery_timeout_ms: int = 1500,
    delivery_max_attempts: int = 2,
    delivery_base_backoff_ms: int = 100,
    delivery_max_backoff_ms: int = 400,
) -> str:
    return f"""# Synthetic COD-503 harness configuration. No real credentials or endpoints.
[sources.iris]
enabled = true
base_url = {toml_quote(iris_base_url)}

[sources.iris.receipt_state]
path = {toml_quote(str(state_path))}
max_receipts = 512
delivery_timeout_ms = {delivery_timeout_ms}
delivery_max_attempts = {delivery_max_attempts}
delivery_base_backoff_ms = {delivery_base_backoff_ms}
delivery_max_backoff_ms = {delivery_max_backoff_ms}

{''.join(handlers)}"""


class Bridge:
    def __init__(self, binary: Path, work: Path, log: Path):
        self.binary = binary
        self.state = work / "bridge-state"
        self.log = log
        self.base_env = dict(os.environ)
        self.base_env.update(
            {
                "IRIS_HOOK_STATE_DIR": str(self.state),
                "IRIS_HOOK_SOURCE": SOURCE,
                "IRIS_HOOK_INSTALLATION_ID": INSTALLATION,
                "IRIS_HOOK_CONTENT_OPT_IN": "true",
                "IRIS_HOOK_PROJECT_LABEL": "synthetic-project",
            }
        )

    def enqueue(self, hook: dict, *, owner_originated: bool = False) -> subprocess.CompletedProcess:
        env = dict(self.base_env)
        if owner_originated:
            env["IRIS_HOOK_OWNER_ORIGINATED"] = "true"
            env["IRIS_HOOK_OWNER_ORIGINATION_EVIDENCE"] = "synthetic-source-authoritative-fact"
        return run(
            [str(self.binary), "enqueue", "--strict"],
            env=env,
            stdin=json.dumps(hook).encode(),
        )

    def send(self, ingest_url: str) -> dict:
        env = dict(self.base_env)
        env.update({"IRIS_INGEST_URL": ingest_url, "IRIS_INGEST_TOKEN": SECRET})
        result = run([str(self.binary), "send", "--once"], env=env)
        if result.returncode != 0:
            raise HarnessError(
                f"bridge send failed rc={result.returncode}: {result.stderr.decode(errors='replace')[:400]}"
            )
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise HarnessError(f"bridge send output is not JSON: {result.stdout!r}") from error

    def status(self) -> dict:
        result = run([str(self.binary), "status", "--json", "--entries"], env=self.base_env)
        if result.returncode != 0:
            raise HarnessError(f"bridge status failed: {result.stderr.decode(errors='replace')[:400]}")
        return json.loads(result.stdout)


def stop_hook(body: str, session: str = SESSION, event: str = "Stop") -> dict:
    payload = {
        "session_id": session,
        "prompt_id": "synthetic-prompt-1",
        "transcript_path": "/synthetic/transcripts/a.jsonl",
        "cwd": "/synthetic/projects/a",
        "permission_mode": "default",
        "hook_event_name": event,
        "stop_hook_active": False,
        "last_assistant_message": body,
    }
    return payload


def attention_hook(body: str, session: str = SESSION) -> dict:
    return {
        "session_id": session,
        "hook_event_name": "Notification",
        "notification_type": "permission_prompt",
        "message": body,
    }


class Receiver:
    """Threaded local HTTP destination with deterministic per-path behavior."""

    def __init__(self) -> None:
        self.counts: dict[str, int] = {}
        self.bodies: dict[str, list[object]] = {}
        self.crash_seen = threading.Event()
        self._lock = threading.Lock()
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args) -> None:  # noqa: A002 - stdlib signature
                return

            def do_POST(self) -> None:  # noqa: N802 - stdlib handler name
                length = int(self.headers.get("content-length", "0"))
                raw = self.rfile.read(length)
                try:
                    body = json.loads(raw)
                except json.JSONDecodeError:
                    body = raw.decode(errors="replace")
                with receiver._lock:
                    receiver.counts[self.path] = receiver.counts.get(self.path, 0) + 1
                    receiver.bodies.setdefault(self.path, []).append(body)
                if self.path == "/slow":
                    time.sleep(3.0)
                    self._respond(200, {"accepted": True, "path": self.path})
                elif self.path == "/crash":
                    receiver.crash_seen.set()
                    time.sleep(60.0)
                    self._respond(200, {"accepted": True, "path": self.path})
                else:
                    self._respond(200, {"accepted": True, "path": self.path})

            def _respond(self, status: int, payload: object) -> None:
                body = json.dumps(payload).encode()
                try:
                    self.send_response(status)
                    self.send_header("content-type", "application/json")
                    self.send_header("content-length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.port}{path}"


class Iris:
    def __init__(self, binary: Path, mcp_binary: Path, work: Path, port: int, log: Path):
        self.binary = binary
        self.mcp_binary = mcp_binary
        self.work = work
        self.port = port
        self.log = log
        self.config = work / "iris.toml"
        self.env = dict(os.environ)
        self.env.update(
            {
                "IRIS_CONFIG": str(self.config),
                "IRIS_INGEST_DIR": str(work / "ingest"),
                "IRIS_ATTACHMENT_DIR": str(work / "attachments"),
                "IRIS_AUDIT_DIR": str(work / "audit"),
                "IRIS_INGEST_AGENT_HOOK_SECRET": SECRET,
            }
        )
        for name in ("ingest", "attachments", "audit"):
            (work / name).mkdir(parents=True, exist_ok=True)
        write_text(self.config, iris_config_text())
        self.process = Process(
            "iris",
            [str(binary), "serve", "--config", str(self.config), "--addr", f"127.0.0.1:{port}"],
            self.env,
            log,
        )

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        self.process.start()
        self.process.wait_http(f"{self.base_url}/health")

    def stop(self) -> None:
        self.process.stop()

    def threads(self) -> list[dict]:
        return http_json(f"{self.base_url}/v2/threads?limit=200")["items"]

    def messages(self, thread_id: str) -> list[dict]:
        return http_json(f"{self.base_url}/v2/messages/{thread_id}?limit=200")["items"]

    def all_messages(self) -> list[dict]:
        found = []
        for thread in self.threads():
            found.extend(self.messages(thread["id"]))
        return found

    def inbound_messages(self) -> list[dict]:
        return [m for m in self.all_messages() if m.get("source") == SOURCE]

    def destination_messages(self) -> list[dict]:
        """Messages accepted through Iris's generated send boundary.

        The mock provider capture uses source ``mock``; the explicit
        owner-originated bridge case is also ``is_outbound`` but carries the
        configured agent source and must never count as a destination send.
        """
        return [
            m
            for m in self.all_messages()
            if m.get("is_outbound") and m.get("source") == "mock"
        ]

    def find_inbound(self, body: str) -> list[dict]:
        return [m for m in self.inbound_messages() if m.get("body") == body]

    def cli_json(self, args: list[str]) -> object:
        result = run([str(self.binary), *args], env=self.env)
        if result.returncode != 0:
            raise HarnessError(
                f"iris CLI {args} failed rc={result.returncode}: {result.stderr.decode(errors='replace')[:400]}"
            )
        return json.loads(result.stdout)

    def mcp_calls(self, calls: list[dict]) -> dict[int, dict]:
        lines = [json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize"})]
        for index, call in enumerate(calls, start=2):
            lines.append(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": index,
                        "method": "tools/call",
                        "params": {"name": call["name"], "arguments": call["arguments"]},
                    }
                )
            )
        result = run(
            [str(self.mcp_binary)],
            env=self.env,
            stdin=("\n".join(lines) + "\n").encode(),
        )
        if result.returncode != 0:
            raise HarnessError(
                f"iris-mcp failed rc={result.returncode}: {result.stderr.decode(errors='replace')[:400]}"
            )
        responses = {}
        for line in result.stdout.decode().splitlines():
            if not line.strip():
                continue
            response = json.loads(line)
            responses[response.get("id")] = response
        return responses


def mcp_tool_json(response: dict) -> dict:
    result = response.get("result") or {}
    content = result.get("content") or []
    if not content:
        raise HarnessError(f"MCP response has no content: {response}")
    text = content[0].get("text", "")
    return json.loads(text)


def write_rite(
    path: Path,
    *,
    iris_base_url: str,
    state_path: Path,
    handlers: list[str],
    delivery_timeout_ms: int = 1500,
    delivery_max_attempts: int = 2,
    delivery_base_backoff_ms: int = 100,
    delivery_max_backoff_ms: int = 400,
) -> None:
    write_text(
        path,
        rite_config_text(
            iris_base_url=iris_base_url,
            state_path=state_path,
            handlers=handlers,
            delivery_timeout_ms=delivery_timeout_ms,
            delivery_max_attempts=delivery_max_attempts,
            delivery_base_backoff_ms=delivery_base_backoff_ms,
            delivery_max_backoff_ms=delivery_max_backoff_ms,
        ),
    )


def start_rite(binary: Path, config: Path, port: int, log: Path) -> Process:
    env = dict(os.environ)
    env["RUST_LOG"] = "info"
    process = Process(
        "rite",
        [
            str(binary),
            "--config",
            str(config),
            "--listen",
            f"127.0.0.1:{port}",
            "--github-webhook-secret",
            GITHUB_SECRET,
            "serve",
        ],
        env,
        log,
    )
    process.start()
    process.wait_http(f"http://127.0.0.1:{port}/health")
    return process


def rite_status(port: int) -> dict:
    return http_json(f"http://127.0.0.1:{port}/status")


def wait_rite_status(port: int, predicate, description: str, timeout: float = 30.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = rite_status(port)
            if predicate(last):
                return last
        except Exception:  # noqa: BLE001 - the next poll retries the read
            pass
        time.sleep(0.1)
    raise HarnessError(f"timed out waiting for {description}: {last}")


def wait_baseline(state_path: Path, timeout: float = 30.0) -> dict:
    return wait_until(
        lambda: (read_json(state_path) or {}).get("baseline_generation") is not None
        and read_json(state_path),
        f"Rite baseline at {state_path}",
        timeout=timeout,
    )


def delivery_ledger(state_path: Path) -> dict[str, dict]:
    state = read_json(state_path) or {}
    ledger = {}
    for receipt in state.get("receipts", {}).values():
        for delivery in receipt.get("deliveries", {}).values():
            ledger[delivery["handler_name"]] = delivery
    return ledger


def collect_logs(*paths: Path) -> str:
    chunks = []
    for path in paths:
        try:
            chunks.append(path.read_text(errors="replace"))
        except FileNotFoundError:
            continue
    return "\n".join(chunks)


class Harness:
    def __init__(self, args):
        self.args = args
        self.checker = Checker()
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        base = Path(args.workdir) if args.workdir else Path(os.environ.get("TMPDIR", "/opt/data/tmp"))
        self.work = base / f"cod503-inbox-notifications-{stamp}-{os.getpid()}"
        self.work.mkdir(parents=True, exist_ok=False)
        self.logs = self.work / "logs"
        self.logs.mkdir()
        self.processes: list[Process] = []
        self.receiver: Receiver | None = None
        self.bridge_a: Bridge | None = None
        self.status_payloads: list[str] = []
        self.result = {
            "issue": "COD-503",
            "started_at": stamp,
            "scratch": str(self.work),
            "phases": {},
            "checks": self.checker.checks,
        }

    # -- phase A ---------------------------------------------------------
    def phase_happy_path(self) -> tuple[Iris, dict]:
        checker = self.checker
        iris = Iris(
            self.args.iris_bin,
            self.args.iris_mcp_bin,
            self.work / "iris-a",
            free_port(),
            self.logs / "iris-a.log",
        )
        iris.start()
        self.processes.append(iris.process)

        bridge = Bridge(self.args.hooks_bin, self.work / "bridge-a", self.logs / "bridge-a.log")
        self.bridge_a = bridge
        warmup = bridge.enqueue(stop_hook("warmup history", session="warmup-session"))
        checker.equal("A.warmup enqueue", warmup.returncode, 0)
        checker.equal("A.warmup send", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 1, "attempted": 1, "retried": 0, "terminal": 0
        })
        wait_until(lambda: iris.threads(), "warmup message in Iris")

        rite_port = free_port()
        state = self.work / "rite-a" / "receipts.json"
        state.parent.mkdir(parents=True)
        config = self.work / "rite-a" / "rite.toml"
        handlers = [
            handler_block(
                "agent-turn-ended",
                predicates("turn_ended"),
                f"{iris.base_url}/messages/{NOTIFICATION_THREAD}",
                body_json='{ body = "{{metadata.message.body}}", provider = "mock" }',
                headers={"content-type": "application/json"},
            )
        ]
        write_rite(
            config,
            iris_base_url=iris.base_url,
            state_path=state,
            handlers=handlers,
        )
        rite = start_rite(self.args.rite_bin, config, rite_port, self.logs / "rite-a.log")
        self.processes.append(rite)
        baseline = wait_baseline(state)
        checker.check("A.baseline", baseline.get("baseline_generation") is not None, baseline)

        quoted_fixture = fixture_hook("stop-quoted.json")
        checker.equal("A.fixture body", quoted_fixture.get("last_assistant_message"), QUOTED_BODY)
        checker.equal("A.stop enqueue", bridge.enqueue(quoted_fixture).returncode, 0)
        checker.equal("A.stop send", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 1, "attempted": 1, "retried": 0, "terminal": 0
        })
        status = wait_rite_status(
            rite_port,
            lambda s: s["deliveries"]["accepted"] >= 1,
            "first accepted destination delivery",
        )
        checker.equal("A.status accepted", status["deliveries"]["accepted"], 1)
        checker.equal("A.status uncertain", status["deliveries"]["uncertain"], 0)
        checker.equal("A.status terminal", status["deliveries"]["terminal"], 0)

        inbound = wait_until(
            lambda: iris.find_inbound(QUOTED_BODY),
            "quoted/multiline inbound message",
        )
        checker.equal("A.inbound count", len(inbound), 1)
        message = inbound[0]
        metadata = message.get("metadata") or {}
        checker.equal("A.inbound event_kind", metadata.get("event_kind"), "turn_ended")
        checker.equal("A.inbound hook_kind", metadata.get("hook_kind"), "turn_ended")
        checker.equal("A.inbound direction", metadata.get("direction"), "inbound")
        checker.equal("A.inbound content_opt_in", metadata.get("content_opt_in"), True)
        checker.equal("A.inbound schema_version", metadata.get("schema_version"), 1)
        checker.equal("A.inbound installation_id", metadata.get("installation_id"), INSTALLATION)
        checker.equal("A.inbound session_id", metadata.get("session_id"), SESSION)
        checker.check("A.inbound occurrence_id", bool(metadata.get("occurrence_id")), metadata)
        checker.check("A.inbound stable message id", bool(message.get("id")), message)
        checker.check("A.inbound stable thread id", bool(message.get("thread_id")), message)

        outbound = wait_until(
            lambda: [m for m in iris.destination_messages() if m.get("body") == QUOTED_BODY],
            "captured outbound message at Iris send boundary",
        )
        checker.equal("A.outbound count", len(outbound), 1)
        checker.equal("A.outbound body byte equality", outbound[0].get("body"), QUOTED_BODY)
        checker.equal("A.outbound direction", (outbound[0].get("metadata") or {}).get("direction"), "outbound")
        checker.equal("A.outbound source", outbound[0].get("source"), "mock")
        checker.equal("A.outbound total messages", len(iris.destination_messages()), 1)

        self.result["phases"]["A_happy_path"] = {
            "inbound_message_id": message["id"],
            "inbound_thread_id": message["thread_id"],
            "outbound_message_id": outbound[0]["id"],
            "outbound_thread_id": outbound[0]["thread_id"],
            "body_bytes": len(QUOTED_BODY.encode()),
            "body_sha256": hashlib.sha256(QUOTED_BODY.encode()).hexdigest(),
        }
        return iris, {"bridge": bridge, "rite": rite, "port": rite_port, "state": state}

    # -- phase B ---------------------------------------------------------
    def phase_filtering(self, iris: Iris, ctx: dict) -> None:
        checker = self.checker
        bridge: Bridge = ctx["bridge"]
        rite_port = ctx["port"]

        before = len(iris.inbound_messages())
        attention_fixture = fixture_hook("notification-attention.json")
        checker.equal("B.attention fixture", attention_fixture.get("message"), ATTENTION_BODY)
        checker.equal("B.attention enqueue", bridge.enqueue(attention_fixture).returncode, 0)
        bridge.send(f"{iris.base_url}/ingest")
        wait_until(lambda: len(iris.inbound_messages()) == before + 1, "attention message in Iris")
        time.sleep(1.0)
        status = rite_status(rite_port)
        checker.equal("B.attention no destination send", len(iris.destination_messages()), 1)
        checker.equal("B.attention events_matched", status["events_matched"], 1)
        checker.equal("B.attention accepted", status["deliveries"]["accepted"], 1)

        before = len(iris.inbound_messages())
        queued = bridge.status()["queue"]["entries"]
        stop_failure = bridge.enqueue(fixture_hook("stop-failure.json"))
        checker.equal("B.stop_failure enqueue rc", stop_failure.returncode, 0)
        checker.equal("B.stop_failure not persisted", bridge.status()["queue"]["entries"], queued)
        checker.equal("B.stop_failure send", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 0, "attempted": 0, "retried": 0, "terminal": 0
        })
        checker.equal("B.stop_failure no Iris message", len(iris.inbound_messages()), before)

        before = len(iris.inbound_messages())
        owner_fixture = fixture_hook("owner-originated.json")
        checker.equal("B.owner fixture", owner_fixture.get("last_assistant_message"), "owner-originated mirrored event")
        owner = bridge.enqueue(owner_fixture, owner_originated=True)
        checker.equal("B.owner_originated enqueue", owner.returncode, 0)
        bridge.send(f"{iris.base_url}/ingest")
        owner_messages = wait_until(
            lambda: [
                m
                for m in iris.inbound_messages()
                if m.get("body") == "owner-originated mirrored event"
            ],
            "owner-originated message in Iris",
        )
        checker.equal("B.owner_originated stored", len(owner_messages), 1)
        checker.equal("B.owner_originated is_outbound", owner_messages[0].get("is_outbound"), True)
        checker.equal(
            "B.owner_originated direction",
            (owner_messages[0].get("metadata") or {}).get("direction"),
            "owner_originated",
        )
        time.sleep(1.0)
        checker.equal("B.owner_originated no loop", len(iris.destination_messages()), 1)
        status = rite_status(rite_port)
        checker.equal("B.owner_originated accepted unchanged", status["deliveries"]["accepted"], 1)

        self.result["phases"]["B_filtering"] = {
            "attention_stored": True,
            "stop_failure_ignored": True,
            "owner_originated_is_outbound": True,
            "destination_sends": len(iris.destination_messages()),
        }

    # -- phase C ---------------------------------------------------------
    def phase_bridge_replay(self) -> None:
        checker = self.checker
        iris = Iris(
            self.args.iris_bin,
            self.args.iris_mcp_bin,
            self.work / "iris-b",
            free_port(),
            self.logs / "iris-b.log",
        )
        iris.start()
        bridge = Bridge(self.args.hooks_bin, self.work / "bridge-b", self.logs / "bridge-b.log")
        body = "bridge offline replay body"
        iris.stop()
        checker.equal("C.offline enqueue", bridge.enqueue(stop_hook(body)).returncode, 0)
        failed = bridge.send(f"{iris.base_url}/ingest")
        checker.equal("C.offline send retried", failed, {
            "acknowledged": 0, "attempted": 1, "retried": 1, "terminal": 0
        })
        iris.start()
        self.processes.append(iris.process)
        # The offline pass recorded a bounded retry delay; let it become due.
        time.sleep(3.0)
        delivered = bridge.send(f"{iris.base_url}/ingest")
        checker.equal("C.replay acknowledged", delivered, {
            "acknowledged": 1, "attempted": 1, "retried": 0, "terminal": 0
        })
        checker.equal("C.idle pass", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 0, "attempted": 0, "retried": 0, "terminal": 0
        })
        messages = wait_until(lambda: iris.find_inbound(body), "replayed message")
        checker.equal("C.one Iris message", len(messages), 1)
        message = messages[0]
        thread_id = message["thread_id"]
        message_id = message["id"]
        occurrence = (message.get("metadata") or {}).get("occurrence_id")
        checker.equal("C.event_kind", (message.get("metadata") or {}).get("event_kind"), "turn_ended")

        iris.stop()
        iris.start()
        self.processes.append(iris.process)
        http_message = wait_until(
            lambda: [m for m in iris.messages(thread_id) if m.get("id") == message_id],
            "HTTP retained message after restart",
        )
        checker.equal("C.http message id", http_message[0]["id"], message_id)
        checker.equal("C.http occurrence_id", (http_message[0].get("metadata") or {}).get("occurrence_id"), occurrence)
        checker.equal("C.http event_kind", (http_message[0].get("metadata") or {}).get("event_kind"), "turn_ended")

        cli_threads = iris.cli_json(["list-threads-v2", "--limit", "200"])
        cli_matches = [
            thread for thread in cli_threads["items"] if thread["id"] == thread_id
        ]
        checker.equal("C.cli thread count", len(cli_matches), 1)
        cli_messages = iris.cli_json(["list-messages-v2", thread_id, "--limit", "200"])
        cli_matches = [m for m in cli_messages["items"] if m["id"] == message_id]
        checker.equal("C.cli message count", len(cli_matches), 1)
        checker.equal("C.cli event_kind", (cli_matches[0].get("metadata") or {}).get("event_kind"), "turn_ended")

        responses = iris.mcp_calls(
            [
                {"name": "list_threads_v2", "arguments": {"limit": 200}},
                {"name": "list_messages_v2", "arguments": {"thread_id": thread_id, "limit": 200}},
            ]
        )
        mcp_threads = mcp_tool_json(responses[2])
        checker.equal(
            "C.mcp thread count",
            len([t for t in mcp_threads["items"] if t["id"] == thread_id]),
            1,
        )
        mcp_messages = mcp_tool_json(responses[3])
        mcp_matches = [m for m in mcp_messages["items"] if m["id"] == message_id]
        checker.equal("C.mcp message count", len(mcp_matches), 1)
        checker.equal("C.mcp event_kind", (mcp_matches[0].get("metadata") or {}).get("event_kind"), "turn_ended")

        self.result["phases"]["C_bridge_replay"] = {
            "thread_id": thread_id,
            "message_id": message_id,
            "occurrence_id": occurrence,
            "surfaces": ["http", "cli", "mcp"],
        }
        iris.stop()

    # -- phase D ---------------------------------------------------------
    def phase_rite_replay(self, iris: Iris, ctx: dict) -> None:
        checker = self.checker
        bridge: Bridge = ctx["bridge"]
        rite: Process = ctx["rite"]
        rite_port = ctx["port"]
        body = "replay after rite restart"
        rite.stop()
        checker.equal("D.enqueue while rite down", bridge.enqueue(stop_hook(body)).returncode, 0)
        checker.equal("D.send while rite down", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 1, "attempted": 1, "retried": 0, "terminal": 0
        })
        rite = start_rite(self.args.rite_bin, self.work / "rite-a" / "rite.toml", rite_port, self.logs / "rite-a.log")
        self.processes.append(rite)
        ctx["rite"] = rite
        status = wait_rite_status(
            rite_port,
            lambda s: s["deliveries"]["accepted"] >= 2,
            "retained replay after Rite restart",
        )
        checker.equal("D.accepted after replay", status["deliveries"]["accepted"], 2)
        delivered = wait_until(
            lambda: [m for m in iris.destination_messages() if m.get("body") == body],
            "replayed destination delivery",
        )
        checker.equal("D.destination count", len(delivered), 1)
        checker.equal("D.total destination sends", len(iris.destination_messages()), 2)
        self.result["phases"]["D_rite_restart"] = {
            "accepted": status["deliveries"]["accepted"],
            "destination_sends": len(iris.destination_messages()),
        }

    # -- phase E ---------------------------------------------------------
    def phase_expired_cursor(self, iris: Iris, ctx: dict) -> None:
        checker = self.checker
        bridge: Bridge = ctx["bridge"]
        rite_port = ctx["port"]
        state: Path = ctx["state"]
        rite_log = self.logs / "rite-a.log"

        # The mock provider's occurrence sequence starts at one for each Iris
        # process, so a fresh incarnation must send to a fresh static thread;
        # reusing the old thread would be an outbound replay conflict at the
        # destination, not a notification-path success. The destination is
        # still static configuration (never message-derived).
        ctx["rite"].stop()
        write_rite(
            self.work / "rite-a" / "rite.toml",
            iris_base_url=iris.base_url,
            state_path=state,
            handlers=[
                handler_block(
                    "agent-turn-ended",
                    predicates("turn_ended"),
                    f"{iris.base_url}/messages/{NOTIFICATION_THREAD}-2",
                    body_json='{ body = "{{metadata.message.body}}", provider = "mock" }',
                    headers={"content-type": "application/json"},
                )
            ],
        )
        ctx["rite"] = start_rite(
            self.args.rite_bin,
            self.work / "rite-a" / "rite.toml",
            rite_port,
            rite_log,
        )
        self.processes.append(ctx["rite"])
        offset = rite_log.stat().st_size if rite_log.exists() else 0

        iris.stop()
        iris.start()
        self.processes.append(iris.process)
        wait_until(
            lambda: "replay_cursor_expired" in read_text_from(rite_log, offset),
            "visible expired-cursor degradation",
        )
        new_log = read_text_from(rite_log, offset)
        checker.check(
            "E.degraded logged",
            "Iris rejected the persisted replay cursor" in new_log,
            new_log[-800:],
        )
        observed = wait_until(
            lambda: (read_json(state) or {}).get("degraded")
            if (read_json(state) or {}).get("degraded")
            else None,
            "persisted degraded state",
            timeout=5.0,
        )
        checker.equal("E.degraded reason", observed.get("reason"), "replay_cursor_expired")
        wait_until(
            lambda: "recovered Iris retained history" in read_text_from(rite_log, offset)
            and "recovery" in read_text_from(rite_log, offset),
            "retained-history recovery after degraded cursor",
        )
        wait_until(
            lambda: (read_json(state) or {}).get("degraded") is None,
            "degraded state cleared after recovery",
        )
        time.sleep(1.5)
        body = "after degraded recovery"
        checker.equal("E.enqueue after recovery", bridge.enqueue(stop_hook(body)).returncode, 0)
        checker.equal("E.send after recovery", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 1, "attempted": 1, "retried": 0, "terminal": 0
        })
        status = wait_rite_status(
            rite_port,
            lambda s: s["deliveries"]["accepted"] >= 3,
            "delivery after degraded recovery",
        )
        delivered = wait_until(
            lambda: [m for m in iris.destination_messages() if m.get("body") == body],
            "post-recovery destination delivery",
        )
        checker.equal("E.destination count", len(delivered), 1)
        checker.equal("E.accepted after recovery", status["deliveries"]["accepted"], 3)
        self.result["phases"]["E_expired_cursor"] = {
            "degraded_reason": observed.get("reason"),
            "recovered": True,
            "accepted": status["deliveries"]["accepted"],
        }
        ctx["rite"].stop()

    # -- phase F ---------------------------------------------------------
    def phase_failure_matrix(self, iris: Iris) -> None:
        checker = self.checker
        receiver = Receiver()
        receiver.start()
        self.receiver = receiver
        closed_port = free_port()
        rite_port = free_port()
        work = self.work / "rite-f"
        work.mkdir(parents=True)
        state = work / "receipts.json"
        config = work / "rite.toml"
        handlers = [
            handler_block(
                "attention-accepted",
                predicates("attention_required"),
                receiver.url("/accepted"),
            ),
            handler_block(
                "attention-connect-failure",
                predicates("attention_required"),
                f"http://127.0.0.1:{closed_port}/fail",
            ),
            handler_block(
                "attention-timeout",
                predicates("attention_required"),
                receiver.url("/slow"),
            ),
        ]
        write_rite(
            config,
            iris_base_url=iris.base_url,
            state_path=state,
            handlers=handlers,
            delivery_timeout_ms=1500,
            delivery_max_attempts=2,
            delivery_base_backoff_ms=100,
            delivery_max_backoff_ms=400,
        )
        rite = start_rite(self.args.rite_bin, config, rite_port, self.logs / "rite-f.log")
        self.processes.append(rite)
        wait_baseline(state)

        bridge = Bridge(self.args.hooks_bin, self.work / "bridge-f", self.logs / "bridge-f.log")
        checker.equal("F.attention enqueue", bridge.enqueue(attention_hook("failure matrix attention")).returncode, 0)
        checker.equal("F.attention send", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 1, "attempted": 1, "retried": 0, "terminal": 0
        })
        status = wait_rite_status(
            rite_port,
            lambda s: s["deliveries"]["accepted"] == 1
            and s["deliveries"]["terminal"] == 1
            and s["deliveries"]["uncertain"] == 1
            and s["deliveries"]["retry_wait"] == 0,
            "accepted/terminal/uncertain failure matrix",
            timeout=40.0,
        )
        checker.equal("F.accepted", status["deliveries"]["accepted"], 1)
        checker.equal("F.terminal", status["deliveries"]["terminal"], 1)
        checker.equal("F.uncertain", status["deliveries"]["uncertain"], 1)
        checker.equal("F.no pending retry", status["deliveries"]["retry_wait"], 0)
        self.status_payloads.append(json.dumps(status))
        checker.equal("F.receiver accepted", receiver.counts.get("/accepted"), 1)
        checker.equal("F.receiver slow once", receiver.counts.get("/slow"), 1)
        time.sleep(3.0)
        checker.equal("F.uncertain not retried", receiver.counts.get("/slow"), 1)
        checker.equal("F.accepted not repeated", receiver.counts.get("/accepted"), 1)

        ledger = delivery_ledger(state)
        by_name = {name: delivery for name, delivery in ledger.items()}
        checker.equal("F.ledger accepted state", by_name["attention-accepted"]["state"], "accepted")
        checker.equal("F.ledger terminal state", by_name["attention-connect-failure"]["state"], "terminal")
        checker.equal(
            "F.ledger terminal reason",
            by_name["attention-connect-failure"].get("terminal_reason"),
            "attempts_exhausted",
        )
        checker.equal(
            "F.ledger terminal error",
            by_name["attention-connect-failure"].get("last_error_class"),
            "connect_failed",
        )
        checker.equal("F.ledger uncertain state", by_name["attention-timeout"]["state"], "uncertain")
        checker.equal(
            "F.ledger timeout error",
            by_name["attention-timeout"].get("last_error_class"),
            "timeout_after_dispatch",
        )
        self.result["phases"]["F_failure_matrix"] = {
            "status": status["deliveries"],
            "receiver_counts": dict(receiver.counts),
            "delivery_states": {name: record["state"] for name, record in by_name.items()},
        }
        rite.stop()

    # -- phase G ---------------------------------------------------------
    def phase_crash_after_send(self, iris: Iris) -> None:
        checker = self.checker
        if self.receiver is None:
            raise HarnessError("failure-matrix receiver is not initialized")
        receiver = self.receiver
        rite_port = free_port()
        work = self.work / "rite-g"
        work.mkdir(parents=True)
        state = work / "receipts.json"
        config = work / "rite.toml"
        handlers = [
            handler_block(
                "crash-accepted",
                predicates("attention_required"),
                receiver.url("/accepted2"),
            ),
            handler_block(
                "crash-victim",
                predicates("attention_required"),
                receiver.url("/crash"),
            ),
        ]
        write_rite(
            config,
            iris_base_url=iris.base_url,
            state_path=state,
            handlers=handlers,
            delivery_timeout_ms=30000,
            delivery_max_attempts=2,
            delivery_base_backoff_ms=100,
            delivery_max_backoff_ms=400,
        )
        rite = start_rite(self.args.rite_bin, config, rite_port, self.logs / "rite-g.log")
        self.processes.append(rite)
        wait_baseline(state)

        bridge = Bridge(self.args.hooks_bin, self.work / "bridge-g", self.logs / "bridge-g.log")
        checker.equal("G.attention enqueue", bridge.enqueue(attention_hook("crash after send attention")).returncode, 0)
        checker.equal("G.attention send", bridge.send(f"{iris.base_url}/ingest"), {
            "acknowledged": 1, "attempted": 1, "retried": 0, "terminal": 0
        })
        wait_until(lambda: receiver.crash_seen.is_set(), "crash receiver accepted the request", timeout=30.0)
        checker.equal("G.accepted sibling before crash", receiver.counts.get("/accepted2"), 1)
        rite.kill()
        rite_port = free_port()
        rite = start_rite(self.args.rite_bin, config, rite_port, self.logs / "rite-g.log")
        self.processes.append(rite)
        status = wait_rite_status(
            rite_port,
            lambda s: s["deliveries"]["accepted"] >= 1 and s["deliveries"]["uncertain"] >= 1,
            "crash-after-send uncertain outcome",
            timeout=30.0,
        )
        checker.equal("G.accepted", status["deliveries"]["accepted"], 1)
        checker.equal("G.uncertain", status["deliveries"]["uncertain"], 1)
        checker.equal("G.terminal", status["deliveries"]["terminal"], 0)
        self.status_payloads.append(json.dumps(status))
        time.sleep(2.0)
        checker.equal("G.accepted sibling never re-sent", receiver.counts.get("/accepted2"), 1)
        ledger = delivery_ledger(state)
        checker.equal("G.ledger accepted", ledger["crash-accepted"]["state"], "accepted")
        checker.equal("G.ledger crash uncertain", ledger["crash-victim"]["state"], "uncertain")
        checker.equal(
            "G.ledger crash error",
            ledger["crash-victim"].get("last_error_class"),
            "interrupted_before_outcome",
        )
        self.result["phases"]["G_crash_after_send"] = {
            "status": status["deliveries"],
            "receiver_counts": dict(receiver.counts),
        }
        rite.stop()

    # -- phase H ---------------------------------------------------------
    def phase_diagnostics(self) -> None:
        checker = self.checker
        logs = collect_logs(
            self.logs / "iris-a.log",
            self.logs / "iris-b.log",
            self.logs / "rite-a.log",
            self.logs / "rite-f.log",
            self.logs / "rite-g.log",
        )
        for secret_name, secret in (("agent-hook secret", SECRET), ("github secret", GITHUB_SECRET)):
            checker.check(f"H.log has no {secret_name}", secret not in logs, "absent")
        for marker in (
            QUOTED_BODY,
            ATTENTION_BODY,
            "failure matrix attention",
            "crash after send attention",
        ):
            checker.check("H.log has no message body", marker not in logs, marker)
        status_payload = "\n".join(self.status_payloads)
        checker.check("H.status has no secret", SECRET not in status_payload, "absent")
        checker.check("H.status has no body", QUOTED_BODY not in status_payload, "absent")
        checker.check("H.status captured", bool(self.status_payloads), len(self.status_payloads))
        if self.bridge_a is None:
            raise HarnessError("bridge A was not initialized")
        bridge_status = run(
            [str(self.args.hooks_bin), "status", "--json", "--entries"],
            env=self.bridge_a.base_env,
        )
        checker.equal("H.bridge status rc", bridge_status.returncode, 0)
        bridge_text = bridge_status.stdout.decode()
        checker.check("H.bridge status has no secret", SECRET not in bridge_text, "absent")
        checker.check("H.bridge status has no body", QUOTED_BODY not in bridge_text, "absent")
        self.result["phases"]["H_diagnostics"] = {
            "logs_checked": 5,
            "status_payloads": len(self.status_payloads),
            "body_free": True,
            "secret_free": True,
        }

    # -- run -------------------------------------------------------------
    def run(self) -> dict:
        try:
            iris, ctx = self.phase_happy_path()
            self.phase_filtering(iris, ctx)
            self.phase_bridge_replay()
            self.phase_rite_replay(iris, ctx)
            self.phase_expired_cursor(iris, ctx)
            self.phase_failure_matrix(iris)
            self.phase_crash_after_send(iris)
            self.phase_diagnostics()
            iris.stop()
            self.result["ok"] = True
        finally:
            for process in reversed(self.processes):
                process.stop()
            if self.receiver is not None:
                self.receiver.stop()
        return self.result


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    default_target = Path(os.environ.get("COD503_TARGET_DIR", REPO_ROOT / "target"))
    parser.add_argument("--rite-bin", type=Path, default=os.environ.get("RITE_BIN", default_target / "debug" / "rite"))
    parser.add_argument("--iris-bin", type=Path, default=os.environ.get("IRIS_BIN", "/opt/data/repos/iris/target/debug/iris"))
    parser.add_argument("--iris-mcp-bin", type=Path, default=os.environ.get("IRIS_MCP_BIN", "/opt/data/repos/iris/target/debug/iris-mcp"))
    parser.add_argument("--hooks-bin", type=Path, default=os.environ.get("HOOKS_BIN", "/opt/data/repos/iris/target/debug/iris-claude-hooks"))
    parser.add_argument("--workdir", type=Path, default=None)
    parser.add_argument("--keep", action="store_true", default=os.environ.get("KEEP") == "1")
    args = parser.parse_args(argv)

    for name in ("rite_bin", "iris_bin", "iris_mcp_bin", "hooks_bin"):
        path = getattr(args, name)
        if not path.exists():
            parser.error(f"missing executable: {path}")

    harness = Harness(args)
    try:
        result = harness.run()
    except HarnessError as error:
        print(
            json.dumps(
                {
                    "ok": False,
                    "error": str(error),
                    "scratch": str(harness.work),
                    "phases": harness.result.get("phases"),
                    "checks": harness.checker.checks,
                },
                indent=2,
            )
        )
        return 1
    result["finished_at"] = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    print(json.dumps(result, indent=2))
    if not args.keep and result.get("ok"):
        import shutil

        shutil.rmtree(harness.work, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
