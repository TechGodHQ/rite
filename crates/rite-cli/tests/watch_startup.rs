use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
const PROCESS_TIMEOUT: Duration = Duration::from_secs(10);
const SAVED_ACTION_URL: &str = "http://127.0.0.1:9/watch";

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn temp_dir() -> PathBuf {
    let root = std::env::temp_dir();
    loop {
        let path = root.join(format!(
            "rite-cod482-cli-{}-{}",
            std::process::id(),
            NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
        ));
        if fs::create_dir(&path).is_ok() {
            return path;
        }
    }
}

/// Reproduce the durable action identity exactly as `rite-core` serializes one
/// `RiteAction::HttpPost` with default headers/body fields.
fn saved_action_fingerprint() -> String {
    let serialized = format!(
        r#"{{"type":"http_post","url":"{SAVED_ACTION_URL}","headers":{{}},"body_template":null}}"#
    );
    hex::encode(Sha256::digest(serialized.as_bytes()))
}

/// Seed one durable watch with a pending firing created under `SAVED_ACTION_URL`
/// and write a serve configuration using `configured_action_url`.
fn write_action_snapshot_fixture(
    directory: &Path,
    name: &str,
    configured_action_url: &str,
) -> (PathBuf, PathBuf, Vec<u8>) {
    let state_path = directory.join("watch-state.json");
    let config_path = directory.join("rite.toml");
    let config = format!(
        "[watch_state]\npath = \"{}\"\n\n[[watches]]\nname = \"{}\"\nwatch_source = [\"github\"]\nmatch = {{ event_type = \"push\" }}\nwindow_secs = 60\naction = {{ type = \"http_post\", url = \"{}\" }}\n",
        state_path.display(),
        name,
        configured_action_url
    );
    fs::write(&config_path, config).expect("write synthetic config");

    let mut watches = serde_json::Map::new();
    watches.insert(
        name.to_owned(),
        serde_json::json!({
            "sequence": 1,
            "last_seen_utc_ms": 1_700_000_010_000_i64,
            "arm_started_utc_ms": 1_700_000_010_000_i64,
            "window_secs": 60,
            "silence_deadline_utc_ms": 1_700_000_070_000_i64,
            "last_fired_utc_ms": 1_700_000_070_000_i64,
            "pending": {
                "id": format!("{name}:1"),
                "sequence": 1,
                "event": {
                    "source": "monitor",
                    "event_type": "deadline_exceeded",
                    "action": null,
                    "timestamp": "2023-11-14T22:14:30Z",
                    "severity": "warning",
                    "title": format!("Watch {name} deadline exceeded"),
                    "body": null,
                    "metadata": {
                        "watch_name": name,
                        "firing_id": format!("{name}:1")
                    }
                },
                "created_at_utc_ms": 1_700_000_070_000_i64,
                "action_fingerprint": saved_action_fingerprint(),
                "attempts_reserved": 0,
                "uncertain": false,
                "phase": {
                    "phase": "ready",
                    "eligible_utc_ms": 1_700_000_070_000_i64
                }
            },
            "last_outcome": null
        }),
    );
    let state = serde_json::json!({
        "version": 1,
        "high_water_utc_ms": 1_700_001_000_000_i64,
        "written_at_utc_ms": 1_700_000_900_000_i64,
        "watches": watches
    });
    let state_bytes = serde_json::to_vec_pretty(&state).expect("serialize synthetic state");
    fs::write(&state_path, &state_bytes).expect("write synthetic state");
    (state_path, config_path, state_bytes)
}

fn assert_durable_state_unchanged(
    state_path: &Path,
    name: &str,
    before_bytes: &[u8],
    before_sha: &str,
    before_modified: std::time::SystemTime,
    before_state: &serde_json::Value,
) {
    assert_eq!(
        fs::read(state_path).expect("post-failure bytes"),
        before_bytes,
        "failed startup never rewrites durable state"
    );
    let after_sha = hex::encode(Sha256::digest(
        fs::read(state_path).expect("post-failure bytes for hash"),
    ));
    assert_eq!(after_sha, before_sha, "durable state SHA-256 is unchanged");
    assert_eq!(
        fs::metadata(state_path)
            .expect("post-failure metadata")
            .modified()
            .expect("post-failure mtime"),
        before_modified,
        "failed startup never touches durable state"
    );

    let after_state: serde_json::Value =
        serde_json::from_slice(&fs::read(state_path).expect("post-failure JSON"))
            .expect("durable state remains valid JSON");
    let after_pending = &after_state["watches"][name]["pending"];
    let before_pending = &before_state["watches"][name]["pending"];
    assert_eq!(
        after_pending, before_pending,
        "the pending firing's attempts_reserved, phase and uncertain values are unchanged"
    );
    assert_eq!(after_pending["attempts_reserved"], 0);
    assert_eq!(after_pending["phase"]["phase"], "ready");
    assert_eq!(after_pending["uncertain"], false);
}

#[test]
fn serving_a_new_watch_commits_its_initial_arm_before_accepting_traffic() {
    let directory = temp_dir();
    let state_path = directory.join("watch-state.json");
    let config_path = directory.join("rite.toml");
    let config = format!(
        "[watch_state]\npath = \"{}\"\n\n[[watches]]\nname = \"heartbeat-monitor\"\nwatch_source = [\"github\"]\nmatch = {{ event_type = \"push\" }}\nwindow_secs = 60\naction = {{ type = \"http_post\", url = \"http://127.0.0.1:9/watch\" }}\n",
        state_path.display()
    );
    fs::write(&config_path, config).expect("write synthetic config");
    let probe = TcpListener::bind("127.0.0.1:0").expect("reserve local test port");
    let address = probe.local_addr().expect("test listener address");
    drop(probe);

    let child = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "--listen",
            &address.to_string(),
        ])
        .env("RITE_GITHUB_WEBHOOK_SECRET", "synthetic-test-secret")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start isolated Rite process");
    let mut child = ChildGuard(child);

    let mut state_bytes = None;
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.0.try_wait().expect("inspect Rite process") {
            panic!("Rite exited before creating watch state: {status}");
        }
        if let Ok(bytes) = fs::read(&state_path) {
            state_bytes = Some(bytes);
            break;
        }
        std::thread::yield_now();
    }

    let state_bytes = state_bytes.expect("serving must commit the new watch's initial arm");
    let state: serde_json::Value =
        serde_json::from_slice(&state_bytes).expect("watch state is valid JSON");
    assert_eq!(state["version"], 1);
    assert!(
        state["watches"]["heartbeat-monitor"].is_object(),
        "the initial never-seen arm is durably present"
    );
    drop(child);
    fs::remove_dir_all(directory).expect("remove synthetic fixture");
}

#[test]
fn a_second_serving_process_cannot_acquire_the_live_watch_state_lock() {
    let directory = temp_dir();
    let state_path = directory.join("watch-state.json");
    let config_path = directory.join("rite.toml");
    let config = format!(
        "[watch_state]\npath = \"{}\"\n\n[[watches]]\nname = \"lock-owner\"\nwatch_source = [\"github\"]\nmatch = {{ event_type = \"push\" }}\nwindow_secs = 60\naction = {{ type = \"http_post\", url = \"http://127.0.0.1:9/watch\" }}\n",
        state_path.display()
    );
    fs::write(&config_path, config).expect("write shared synthetic config");
    let first_probe = TcpListener::bind("127.0.0.1:0").expect("reserve first listener");
    let first_address = first_probe.local_addr().unwrap();
    let second_probe = TcpListener::bind("127.0.0.1:0").expect("reserve second listener");
    let second_address = second_probe.local_addr().unwrap();
    drop(first_probe);
    drop(second_probe);

    let mut first = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_rite"))
            .args([
                "--config",
                config_path.to_str().unwrap(),
                "--listen",
                &first_address.to_string(),
            ])
            .env("RITE_GITHUB_WEBHOOK_SECRET", "synthetic-test-secret")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start first isolated Rite process"),
    );
    let ready_deadline = Instant::now() + PROCESS_TIMEOUT;
    let mut first_ready = false;
    while Instant::now() < ready_deadline {
        if let Some(status) = first.0.try_wait().unwrap() {
            panic!("first Rite process exited unexpectedly: {status}");
        }
        if exchange(
            first_address,
            "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .is_ok_and(|response| response.contains("200 OK"))
        {
            first_ready = true;
            break;
        }
        std::thread::yield_now();
    }
    assert!(first_ready, "first process owns and serves the watch state");

    let second = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().unwrap(),
            "--listen",
            &second_address.to_string(),
        ])
        .env("RITE_GITHUB_WEBHOOK_SECRET", "synthetic-test-secret")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start second isolated Rite process");
    let mut second = ChildGuard(second);
    let failure_deadline = Instant::now() + PROCESS_TIMEOUT;
    let mut second_status = None;
    while Instant::now() < failure_deadline {
        if let Some(status) = second.0.try_wait().unwrap() {
            second_status = Some(status);
            break;
        }
        std::thread::yield_now();
    }
    let status = second_status.expect("second process must fail on the live file lock");
    assert!(
        !status.success(),
        "lock contention exits nonzero before bind"
    );
    assert!(TcpStream::connect_timeout(&second_address, Duration::from_millis(100)).is_err());
    assert!(
        exchange(
            first_address,
            "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .is_ok_and(|response| response.contains("200 OK"))
    );

    drop(second);
    drop(first);
    fs::remove_dir_all(directory).expect("remove shared synthetic fixture");
}

#[test]
fn invalid_durable_record_exits_before_the_cli_binds_and_preserves_saved_bytes() {
    let directory = temp_dir();
    let state_path = directory.join("watch-state.json");
    let config_path = directory.join("rite.toml");
    let config = format!(
        "[watch_state]\npath = \"{}\"\n\n[[watches]]\nname = \"prebind-watch\"\nwatch_source = [\"github\"]\nmatch = {{ event_type = \"push\" }}\nwindow_secs = 60\naction = {{ type = \"http_post\", url = \"http://127.0.0.1:9/watch\" }}\n",
        state_path.display()
    );
    fs::write(&config_path, config).expect("write synthetic config");
    let corrupt = br#"{"version":99,"high_water_utc_ms":1,"written_at_utc_ms":1,"watches":{}}"#;
    fs::write(&state_path, corrupt).expect("write unsupported version fixture");
    let probe = TcpListener::bind("127.0.0.1:0").expect("reserve local test port");
    let address = probe.local_addr().expect("test listener address");
    drop(probe);
    let child = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "--listen",
            &address.to_string(),
        ])
        .env("RITE_GITHUB_WEBHOOK_SECRET", "synthetic-test-secret")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start isolated Rite process");
    let mut child = ChildGuard(child);
    let mut exit_status = None;
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.0.try_wait().expect("inspect pre-bind failure") {
            exit_status = Some(status);
            break;
        }
        std::thread::yield_now();
    }
    let status = exit_status.expect("invalid state fails before any serving loop");
    assert!(!status.success(), "invalid state exits nonzero");
    assert_eq!(fs::read(&state_path).unwrap(), corrupt);
    assert!(TcpStream::connect_timeout(&address, std::time::Duration::from_millis(100)).is_err());
    drop(child);
    fs::remove_dir_all(directory).expect("remove synthetic fixture");
}

#[test]
fn changed_action_with_pending_firing_exits_before_bind_and_preserves_bytes() {
    let directory = temp_dir();
    let name = "changed-action";
    let (state_path, config_path, state_bytes) =
        write_action_snapshot_fixture(&directory, name, "http://127.0.0.1:9/other");
    let before_sha = hex::encode(Sha256::digest(&state_bytes));
    let before_modified = fs::metadata(&state_path)
        .expect("fixture metadata")
        .modified()
        .expect("fixture mtime");
    let before_state: serde_json::Value =
        serde_json::from_slice(&state_bytes).expect("fixture JSON");

    let probe = TcpListener::bind("127.0.0.1:0").expect("reserve local test port");
    let address = probe.local_addr().expect("test listener address");
    drop(probe);

    let mut child = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "--listen",
            &address.to_string(),
        ])
        .env("RITE_GITHUB_WEBHOOK_SECRET", "synthetic-test-secret")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start isolated Rite process");
    let mut stderr_pipe = child.stderr.take().expect("capture startup diagnostics");
    let mut child = ChildGuard(child);

    let mut exit_status = None;
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.0.try_wait().expect("inspect pre-bind failure") {
            exit_status = Some(status);
            break;
        }
        std::thread::yield_now();
    }
    let status = exit_status.expect("changed action fails before any serving loop");
    assert!(!status.success(), "changed action exits nonzero");

    let mut stderr = String::new();
    stderr_pipe
        .read_to_string(&mut stderr)
        .expect("read startup diagnostics");
    assert!(
        stderr.contains("pending watch action does not match its saved action identity"),
        "the ActionSnapshotMismatch class is named in the failure: {stderr}"
    );
    assert!(
        !stderr.contains("watch state is unavailable or invalid"),
        "the failure is the action-identity mismatch, not generic invalid state: {stderr}"
    );

    assert_durable_state_unchanged(
        &state_path,
        name,
        &state_bytes,
        &before_sha,
        before_modified,
        &before_state,
    );

    assert!(
        TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_err(),
        "the failed startup never accepts a connection on its listen address"
    );

    // The serve path opens the advisory lock file before validating durable
    // state, so a zero-byte inode may remain. It must not remain locked; the
    // failed process has released it before exit.
    let lock_path = state_path.with_extension("json.lock");
    if lock_path.exists() {
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .expect("open the remaining lock inode");
        lock.try_lock()
            .expect("failed startup must not leave the writer lock held");
        lock.unlock().expect("release the probe lock");
    }

    drop(child);
    fs::remove_dir_all(directory).expect("remove synthetic fixture");
}

#[test]
fn unchanged_action_with_pending_firing_starts_and_serves() {
    let directory = temp_dir();
    let name = "unchanged-action";
    let (_, config_path, _) = write_action_snapshot_fixture(&directory, name, SAVED_ACTION_URL);

    let probe = TcpListener::bind("127.0.0.1:0").expect("reserve local test port");
    let address = probe.local_addr().expect("test listener address");
    drop(probe);

    let child = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "--listen",
            &address.to_string(),
        ])
        .env("RITE_GITHUB_WEBHOOK_SECRET", "synthetic-test-secret")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start unchanged-action control process");
    let mut child = ChildGuard(child);

    let mut ready = false;
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.0.try_wait().expect("inspect control process") {
            panic!("unchanged action exited before serving: {status}");
        }
        if exchange(
            address,
            "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .is_ok_and(|response| response.contains("200 OK"))
        {
            ready = true;
            break;
        }
        std::thread::yield_now();
    }
    assert!(
        ready,
        "the same configuration starts and serves when its action is unchanged"
    );

    drop(child);
    let _ = fs::remove_dir_all(&directory);
}

fn exchange(address: SocketAddr, request: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect_timeout(&address, std::time::Duration::from_millis(50))?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(1)))?;
    stream.write_all(request.as_bytes())?;
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    Ok(response)
}

fn github_signature(secret: &str, body: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("synthetic key");
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

#[test]
fn required_runtime_persistence_failure_exits_cli_and_closes_serving_listener() {
    let directory = temp_dir();
    let moved_directory = directory.with_extension("offline");
    let state_path = directory.join("watch-state.json");
    let config_path = directory.join("rite.toml");
    let config = format!(
        "[watch_state]\npath = \"{}\"\n\n[[watches]]\nname = \"heartbeat-monitor\"\nwatch_source = [\"github\"]\nmatch = {{ event_type = \"push\" }}\nwindow_secs = 60\naction = {{ type = \"http_post\", url = \"http://127.0.0.1:9/watch\" }}\n",
        state_path.display()
    );
    fs::write(&config_path, config).expect("write synthetic config");
    let probe = TcpListener::bind("127.0.0.1:0").expect("reserve local test port");
    let address = probe.local_addr().expect("test listener address");
    drop(probe);
    let secret = "synthetic-test-secret";
    let child = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "--listen",
            &address.to_string(),
        ])
        .env("RITE_GITHUB_WEBHOOK_SECRET", secret)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start isolated Rite process");
    let mut child = ChildGuard(child);
    let mut ready = false;
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.0.try_wait().expect("inspect Rite process") {
            panic!("Rite exited before readiness: {status}");
        }
        if exchange(
            address,
            "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .is_ok_and(|response| response.contains("200 OK"))
        {
            ready = true;
            break;
        }
        std::thread::yield_now();
    }
    assert!(ready, "Rite listener becomes ready before fault injection");

    // The process still holds its advisory lock descriptor, but its configured
    // state parent disappears so the next required admission commit fails.
    fs::rename(&directory, &moved_directory).expect("remove the configured state directory");
    let body = br#"{"ref":"refs/heads/main","repository":{"name":"synthetic"}}"#;
    let signature = github_signature(secret, body);
    let request = format!(
        "POST /event/github HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nX-GitHub-Event: push\r\nX-Hub-Signature-256: {signature}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        std::str::from_utf8(body).expect("synthetic JSON is UTF-8")
    );
    let _ = exchange(address, &request);

    let mut exit_status = None;
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = child.0.try_wait().expect("inspect supervised exit") {
            exit_status = Some(status);
            break;
        }
        std::thread::yield_now();
    }
    let exit_status =
        exit_status.expect("required write failure terminates the actual CLI process");
    assert!(
        !exit_status.success(),
        "required write failure exits nonzero"
    );
    assert!(
        TcpStream::connect_timeout(&address, std::time::Duration::from_millis(100)).is_err(),
        "fatal watch failure stops accepting requests"
    );
    drop(child);
    fs::remove_dir_all(moved_directory).expect("remove synthetic state fixture");
}

#[test]
fn generated_read_command_never_initializes_or_locks_watch_state() {
    let directory = temp_dir();
    let state_path = directory.join("watch-state.json");
    let config_path = directory.join("rite.toml");
    let config = format!(
        "[watch_state]\npath = \"{}\"\n\n[[watches]]\nname = \"read-only-watch\"\nwatch_source = [\"github\"]\nmatch = {{ event_type = \"push\" }}\nwindow_secs = 60\naction = {{ type = \"http_post\", url = \"http://127.0.0.1:9/watch\" }}\n",
        state_path.display()
    );
    fs::write(&config_path, config).expect("write synthetic config");
    let result = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "list-sources",
        ])
        .output()
        .expect("run generated read operation");
    assert!(result.status.success());
    assert!(!state_path.exists());
    assert!(!state_path.with_extension("json.lock").exists());
    fs::remove_dir_all(directory).expect("remove synthetic fixture");
}

#[test]
fn generated_watch_reads_project_the_committed_fixture_without_mutation() {
    let directory = temp_dir();
    let state_path = directory.join("watch-state.json");
    let config_path = directory.join("rite.toml");
    fs::write(
        &config_path,
        include_str!("../../../tests/fixtures/watch-read/watch-read.toml"),
    )
    .expect("write committed fixture configuration");
    fs::write(
        &state_path,
        include_bytes!("../../../tests/fixtures/watch-read/watch-state.json"),
    )
    .expect("write committed fixture state");
    let before_bytes = fs::read(&state_path).expect("fixture bytes");
    let before_modified = fs::metadata(&state_path)
        .expect("fixture metadata")
        .modified()
        .expect("fixture mtime");

    let listed = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "list-watches",
        ])
        .current_dir(&directory)
        .output()
        .expect("run generated list-watches");
    assert!(
        listed.status.success(),
        "list-watches failed: {}",
        String::from_utf8_lossy(&listed.stderr)
    );
    let listed: serde_json::Value =
        serde_json::from_slice(&listed.stdout).expect("list-watches JSON");
    assert_eq!(listed["observation_kind"], "durable_snapshot");
    assert_eq!(listed["snapshot_version"], 1);
    assert_eq!(listed["snapshot_written_at"], 1_700_000_900_000_i64);
    assert_eq!(listed["watches"].as_array().expect("watches").len(), 8);
    let retry_wait = listed["watches"]
        .as_array()
        .expect("watches")
        .iter()
        .find(|watch| watch["name"] == "retry-wait")
        .expect("retry-wait projected");
    assert_eq!(retry_wait["status"], "firing");
    assert_eq!(retry_wait["next_deadline"], 1_700_000_160_000_i64);
    assert_eq!(retry_wait["pending"]["phase"], "waiting");
    assert_eq!(retry_wait["pending"]["retry_at"], 1_700_000_156_000_i64);
    assert!(!listed.to_string().contains("action_fingerprint"));

    let single = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "get-watch",
            "firing-attempting",
        ])
        .current_dir(&directory)
        .output()
        .expect("run generated get-watch");
    assert!(single.status.success());
    let single: serde_json::Value = serde_json::from_slice(&single.stdout).expect("get-watch JSON");
    assert_eq!(single["watch"]["name"], "firing-attempting");
    assert_eq!(single["watch"]["pending"]["phase"], "attempting");
    assert_eq!(
        single["watch"]["pending"]["recovery_at"],
        1_700_000_105_000_i64
    );

    let unknown = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "get-watch",
            "not-configured",
        ])
        .current_dir(&directory)
        .output()
        .expect("run unknown get-watch");
    assert_eq!(unknown.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&unknown.stdout).expect("error JSON"),
        serde_json::json!({ "error": "watch not found: not-configured" })
    );

    assert_eq!(
        fs::read(&state_path).expect("post-read bytes"),
        before_bytes,
        "generated reads never rewrite durable state"
    );
    assert_eq!(
        fs::metadata(&state_path)
            .expect("post-read metadata")
            .modified()
            .expect("post-read mtime"),
        before_modified,
        "generated reads never touch durable state"
    );
    assert!(
        !state_path.with_extension("json.lock").exists(),
        "generated reads never create the writer lock"
    );
    fs::remove_dir_all(directory).expect("remove fixture directory");
}

#[test]
fn generated_watch_reads_fail_closed_on_missing_corrupt_and_unsupported_state() {
    let directory = temp_dir();
    let config_path = directory.join("rite.toml");
    let state_path = directory.join("watch-state.json");
    fs::write(
        &config_path,
        include_str!("../../../tests/fixtures/watch-read/watch-read.toml"),
    )
    .expect("write fixture configuration");

    for (case, state_bytes) in [
        ("missing", None),
        ("corrupt", Some(b"{not json".as_slice())),
        (
            "unsupported",
            Some(
                br#"{"version":99,"high_water_utc_ms":1,"written_at_utc_ms":1,"watches":{}}"#
                    .as_slice(),
            ),
        ),
    ] {
        match state_bytes {
            Some(bytes) => fs::write(&state_path, bytes).expect("write invalid state"),
            None => {
                let _ = fs::remove_file(&state_path);
            }
        }
        for command in [vec!["list-watches"], vec!["get-watch", "retry-wait"]] {
            let mut args = vec![
                "--config",
                config_path.to_str().expect("config path is UTF-8"),
            ];
            args.extend(command.iter());
            let result = Command::new(env!("CARGO_BIN_EXE_rite"))
                .args(args)
                .current_dir(&directory)
                .output()
                .expect("run generated watch read");
            assert_eq!(
                result.status.code(),
                Some(1),
                "{case} state must fail closed"
            );
            let error: serde_json::Value =
                serde_json::from_slice(&result.stdout).expect("structured error JSON");
            assert_eq!(error["error"], "watch state is unavailable or invalid");
        }
    }
    fs::remove_dir_all(directory).expect("remove fixture directory");
}

#[test]
fn generated_list_watches_returns_an_empty_list_with_no_configured_watches() {
    let directory = temp_dir();
    let config_path = directory.join("rite.toml");
    fs::write(&config_path, "[[rites]]\nname = \"unrelated\"\nsource = \"github\"\nmatch = { event_type = \"push\" }\naction = { type = \"http_post\", url = \"http://127.0.0.1:9/hook\" }\n")
        .expect("write no-watch configuration");
    let result = Command::new(env!("CARGO_BIN_EXE_rite"))
        .args([
            "--config",
            config_path.to_str().expect("config path is UTF-8"),
            "list-watches",
        ])
        .current_dir(&directory)
        .output()
        .expect("run generated list-watches");
    assert!(result.status.success());
    let listed: serde_json::Value =
        serde_json::from_slice(&result.stdout).expect("list-watches JSON");
    assert_eq!(listed["observation_kind"], "durable_snapshot");
    assert_eq!(listed["watches"], serde_json::json!([]));
    fs::remove_dir_all(directory).expect("remove fixture directory");
}
