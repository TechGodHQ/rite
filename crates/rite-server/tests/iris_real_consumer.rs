//! Real Iris server consumer acceptance for the durable receipt slice.
//!
//! This test is intentionally driven by an external pinned Iris binary:
//! `RITE_IRIS_BIN` must point at an `iris` executable built from Iris
//! `b1b184fe1bc26475197b2f55be75850f3d5f22e5` (the COD-494 merge that contains
//! the COD-492 `/v2` retained reader and COD-485 replay contract). Without the
//! variable the test reports a skip instead of faking a green run.
//!
//! It exercises the released public replay contract over loopback: live
//! cursor emission, cursor round-trip replay, malformed-cursor 400,
//! cross-restart 409, and the Rite subscription runtime consuming a real
//! published ingest while a baseline snapshot suppresses prior history.

use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use axum::{Router, routing::post};
use rite_server::{configured_state, initialize_iris_receipts, start_iris_subscription};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    time::{sleep, timeout},
};

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);
const TOKEN: &str = "synthetic-real-iris-token";

struct IrisServer {
    child: Child,
    base_url: String,
    config_path: PathBuf,
    ingest_dir: PathBuf,
    attachment_dir: PathBuf,
    audit_dir: PathBuf,
}

impl IrisServer {
    async fn spawn(binary: &Path, directory: &Path) -> Self {
        let config_path = directory.join("iris.toml");
        std::fs::write(
            &config_path,
            r#"[ingest]
sources = ["alpha"]

[ingest.secrets]
alpha = "synthetic-ingest-secret"

[providers.mock]
enabled = true
"#,
        )
        .expect("synthetic Iris config writes");
        let ingest_dir = directory.join("ingest");
        let attachment_dir = directory.join("attachments");
        let audit_dir = directory.join("audit");
        std::fs::create_dir_all(&ingest_dir).expect("ingest dir");
        std::fs::create_dir_all(&attachment_dir).expect("attachment dir");
        std::fs::create_dir_all(&audit_dir).expect("audit dir");
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("port probe binds");
        let port = listener.local_addr().expect("probe address").port();
        drop(listener);
        let base_url = format!("http://127.0.0.1:{port}");
        let child = spawn_child(
            binary,
            &format!("127.0.0.1:{port}"),
            &config_path,
            &ingest_dir,
            &attachment_dir,
            &audit_dir,
        )
        .expect("Iris child starts");
        let server = Self {
            child,
            base_url,
            config_path,
            ingest_dir,
            attachment_dir,
            audit_dir,
        };
        server.wait_healthy().await;
        server
    }

    async fn restart(mut self, binary: &Path) -> Self {
        self.stop();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("port probe binds");
        let port = listener.local_addr().expect("probe address").port();
        drop(listener);
        self.base_url = format!("http://127.0.0.1:{port}");
        self.child = spawn_child(
            binary,
            &format!("127.0.0.1:{port}"),
            &self.config_path,
            &self.ingest_dir,
            &self.attachment_dir,
            &self.audit_dir,
        )
        .expect("Iris child restarts");
        self.wait_healthy().await;
        self
    }

    async fn wait_healthy(&self) {
        let client = reqwest::Client::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(response) = client.get(format!("{}/health", self.base_url)).send().await
                && response.status().is_success()
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "real Iris server did not become healthy at {}",
                self.base_url
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    async fn ingest(&self, binary: &Path, batch: &str) {
        let output = tokio::task::spawn_blocking({
            let binary = binary.to_path_buf();
            let batch = batch.to_owned();
            let config_path = self.config_path.clone();
            let ingest_dir = self.ingest_dir.clone();
            move || {
                Command::new(binary)
                    .arg("ingest-batch")
                    .arg("--batch")
                    .arg(batch)
                    .env("IRIS_CONFIG", config_path)
                    .env("IRIS_INGEST_DIR", ingest_dir)
                    .env_remove("IRIS_API_TOKEN")
                    .output()
            }
        })
        .await
        .expect("ingest task joins")
        .expect("compiled iris ingest-batch runs");
        assert!(
            output.status.success(),
            "ingest-batch failed: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("\"applied\""),
            "unexpected ingest output: {stdout}"
        );
    }
}

impl Drop for IrisServer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn_child(
    binary: &Path,
    address: &str,
    config_path: &Path,
    ingest_dir: &Path,
    attachment_dir: &Path,
    audit_dir: &Path,
) -> std::io::Result<Child> {
    Command::new(binary)
        .arg("serve")
        .arg("--config")
        .arg(config_path)
        .arg("--addr")
        .arg(address)
        .env("IRIS_CONFIG", config_path)
        .env("IRIS_INGEST_DIR", ingest_dir)
        .env("IRIS_ATTACHMENT_DIR", attachment_dir)
        .env("IRIS_AUDIT_DIR", audit_dir)
        .env("IRIS_API_TOKEN", TOKEN)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
}

fn batch(replay_key: &str, message_id: &str, thread_id: &str, body: &str) -> String {
    json!({
        "source": "alpha",
        "replay_key": replay_key,
        "mutations": [
            {
                "kind": "upsert_contact",
                "id": "00000000-0000-0000-0000-0000000000cc",
                "source": "alpha",
                "provider_instance": "alpha.primary",
                "source_id": "actor",
                "display_name": "Synthetic Actor",
                "metadata": { "synthetic": true }
            },
            {
                "kind": "upsert_thread",
                "id": thread_id,
                "source": "alpha",
                "provider_instance": "alpha.primary",
                "source_id": "thread",
                "title": "synthetic thread",
                "participants": [],
                "last_message_at": "2026-12-22T00:00:00Z",
                "metadata": { "synthetic": true }
            },
            {
                "kind": "append_message",
                "message": {
                    "id": message_id,
                    "thread_id": thread_id,
                    "source": "alpha",
                    "source_id": message_id,
                    "sender": {
                        "id": "00000000-0000-0000-0000-0000000000cc",
                        "source": "alpha",
                        "provider_instance": "alpha.primary",
                        "source_id": "actor",
                        "display_name": "Synthetic Actor",
                        "metadata": { "synthetic": true }
                    },
                    "kind": "text",
                    "body": body,
                    "attachments": [],
                    "timestamp": "2026-12-22T00:00:00Z",
                    "is_outbound": false,
                    "metadata": { "synthetic": true }
                }
            }
        ]
    })
    .to_string()
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

struct SseReader {
    response: reqwest::Response,
    buffer: Vec<u8>,
}

impl SseReader {
    fn new(response: reqwest::Response) -> Self {
        Self {
            response,
            buffer: Vec::new(),
        }
    }

    async fn next_frame(&mut self) -> (Option<String>, Option<String>, String) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            if let Some((end, delimiter)) = frame_end(&self.buffer) {
                let frame = self.buffer[..end].to_vec();
                self.buffer.drain(..end + delimiter);
                let text = String::from_utf8_lossy(&frame);
                let mut event = None;
                let mut id = None;
                let mut data = Vec::new();
                for line in text.replace("\r\n", "\n").split('\n') {
                    if line.is_empty() || line.starts_with(':') {
                        continue;
                    }
                    let (field, value) = line.split_once(':').unwrap_or((line, ""));
                    let value = value.strip_prefix(' ').unwrap_or(value);
                    match field {
                        "event" => event = Some(value.to_owned()),
                        "id" => id = Some(value.to_owned()),
                        "data" => data.push(value.to_owned()),
                        _ => {}
                    }
                }
                return (event, id, data.join("\n"));
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for an SSE frame"
            );
            let chunk = timeout(Duration::from_secs(10), self.response.chunk())
                .await
                .expect("SSE chunk wait times out")
                .expect("SSE body reads")
                .expect("SSE body ended before the expected frame");
            self.buffer.extend_from_slice(&chunk);
        }
    }

    async fn read_ready(&mut self) -> u64 {
        loop {
            let (event, _, data) = self.next_frame().await;
            if event.as_deref() == Some("control") {
                let value: Value = serde_json::from_str(&data).expect("control JSON");
                if value["kind"] == "ready" {
                    return value["registration_generation"]
                        .as_u64()
                        .expect("ready generation");
                }
            }
        }
    }

    async fn read_message(&mut self) -> (Option<String>, String) {
        loop {
            let (event, id, data) = self.next_frame().await;
            if event.as_deref() == Some("message") && !data.is_empty() {
                return (id, data);
            }
        }
    }
}

fn frame_end(buffer: &[u8]) -> Option<(usize, usize)> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|end| (end, 4))
        .or_else(|| {
            buffer
                .windows(2)
                .position(|window| window == b"\n\n")
                .map(|end| (end, 2))
        })
}

async fn action_collector() -> (String, mpsc::UnboundedReceiver<Value>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("action listener binds");
    let address = listener.local_addr().expect("action address");
    let app = Router::new().route(
        "/action",
        post(move |body: String| {
            let sender = sender.clone();
            async move {
                if let Ok(value) = serde_json::from_str::<Value>(&body) {
                    let _ = sender.send(value);
                }
                "ok"
            }
        }),
    );
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{address}/action"), receiver)
}

fn temporary_directory() -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "rite-real-iris-{}-{}",
        std::process::id(),
        TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&path).expect("real Iris temp directory");
    path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn pinned_real_iris_replay_contract_and_receipt_runtime() {
    let Some(binary) = std::env::var_os("RITE_IRIS_BIN").map(PathBuf::from) else {
        eprintln!("skipping real Iris acceptance: set RITE_IRIS_BIN to a pinned iris binary");
        return;
    };
    let directory = temporary_directory();
    let server = IrisServer::spawn(&binary, &directory).await;
    let thread_id = "00000000-0000-0000-0000-0000000000ee";
    let message_id = "00000000-0000-0000-0000-0000000000e1";
    let first_batch = batch("real-iris-1", message_id, thread_id, "from pinned Iris");

    let http = client();
    let response = http
        .get(format!("{}/v1/events", server.base_url))
        .bearer_auth(TOKEN)
        .send()
        .await
        .expect("live subscription opens");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let mut live = SseReader::new(response);
    live.read_ready().await;
    // Register before committing so the live broker hands the message to this
    // subscription rather than only the retained snapshot.
    server.ingest(&binary, &first_batch).await;
    let (cursor, payload) = live.read_message().await;
    let cursor = cursor.expect("live message carries an opaque cursor");
    assert!(
        cursor.contains('.')
            && cursor
                .split('.')
                .next()
                .is_some_and(|part| part.len() == 22),
        "released contract emits the opaque incarnation cursor: {cursor}"
    );
    let message: Value = serde_json::from_str(&payload).expect("live message JSON");
    assert_eq!(message["id"], message_id);
    assert_eq!(message["body"], "from pinned Iris");

    let follow_message_id = "00000000-0000-0000-0000-0000000000f1";
    let follow_batch = batch(
        "real-iris-1b",
        follow_message_id,
        thread_id,
        "second live message",
    );
    server.ingest(&binary, &follow_batch).await;
    let (cursor_two, payload_two) = live.read_message().await;
    assert_ne!(cursor_two.as_deref(), Some(cursor.as_str()));

    let replay = http
        .get(format!("{}/v1/events", server.base_url))
        .query(&[("cursor", cursor.as_str())])
        .bearer_auth(TOKEN)
        .send()
        .await
        .expect("cursor replay opens");
    assert_eq!(replay.status(), reqwest::StatusCode::OK);
    let mut replay_reader = SseReader::new(replay);
    replay_reader.read_ready().await;
    let (replayed_cursor, replayed_payload) = replay_reader.read_message().await;
    assert_eq!(replayed_cursor, cursor_two);
    assert_eq!(replayed_payload, payload_two);
    let replayed_message: Value =
        serde_json::from_str(&replayed_payload).expect("replayed message JSON");
    assert_eq!(replayed_message["id"], follow_message_id);

    let invalid = http
        .get(format!("{}/v1/events", server.base_url))
        .query(&[("cursor", "not-a-cursor")])
        .bearer_auth(TOKEN)
        .send()
        .await
        .expect("invalid cursor responds");
    assert_eq!(invalid.status(), reqwest::StatusCode::BAD_REQUEST);
    let invalid_body: Value = invalid.json().await.expect("invalid cursor JSON");
    assert_eq!(invalid_body["error"], "invalid_replay_cursor");

    let mut restarted = server.restart(&binary).await;
    let expired = http
        .get(format!("{}/v1/events", restarted.base_url))
        .query(&[("cursor", cursor.as_str())])
        .bearer_auth(TOKEN)
        .send()
        .await
        .expect("expired cursor responds");
    assert_eq!(expired.status(), reqwest::StatusCode::CONFLICT);
    let expired_body: Value = expired.json().await.expect("expired cursor JSON");
    assert_eq!(expired_body["error"], "replay_cursor_expired");

    let (action_url, mut actions) = action_collector().await;
    let state_dir = directory.join("rite-state");
    std::fs::create_dir_all(&state_dir).expect("Rite state dir");
    let config_text = format!(
        r#"[sources.iris]
enabled = true
base_url = "{}"
api_token = "{TOKEN}"

[sources.iris.receipt_state]
path = "{}"
max_receipts = 512

[[rites]]
name = "iris-all"
source = "iris"
match = {{ event_type = "text" }}
action = {{ type = "http_post", url = "{action_url}" }}
"#,
        restarted.base_url,
        state_dir.join("receipts.json").to_string_lossy()
    );
    let parsed = rite_server::load_config(&config_text).expect("Rite config parses");
    let mut state =
        configured_state("synthetic-webhook-secret", parsed).expect("Rite state builds");
    initialize_iris_receipts(&mut state).expect("Rite receipts initialize");
    let receipts = state.iris_receipts.clone().expect("Rite receipt store");
    start_iris_subscription(&state);

    let baseline_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !receipts.is_baseline_complete() {
        assert!(
            tokio::time::Instant::now() < baseline_deadline,
            "Rite did not complete its retained-history baseline: {:?}",
            receipts.degraded()
        );
        sleep(Duration::from_millis(100)).await;
    }

    let second_message_id = "00000000-0000-0000-0000-0000000000e2";
    let second_batch = batch(
        "real-iris-2",
        second_message_id,
        thread_id,
        "live after baseline",
    );
    let ingest_retry = async {
        loop {
            let output = tokio::task::spawn_blocking({
                let binary = binary.clone();
                let batch = second_batch.clone();
                let config_path = restarted.config_path.clone();
                let ingest_dir = restarted.ingest_dir.clone();
                move || {
                    Command::new(&binary)
                        .arg("ingest-batch")
                        .arg("--batch")
                        .arg(&batch)
                        .env("IRIS_CONFIG", config_path)
                        .env("IRIS_INGEST_DIR", ingest_dir)
                        .env_remove("IRIS_API_TOKEN")
                        .output()
                }
            })
            .await
            .expect("second ingest task joins")
            .expect("second ingest runs");
            if output.status.success() {
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    stdout.contains("\"applied\""),
                    "unexpected output: {stdout}"
                );
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(Duration::from_secs(15), ingest_retry)
        .await
        .expect("second ingest applies");

    let action = timeout(Duration::from_secs(20), actions.recv())
        .await
        .expect("Rite dispatches the live ingest")
        .expect("Rite action payload");
    assert_eq!(action["body"], "live after baseline");
    assert!(
        receipts.has_receipt(message_id),
        "baseline captured the pre-subscription retained message"
    );
    assert!(receipts.has_receipt(second_message_id));
    assert!(
        !receipts
            .pending()
            .iter()
            .any(|pending| pending.message_id == message_id),
        "baseline history must never dispatch"
    );
    assert!(
        receipts.checkpoint().is_some(),
        "live delivery persisted a replay cursor"
    );
    restarted.stop();
    std::fs::remove_dir_all(directory).expect("real Iris temp directory removed");
}
