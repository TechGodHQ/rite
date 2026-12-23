//! Deterministic durable Iris subscription acceptance.
//!
//! A scripted loopback SSE server stands in for Iris's `/v1/events` stream and
//! the generated `/v2` retained-history pages. The real subscription and
//! action runtime is driven through `start_iris_subscription`, so cursor
//! round-trips, replay deduplication, split frames, degraded recovery,
//! baseline suppression and restart replay are exercised end to end.

use std::{
    collections::VecDeque,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{Router, routing::post};
use rite_server::{
    AppState, configured_state, initialize_iris_receipts,
    receipts::{BaselineRecord, CommitOutcome, ReceiptStore, ReceiptStoreConfig, handler_plan},
    start_iris_subscription,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::{sleep, timeout},
};

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
struct FakeResponse {
    status: u16,
    content_type: Option<&'static str>,
    chunks: Vec<Vec<u8>>,
}

impl FakeResponse {
    fn sse(frames: &[&str]) -> Self {
        Self {
            status: 200,
            content_type: Some("text/event-stream"),
            chunks: frames
                .iter()
                .map(|frame| (*frame).as_bytes().to_vec())
                .collect(),
        }
    }

    fn json(value: &Value) -> Self {
        Self {
            status: 200,
            content_type: Some("application/json"),
            chunks: vec![value.to_string().into_bytes()],
        }
    }

    fn status(status: u16, value: &Value) -> Self {
        Self {
            status,
            content_type: Some("application/json"),
            chunks: vec![value.to_string().into_bytes()],
        }
    }
}

#[derive(Debug)]
struct FakeIris {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
}

impl FakeIris {
    async fn start(
        sse: Vec<FakeResponse>,
        threads: Vec<FakeResponse>,
        messages: Vec<FakeResponse>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fake Iris listener binds");
        let address = listener.local_addr().expect("fake Iris address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let sse = Arc::new(Mutex::new(VecDeque::from(sse)));
        let threads = Arc::new(Mutex::new(VecDeque::from(threads)));
        let messages = Arc::new(Mutex::new(VecDeque::from(messages)));
        let recorded = Arc::clone(&requests);
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let sse = Arc::clone(&sse);
                let threads = Arc::clone(&threads);
                let messages = Arc::clone(&messages);
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    serve_connection(socket, &sse, &threads, &messages, &recorded).await;
                });
            }
        });
        Self { address, requests }
    }

    fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().expect("requests").clone()
    }
}

async fn serve_connection(
    mut socket: TcpStream,
    sse: &Mutex<VecDeque<FakeResponse>>,
    threads: &Mutex<VecDeque<FakeResponse>>,
    messages: &Mutex<VecDeque<FakeResponse>>,
    recorded: &Mutex<Vec<String>>,
) {
    let mut request = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let Ok(bytes) = socket.read(&mut chunk).await else {
            return;
        };
        if bytes == 0 {
            return;
        }
        request.extend_from_slice(&chunk[..bytes]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let request = String::from_utf8_lossy(&request).into_owned();
    recorded
        .lock()
        .expect("recorded requests")
        .push(request.clone());
    let line = request.lines().next().unwrap_or_default().to_owned();
    let response = if line.starts_with("GET /v1/events") {
        sse.lock().expect("sse script").pop_front()
    } else if line.starts_with("GET /v2/threads") {
        threads.lock().expect("threads script").pop_front()
    } else if line.starts_with("GET /v2/messages/") {
        messages.lock().expect("messages script").pop_front()
    } else {
        None
    };
    let Some(response) = response else {
        let _ = socket
            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            .await;
        return;
    };
    let content_type = response.content_type.unwrap_or("text/plain");
    let headers = format!(
        "HTTP/1.1 {} Scripted\r\nContent-Type: {content_type}\r\nConnection: close\r\n\r\n",
        response.status
    );
    let _ = socket.write_all(headers.as_bytes()).await;
    for part in response.chunks {
        if socket.write_all(&part).await.is_err() {
            return;
        }
        sleep(Duration::from_millis(2)).await;
    }
    let _ = socket.shutdown().await;
}

fn receipt_config(path: PathBuf) -> ReceiptStoreConfig {
    ReceiptStoreConfig {
        path,
        max_receipts: 512,
    }
}

fn temporary_directory() -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "rite-iris-durable-{}-{}",
        std::process::id(),
        TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&path).expect("synthetic receipt directory");
    path
}

fn message(id: &str, body: &str, timestamp: &str) -> String {
    json!({
        "id": id,
        "thread_id": "00000000-0000-0000-0000-0000000000aa",
        "source": "alpha",
        "source_id": format!("source-{id}"),
        "sender": { "source_id": "actor-1", "display_name": "Synthetic Actor" },
        "kind": "text",
        "body": body,
        "timestamp": timestamp,
        "is_outbound": false,
        "metadata": { "synthetic": true }
    })
    .to_string()
}

fn message_frame(cursor: &str, payload: &str) -> String {
    format!("event: message\nid: {cursor}\ndata: {payload}\n\n")
}

fn ready_frame(generation: u64) -> String {
    format!(
        "event: control\ndata: {}\n\n",
        json!({ "kind": "ready", "registration_generation": generation })
    )
}

fn retained_page(items: &[Value], generation: u64, next: Option<&str>) -> Value {
    json!({
        "items": items,
        "next_cursor": next,
        "snapshot": {
            "schema_version": "retained-history/v1",
            "commit_generation": generation,
            "captured_at": "2026-12-22T00:00:00Z"
        },
        "coverage": {
            "status": "complete",
            "as_of_generation": generation,
            "oldest_available_at": null,
            "newest_available_at": null,
            "attachment_content": "not_applicable",
            "reason": null
        }
    })
}

fn handler_config(base_url: &str, action_url: &str, token: Option<&str>) -> String {
    let token_line = token.map_or_else(String::new, |token| format!("api_token = \"{token}\"\n"));
    format!(
        r#"[sources.iris]
enabled = true
base_url = "{base_url}"
{token_line}
[sources.iris.receipt_state]
path = "__STATE__"
max_receipts = 512

[[rites]]
name = "iris-all"
source = "iris"
match = {{ event_type = "text" }}
action = {{ type = "http_post", url = "{action_url}" }}
"#
    )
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

fn state_for(
    fake: &FakeIris,
    action_url: &str,
    state_path: &Path,
    token: Option<&str>,
) -> AppState {
    let config_text = handler_config(&fake.url(), action_url, token)
        .replace("__STATE__", &state_path.to_string_lossy());
    let config = rite_server::load_config(&config_text).expect("synthetic config parses");
    let mut state = configured_state("synthetic-webhook-secret", config).expect("state builds");
    initialize_iris_receipts(&mut state).expect("receipt state initializes");
    state
}

#[tokio::test]
async fn resumes_from_committed_cursor_and_suppresses_replayed_identities() {
    let directory = temporary_directory();
    let state_path = directory.join("receipts.json");
    let first_message = message(
        "00000000-0000-0000-0000-000000000001",
        "héllo",
        "2026-12-22T00:00:01Z",
    );
    let second_message = message(
        "00000000-0000-0000-0000-000000000002",
        "second",
        "2026-12-22T00:00:02Z",
    );
    let frame = message_frame("inc.1", &first_message);
    let split = frame
        .as_bytes()
        .iter()
        .position(|byte| *byte == 0xC3)
        .expect("multibyte body exists")
        + 1;
    let first_chunks = vec![
        ready_frame(1).into_bytes(),
        b": heartbeat\n\n".to_vec(),
        frame.as_bytes()[..split].to_vec(),
        frame.as_bytes()[split..].to_vec(),
    ];
    let second_chunks = vec![
        ready_frame(2).into_bytes(),
        message_frame("inc.7", &first_message).into_bytes(),
        message_frame("inc.8", &second_message).into_bytes(),
    ];
    let empty_threads = retained_page(&[], 2, None);
    let fake = FakeIris::start(
        vec![
            FakeResponse {
                status: 200,
                content_type: Some("text/event-stream"),
                chunks: first_chunks,
            },
            FakeResponse {
                status: 200,
                content_type: Some("text/event-stream"),
                chunks: second_chunks,
            },
        ],
        vec![
            FakeResponse::json(&empty_threads),
            FakeResponse::json(&empty_threads),
        ],
        Vec::new(),
    )
    .await;
    let (action_url, mut actions) = action_collector().await;
    let state = state_for(&fake, &action_url, &state_path, Some("synthetic-token"));
    let receipts = state.iris_receipts.clone().expect("receipt store");
    start_iris_subscription(&state);

    let first = timeout(Duration::from_secs(10), actions.recv())
        .await
        .expect("first action arrives")
        .expect("first action payload");
    assert_eq!(first["body"], "héllo");

    let second = timeout(Duration::from_secs(10), actions.recv())
        .await
        .expect("second action arrives")
        .expect("second action payload");
    assert_eq!(second["body"], "second");
    sleep(Duration::from_millis(600)).await;
    assert!(
        actions.try_recv().is_err(),
        "replayed identity must not dispatch a second action"
    );

    let requests = fake.requests();
    assert!(
        requests
            .iter()
            .any(|request| request.contains("cursor=inc.1")),
        "reconnect must present the committed cursor: {requests:?}"
    );
    assert!(
        requests.iter().all(|request| request
            .to_ascii_lowercase()
            .contains("authorization: bearer synthetic-token")),
        "bearer auth must be preserved on every connection: {requests:?}"
    );
    assert_eq!(receipts.checkpoint().as_deref(), Some("inc.8"));
    assert_eq!(receipts.len(), 2);
    std::fs::remove_dir_all(directory).expect("synthetic directory removed");
}

#[tokio::test]
async fn baseline_records_history_without_dispatching_it() {
    let directory = temporary_directory();
    let state_path = directory.join("receipts.json");
    let historical = message(
        "00000000-0000-0000-0000-0000000000b1",
        "historical",
        "2026-12-21T00:00:00Z",
    );
    let live = message(
        "00000000-0000-0000-0000-0000000000b2",
        "live",
        "2026-12-22T00:00:00Z",
    );
    let thread = json!({
        "id": "00000000-0000-0000-0000-0000000000aa",
        "source": "alpha",
        "provider_instance": "alpha.primary",
        "source_id": "thread",
        "title": "synthetic",
        "participants": [],
        "last_message_at": "2026-12-22T00:00:00Z",
        "unread_count": null,
        "metadata": {}
    });
    let fake = FakeIris::start(
        vec![FakeResponse::sse(&[
            &ready_frame(5),
            &message_frame("inc.5", &live),
        ])],
        vec![FakeResponse::json(&retained_page(&[thread], 5, None))],
        vec![FakeResponse::json(&retained_page(
            &[serde_json::from_str(&historical).expect("historical message JSON")],
            5,
            None,
        ))],
    )
    .await;
    let (action_url, mut actions) = action_collector().await;
    let state = state_for(&fake, &action_url, &state_path, None);
    let receipts = state.iris_receipts.clone().expect("receipt store");
    start_iris_subscription(&state);

    let action = timeout(Duration::from_secs(10), actions.recv())
        .await
        .expect("live action arrives")
        .expect("live action payload");
    assert_eq!(action["body"], "live");
    sleep(Duration::from_millis(600)).await;
    assert!(
        actions.try_recv().is_err(),
        "historical baseline messages must never dispatch"
    );
    assert!(receipts.is_baseline_complete());
    assert!(receipts.has_receipt("00000000-0000-0000-0000-0000000000b1"));
    assert!(receipts.has_receipt("00000000-0000-0000-0000-0000000000b2"));
    std::fs::remove_dir_all(directory).expect("synthetic directory removed");
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn rejected_cursor_marks_degraded_and_recovers_retained_history() {
    let directory = temporary_directory();
    let state_path = directory.join("receipts.json");
    let fake = FakeIris::start(
        vec![
            FakeResponse::status(
                409,
                &json!({ "error": "replay_cursor_expired", "oldest_cursor": "inc.10" }),
            ),
            FakeResponse::sse(&[
                &ready_frame(10),
                &message_frame(
                    "inc.20",
                    &message(
                        "00000000-0000-0000-0000-0000000000c2",
                        "live after recovery",
                        "2026-12-22T00:00:02Z",
                    ),
                ),
            ]),
        ],
        vec![FakeResponse::json(&retained_page(
            &[json!({
                "id": "00000000-0000-0000-0000-0000000000aa",
                "source": "alpha",
                "provider_instance": "alpha.primary",
                "source_id": "thread",
                "title": "synthetic",
                "participants": [],
                "last_message_at": "2026-12-22T00:00:00Z",
                "unread_count": null,
                "metadata": {}
            })],
            10,
            None,
        ))],
        vec![FakeResponse::json(&retained_page(
            &[
                serde_json::from_str(&message(
                    "00000000-0000-0000-0000-0000000000c1",
                    "missed inbound",
                    "2026-12-22T00:00:01Z",
                ))
                .expect("missed message JSON"),
                serde_json::from_str(&message(
                    "00000000-0000-0000-0000-0000000000c0",
                    "prior receipt",
                    "2026-12-22T00:00:00Z",
                ))
                .expect("prior message JSON"),
            ],
            10,
            None,
        ))],
    )
    .await;
    let (action_url, mut actions) = action_collector().await;
    {
        let config_text = handler_config(&fake.url(), &action_url, None)
            .replace("__STATE__", &state_path.to_string_lossy());
        let parsed = rite_server::load_config(&config_text).expect("synthetic config parses");
        let mut state = configured_state("synthetic-webhook-secret", parsed).expect("state builds");
        initialize_iris_receipts(&mut state).expect("receipt store initializes");
        let receipts = state.iris_receipts.clone().expect("receipt store");
        let event = rite_core::RiteEvent {
            source: "iris".into(),
            event_type: "text".into(),
            action: None,
            timestamp: chrono::DateTime::from_timestamp_millis(1).expect("timestamp"),
            severity: rite_core::Severity::Info,
            title: "prior".into(),
            body: Some("prior receipt".into()),
            metadata: std::collections::BTreeMap::new(),
        };
        let plan = handler_plan(state.handlers.as_slice(), &event).expect("handler plan");
        assert_eq!(
            receipts
                .commit_message(
                    "00000000-0000-0000-0000-0000000000c0",
                    None,
                    Some("old.1"),
                    &event,
                    &plan
                )
                .expect("seed receipt"),
            CommitOutcome::Accepted
        );
        receipts
            .mark_handled("00000000-0000-0000-0000-0000000000c0", "dispatched")
            .expect("seed handled");
        receipts.commit_baseline(&[], 1).expect("seed baseline");
        start_iris_subscription(&state);

        let first = timeout(Duration::from_secs(15), actions.recv())
            .await
            .expect("recovered action arrives")
            .expect("recovered action payload");
        let second = timeout(Duration::from_secs(10), actions.recv())
            .await
            .expect("live action arrives")
            .expect("live action payload");
        let mut bodies = [first["body"].clone(), second["body"].clone()];
        bodies.sort_by_key(|body| body.as_str().unwrap_or_default().to_owned());
        assert_eq!(
            bodies,
            [
                Value::String("live after recovery".into()),
                Value::String("missed inbound".into())
            ]
        );
        assert!(receipts.degraded().is_none(), "degraded state clears");
        let requests = fake.requests();
        assert!(
            requests
                .iter()
                .any(|request| request.contains("cursor=old.1")),
            "first attempt must present the persisted cursor: {requests:?}"
        );
        assert!(
            requests
                .iter()
                .filter(|request| request.starts_with("GET /v1/events"))
                .any(|request| !request.contains("cursor=")),
            "recovery must reconnect without a stale cursor: {requests:?}"
        );
    }
    std::fs::remove_dir_all(directory).expect("synthetic directory removed");
}

#[tokio::test]
async fn pending_receipts_replay_after_restart_and_become_handled() {
    let directory = temporary_directory();
    let state_path = directory.join("receipts.json");
    let pending_event = json!({
        "source": "iris",
        "event_type": "text",
        "action": null,
        "timestamp": "2026-12-22T00:00:00Z",
        "severity": "info",
        "title": "Pending",
        "body": "pending work",
        "metadata": { "message": { "id": "00000000-0000-0000-0000-0000000000d1" } }
    });
    let fake = FakeIris::start(
        vec![FakeResponse::sse(&[&ready_frame(1)])],
        vec![FakeResponse::json(&retained_page(&[], 1, None))],
        Vec::new(),
    )
    .await;
    let (action_url, mut actions) = action_collector().await;
    {
        let config_text = handler_config(&fake.url(), &action_url, None)
            .replace("__STATE__", &state_path.to_string_lossy());
        let parsed = rite_server::load_config(&config_text).expect("synthetic config parses");
        let mut state = configured_state("synthetic-webhook-secret", parsed).expect("state builds");
        initialize_iris_receipts(&mut state).expect("receipt store initializes");
        let receipts = state.iris_receipts.clone().expect("receipt store");
        receipts
            .commit_baseline(
                &[BaselineRecord {
                    message_id: "00000000-0000-0000-0000-0000000000d0".into(),
                    thread_id: None,
                }],
                1,
            )
            .expect("baseline seeds");
        let event: rite_core::RiteEvent =
            serde_json::from_value(pending_event).expect("pending event parses");
        let plan = handler_plan(state.handlers.as_slice(), &event).expect("handler plan");
        receipts
            .commit_message(
                "00000000-0000-0000-0000-0000000000d1",
                None,
                Some("inc.30"),
                &event,
                &plan,
            )
            .expect("pending receipt commits");
        drop(receipts);
        drop(state);

        let config_text = handler_config(&fake.url(), &action_url, None)
            .replace("__STATE__", &state_path.to_string_lossy());
        let parsed = rite_server::load_config(&config_text).expect("synthetic config parses");
        let mut restarted =
            configured_state("synthetic-webhook-secret", parsed).expect("state builds");
        initialize_iris_receipts(&mut restarted).expect("receipt store reopens");
        let receipts = restarted.iris_receipts.clone().expect("receipt store");
        start_iris_subscription(&restarted);

        let action = timeout(Duration::from_secs(10), actions.recv())
            .await
            .expect("pending action replays")
            .expect("pending action payload");
        assert_eq!(action["body"], "pending work");
        sleep(Duration::from_millis(600)).await;
        assert!(receipts.pending().is_empty(), "receipt becomes handled");
        assert_eq!(receipts.len(), 2);
    }
    std::fs::remove_dir_all(directory).expect("synthetic directory removed");
}

#[tokio::test]
async fn changed_handler_configuration_blocks_pending_replay_until_explicit_resolution() {
    let directory = temporary_directory();
    let state_path = directory.join("receipts.json");
    let pending_event = json!({
        "source": "iris",
        "event_type": "text",
        "action": null,
        "timestamp": "2026-12-22T00:00:00Z",
        "severity": "info",
        "title": "Pending",
        "body": "pinned work",
        "metadata": { "message": { "id": "00000000-0000-0000-0000-0000000000e1" } }
    });
    let fake = FakeIris::start(
        vec![FakeResponse::sse(&[&ready_frame(1)])],
        vec![FakeResponse::json(&retained_page(&[], 1, None))],
        Vec::new(),
    )
    .await;
    let (pinned_action_url, mut pinned_actions) = action_collector().await;
    let (changed_action_url, mut changed_actions) = action_collector().await;
    {
        let config_text = handler_config(&fake.url(), &pinned_action_url, None)
            .replace("__STATE__", &state_path.to_string_lossy());
        let parsed = rite_server::load_config(&config_text).expect("synthetic config parses");
        let mut state = configured_state("synthetic-webhook-secret", parsed).expect("state builds");
        initialize_iris_receipts(&mut state).expect("receipt store initializes");
        let receipts = state.iris_receipts.clone().expect("receipt store");
        receipts
            .commit_baseline(
                &[BaselineRecord {
                    message_id: "00000000-0000-0000-0000-0000000000e0".into(),
                    thread_id: None,
                }],
                1,
            )
            .expect("baseline seeds");
        let event: rite_core::RiteEvent =
            serde_json::from_value(pending_event).expect("pending event parses");
        let plan = handler_plan(state.handlers.as_slice(), &event).expect("handler plan");
        receipts
            .commit_message(
                "00000000-0000-0000-0000-0000000000e1",
                None,
                Some("inc.31"),
                &event,
                &plan,
            )
            .expect("pending receipt commits");
        drop(receipts);
        drop(state);

        let config_text = handler_config(&fake.url(), &changed_action_url, None)
            .replace("__STATE__", &state_path.to_string_lossy());
        let parsed = rite_server::load_config(&config_text).expect("synthetic config parses");
        let mut restarted =
            configured_state("synthetic-webhook-secret", parsed).expect("state builds");
        initialize_iris_receipts(&mut restarted).expect("receipt store reopens");
        let receipts = restarted.iris_receipts.clone().expect("receipt store");
        start_iris_subscription(&restarted);

        sleep(Duration::from_millis(1200)).await;
        assert!(
            pinned_actions.try_recv().is_err(),
            "the pinned destination must not receive a replayed action"
        );
        assert!(
            changed_actions.try_recv().is_err(),
            "changed handler configuration must never receive a replayed action"
        );
        assert_eq!(receipts.pending().len(), 1, "receipt stays pending");
        assert_eq!(receipts.checkpoint().as_deref(), Some("inc.31"));
        let reason = receipts
            .blocked_reason("00000000-0000-0000-0000-0000000000e1")
            .expect("blocked reason persists");
        assert!(
            reason.contains("handler configuration changed"),
            "visible blocked reason: {reason}"
        );
    }
    std::fs::remove_dir_all(directory).expect("synthetic directory removed");
}

#[tokio::test]
async fn subscription_identity_change_fails_closed_until_explicit_reset() {
    let directory = temporary_directory();
    let state_path = directory.join("receipts.json");
    let config = receipt_config(state_path.clone());
    let store = ReceiptStore::open(&config, "iris:http://127.0.0.1:1").expect("store opens");
    drop(store);
    assert!(ReceiptStore::open(&config, "iris:http://127.0.0.1:2").is_err());
    std::fs::remove_dir_all(directory).expect("synthetic directory removed");
}

#[tokio::test]
async fn corrupt_state_fails_closed_at_server_initialization() {
    let directory = temporary_directory();
    let state_path = directory.join("receipts.json");
    std::fs::write(&state_path, b"{not json").expect("corrupt state writes");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state_path, std::fs::Permissions::from_mode(0o600))
            .expect("state mode");
    }
    let fake = FakeIris::start(Vec::new(), Vec::new(), Vec::new()).await;
    let config_text = handler_config(&fake.url(), "http://127.0.0.1:1/action", None)
        .replace("__STATE__", &state_path.to_string_lossy());
    let parsed = rite_server::load_config(&config_text).expect("synthetic config parses");
    let mut state = configured_state("synthetic-webhook-secret", parsed).expect("state builds");
    assert!(initialize_iris_receipts(&mut state).is_err());
    std::fs::remove_dir_all(directory).expect("synthetic directory removed");
}
