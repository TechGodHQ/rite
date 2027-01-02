#![allow(clippy::doc_markdown)]
//! Deterministic durable BotSitter subscription acceptance.
//!
//! A scripted loopback server stands in for BotSitter's generated `/changes`,
//! `/messages`, `/tasks` and `/questions` reads. The real subscription,
//! receipt and per-handler delivery runtime is driven through
//! `start_botsitter_subscription_tasks`, so baseline, checkpoint resumption,
//! restart deduplication, author filtering and secret-free state are exercised
//! end to end.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rite_server::{
    AppState, configured_state, initialize_botsitter_receipts, load_config,
    start_botsitter_subscription_tasks,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tower::ServiceExt;

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_directory() -> PathBuf {
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let path =
        std::env::temp_dir().join(format!("rite-botsitter-{}-{sequence}", std::process::id()));
    std::fs::create_dir_all(&path).expect("temporary directory creates");
    path
}

#[derive(Default)]
struct FixtureState {
    messages: Vec<Value>,
    tasks: Vec<Value>,
    questions: Vec<Value>,
    changes: Vec<Value>,
    head: u64,
    authorizations: Vec<String>,
}

type SharedState = Arc<Mutex<FixtureState>>;

fn router(state: SharedState) -> Router {
    Router::new()
        .route("/changes/head", get(changes_head))
        .route("/changes", get(changes_list))
        .route("/messages", get(messages))
        .route("/tasks/{task_id}", get(task_get))
        .route("/tasks/{task_id}/questions", get(question_list))
        .with_state(state)
}

#[derive(Deserialize)]
struct ChangesQuery {
    #[serde(default)]
    after_cursor: Option<u64>,
    #[serde(default)]
    topic_id: Option<String>,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    author_kind: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct MessagesQuery {
    #[serde(default)]
    topic_id: Option<String>,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    before: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

fn record_authorization(state: &SharedState, headers: &HeaderMap) {
    if let Some(value) = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    {
        state
            .lock()
            .expect("fixture state")
            .authorizations
            .push(value.to_owned());
    }
}

async fn changes_head(State(state): State<SharedState>, headers: HeaderMap) -> Json<Value> {
    record_authorization(&state, &headers);
    let head = state.lock().expect("fixture state").head;
    Json(json!({"cursor": head}))
}

async fn changes_list(
    State(state): State<SharedState>,
    headers: HeaderMap,
    Query(query): Query<ChangesQuery>,
) -> Json<Value> {
    record_authorization(&state, &headers);
    let state = state.lock().expect("fixture state");
    let after = query.after_cursor.unwrap_or(0);
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let mut examined: Vec<&Value> = state
        .changes
        .iter()
        .filter(|change| {
            change["cursor"]
                .as_u64()
                .is_some_and(|cursor| cursor > after)
        })
        .collect();
    examined.sort_by_key(|change| change["cursor"].as_u64().unwrap_or_default());
    examined.truncate(limit);
    let next_cursor = examined
        .last()
        .and_then(|change| change["cursor"].as_u64())
        .unwrap_or(after);
    let matching = examined
        .into_iter()
        .filter(|change| {
            query
                .topic_id
                .as_deref()
                .is_none_or(|topic| change["topic_id"] == json!(topic))
                && query
                    .task_id
                    .as_deref()
                    .is_none_or(|task| change["task_id"] == json!(task))
                && query
                    .author_kind
                    .as_deref()
                    .is_none_or(|kind| change["author_kind"] == json!(kind))
        })
        .cloned()
        .collect::<Vec<_>>();
    Json(json!({
        "changes": matching,
        "next_cursor": next_cursor,
        "head_cursor": state.head,
    }))
}

async fn messages(
    State(state): State<SharedState>,
    headers: HeaderMap,
    Query(query): Query<MessagesQuery>,
) -> Json<Value> {
    record_authorization(&state, &headers);
    let state = state.lock().expect("fixture state");
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let mut selected: Vec<Value> = state
        .messages
        .iter()
        .filter(|message| {
            if let Some(task_id) = query.task_id.as_deref() {
                message["task_id"] == json!(task_id)
            } else if let Some(topic_id) = query.topic_id.as_deref() {
                message["task_id"].is_null() && message["topic_id"] == json!(topic_id)
            } else {
                false
            }
        })
        .cloned()
        .collect();
    selected.sort_by(|left, right| {
        (left["created_at"].as_str(), left["id"].as_str())
            .cmp(&(right["created_at"].as_str(), right["id"].as_str()))
    });
    // `before` names the page immediately older, exactly as the contract's
    // opaque message cursor does. The fixture uses the boundary message id.
    if let Some(cursor) = query.before.as_deref() {
        let position = selected
            .iter()
            .position(|message| message["id"] == json!(cursor))
            .unwrap_or(0);
        selected.truncate(position);
    }
    let next_cursor = if selected.len() > limit {
        let page_start = selected.len() - limit;
        let next = selected[page_start]["id"].as_str().map(str::to_owned);
        selected = selected.split_off(page_start);
        next
    } else {
        None
    };
    Json(json!({"messages": selected, "next_cursor": next_cursor}))
}

async fn task_get(
    State(state): State<SharedState>,
    headers: HeaderMap,
    AxumPath(task_id): AxumPath<String>,
) -> Response {
    record_authorization(&state, &headers);
    let state = state.lock().expect("fixture state");
    match state.tasks.iter().find(|task| task["id"] == json!(task_id)) {
        Some(task) => Json(task.clone()).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": {"code": "not_found", "message": "task missing"}})),
        )
            .into_response(),
    }
}

async fn question_list(
    State(state): State<SharedState>,
    headers: HeaderMap,
    AxumPath(task_id): AxumPath<String>,
) -> Json<Value> {
    record_authorization(&state, &headers);
    let state = state.lock().expect("fixture state");
    let questions = state
        .questions
        .iter()
        .filter(|question| question["task_id"] == json!(task_id))
        .cloned()
        .collect::<Vec<_>>();
    Json(json!({"questions": questions}))
}

struct Fixture {
    address: SocketAddr,
    state: SharedState,
    shutdown: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<()>>,
}

impl Fixture {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fixture listener binds");
        let address = listener.local_addr().expect("fixture address");
        let state = Arc::new(Mutex::new(FixtureState::default()));
        let (shutdown, receiver) = oneshot::channel();
        let app = router(Arc::clone(&state));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = receiver.await;
                })
                .await;
        });
        Self {
            address,
            state,
            shutdown: Some(shutdown),
            server: Some(server),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    async fn restart(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(server) = self.server.take() {
            let _ = timeout(Duration::from_secs(2), server).await;
        }
        let mut last_error = None;
        for _attempt in 0..40 {
            match TcpListener::bind(self.address).await {
                Ok(listener) => {
                    let (shutdown, receiver) = oneshot::channel();
                    let app = router(Arc::clone(&self.state));
                    self.server = Some(tokio::spawn(async move {
                        let _ = axum::serve(listener, app)
                            .with_graceful_shutdown(async {
                                let _ = receiver.await;
                            })
                            .await;
                    }));
                    self.shutdown = Some(shutdown);
                    return;
                }
                Err(error) => {
                    last_error = Some(error);
                    sleep(Duration::from_millis(50)).await;
                }
            }
        }
        panic!("fixture could not rebind: {last_error:?}");
    }

    fn authorizations(&self) -> Vec<String> {
        self.state
            .lock()
            .expect("fixture state")
            .authorizations
            .clone()
    }

    fn post_message(
        &self,
        topic_id: &str,
        author_id: &str,
        author_kind: &str,
        body: &str,
        occurred_at: &str,
    ) {
        let mut state = self.state.lock().expect("fixture state");
        let id = format!("00000000-0000-0000-0000-{:012}", state.messages.len() + 1);
        let message = json!({
            "id": id,
            "topic_id": topic_id,
            "task_id": null,
            "author": {"id": author_id, "name": "Fixture Author", "kind": author_kind},
            "body": body,
            "created_at": occurred_at
        });
        state.messages.push(message);
        state.head += 1;
        let message_cursor = state.head;
        state.changes.push(json!({
            "cursor": message_cursor,
            "entity_type": "message",
            "action": "created",
            "entity_id": id,
            "topic_id": topic_id,
            "task_id": null,
            "author_kind": author_kind,
            "occurred_at": occurred_at
        }));
        state.head += 1;
        let topic_cursor = state.head;
        state.changes.push(json!({
            "cursor": topic_cursor,
            "entity_type": "topic",
            "action": "updated",
            "entity_id": topic_id,
            "topic_id": topic_id,
            "task_id": null,
            "author_kind": null,
            "occurred_at": occurred_at
        }));
    }
}

async fn start_receiver() -> (String, Arc<Mutex<Vec<Value>>>, JoinHandle<()>) {
    let received = Arc::new(Mutex::new(Vec::new()));
    let state = Arc::clone(&received);
    let app = Router::new()
        .route(
            "/hook",
            post(
                |State(state): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                    state.lock().expect("received").push(body);
                    "ok"
                },
            ),
        )
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("receiver binds");
    let address = listener.local_addr().expect("receiver address");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{address}/hook"), received, task)
}

fn config_text(fixture_url: &str, action_url: &str, state_path: &Path, key: &str) -> String {
    format!(
        r#"
[sources.botsitter]
enabled = true
base_url = "{fixture_url}"
api_key = "{key}"

[sources.botsitter.receipt_state]
path = "{state_path}"
max_receipts = 4096

[[rites]]
name = "botsitter-person-message"
source = "botsitter"
match = {{ event_type = "message", author_kind = "person" }}
action = {{ type = "http_post", url = "{action_url}" }}
"#,
        state_path = state_path.display()
    )
}

fn checkpoint(path: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(path).ok()?;
    let value: Value = serde_json::from_str(&raw).ok()?;
    value
        .get("checkpoint")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

async fn wait_for_checkpoint(path: &Path, expected: &str, wait: Duration) {
    timeout(wait, async {
        loop {
            if checkpoint(path).as_deref() == Some(expected) {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "checkpoint did not reach {expected}; current {:?}",
            checkpoint(path)
        )
    });
}

async fn wait_for_count(received: &Arc<Mutex<Vec<Value>>>, expected: usize, wait: Duration) {
    timeout(wait, async {
        loop {
            if received.lock().expect("received").len() == expected {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "receiver did not reach {expected} posts; current {}",
            received.lock().expect("received").len()
        )
    });
}

fn state_for(config_text: &str) -> AppState {
    let config = load_config(config_text).expect("synthetic config parses");
    configured_state("synthetic-webhook-secret", config).expect("state builds")
}

async fn initialize_with_retry(state: &mut AppState) {
    for _attempt in 0..40 {
        match initialize_botsitter_receipts(state) {
            Ok(()) => return,
            Err(error) if error.contains("locked") => {
                sleep(Duration::from_millis(50)).await;
            }
            Err(error) => panic!("BotSitter receipt state initializes: {error}"),
        }
    }
    panic!("BotSitter receipt state remained locked");
}

async fn status_body(state: AppState) -> Value {
    let response = rite_server::app(state)
        .oneshot(
            Request::builder()
                .uri("/status")
                .body(Body::empty())
                .expect("status request"),
        )
        .await
        .expect("status response");
    let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
        .await
        .expect("status body");
    serde_json::from_slice(&bytes).expect("status JSON")
}

#[tokio::test]
async fn person_message_is_delivered_once_and_restart_repeats_nothing() {
    let directory = temporary_directory();
    let receipts_path = directory.join("botsitter-receipts.json");
    let (action_url, received, receiver_task) = start_receiver().await;
    let mut fixture = Fixture::start().await;
    let key = "synthetic-botsitter-marker";
    let config_text = config_text(&fixture.url(), &action_url, &receipts_path, key);
    let topic_id = "00000000-0000-0000-0000-000000000001";
    let person_id = "00000000-0000-0000-0000-0000000000aa";
    let agent_id = "00000000-0000-0000-0000-0000000000bb";

    let mut state = state_for(&config_text);
    initialize_with_retry(&mut state).await;
    let tasks = start_botsitter_subscription_tasks(&state);
    // First start records a baseline at the current head without replaying history.
    wait_for_checkpoint(&receipts_path, "0", Duration::from_secs(10)).await;

    fixture.post_message(
        topic_id,
        person_id,
        "person",
        "hello from a person",
        "2027-01-02T00:00:01Z",
    );
    wait_for_count(&received, 1, Duration::from_secs(10)).await;
    wait_for_checkpoint(&receipts_path, "2", Duration::from_secs(10)).await;
    let delivered = received.lock().expect("received")[0].clone();
    assert_eq!(delivered["event_type"], json!("message"));
    assert_eq!(delivered["metadata"]["author_kind"], json!("person"));
    assert_eq!(delivered["metadata"]["author_id"], json!(person_id));

    let status = status_body(state.clone()).await;
    assert_eq!(status["durable_deliveries"], json!(true));
    assert!(
        !status.to_string().contains(key),
        "status must not contain the BotSitter key"
    );
    let state_file = std::fs::read_to_string(&receipts_path).expect("receipt state reads");
    assert!(
        !state_file.contains(key),
        "receipt state must not contain the BotSitter key"
    );
    let authorizations = fixture.authorizations();
    assert!(
        !authorizations.is_empty(),
        "fixture saw authenticated reads"
    );
    assert!(
        authorizations
            .iter()
            .all(|value| value == &format!("Bearer {key}")),
        "every BotSitter read carries only the configured key"
    );

    for task in tasks {
        task.abort();
    }
    drop(state);
    sleep(Duration::from_millis(300)).await;

    // Restart both sides: the change stream continues at the durable checkpoint
    // and an agent-authored message must not reach a person-only handler.
    fixture.restart().await;
    fixture.post_message(
        topic_id,
        agent_id,
        "agent",
        "agent reply",
        "2027-01-02T00:00:03Z",
    );
    let mut state = state_for(&config_text);
    initialize_with_retry(&mut state).await;
    let tasks = start_botsitter_subscription_tasks(&state);
    wait_for_checkpoint(&receipts_path, "4", Duration::from_secs(10)).await;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        received.lock().expect("received").len(),
        1,
        "agent-authored message is never delivered to the person handler"
    );

    fixture.post_message(
        topic_id,
        person_id,
        "person",
        "second person message",
        "2027-01-02T00:00:05Z",
    );
    wait_for_count(&received, 2, Duration::from_secs(10)).await;
    wait_for_checkpoint(&receipts_path, "6", Duration::from_secs(10)).await;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        received.lock().expect("received").len(),
        2,
        "resumed stream neither loses nor repeats accepted deliveries"
    );

    for task in tasks {
        task.abort();
    }
    receiver_task.abort();
}

#[tokio::test]
async fn older_message_is_resolved_beyond_the_newest_message_page() {
    let directory = temporary_directory();
    let receipts_path = directory.join("botsitter-receipts.json");
    let (action_url, received, receiver_task) = start_receiver().await;
    let fixture = Fixture::start().await;
    let key = "synthetic-botsitter-marker";
    let config_text = config_text(&fixture.url(), &action_url, &receipts_path, key);
    let topic_id = "00000000-0000-0000-0000-000000000001";
    let person_id = "00000000-0000-0000-0000-0000000000aa";
    let agent_id = "00000000-0000-0000-0000-0000000000bb";

    let mut state = state_for(&config_text);
    initialize_with_retry(&mut state).await;
    let tasks = start_botsitter_subscription_tasks(&state);
    wait_for_checkpoint(&receipts_path, "0", Duration::from_secs(10)).await;
    for task in tasks {
        task.abort();
    }
    drop(state);
    sleep(Duration::from_millis(300)).await;

    // One person message, then more than the 200-message page limit of newer
    // agent messages in the same topic thread, before the stream is resumed.
    fixture.post_message(
        topic_id,
        person_id,
        "person",
        "older person message",
        "2027-01-02T00:00:00Z",
    );
    for index in 1..=250 {
        let occurred_at = format!(
            "2027-01-02T{:02}:{:02}:{:02}Z",
            index / 3600,
            (index / 60) % 60,
            index % 60
        );
        fixture.post_message(
            topic_id,
            agent_id,
            "agent",
            &format!("agent follow-up {index}"),
            &occurred_at,
        );
    }

    let mut state = state_for(&config_text);
    initialize_with_retry(&mut state).await;
    let tasks = start_botsitter_subscription_tasks(&state);
    // The first replayed change is older than the newest page; resolving it
    // must follow next_cursor and still deliver exactly the person message.
    wait_for_count(&received, 1, Duration::from_secs(60)).await;
    let delivered = received.lock().expect("received")[0].clone();
    assert_eq!(delivered["event_type"], json!("message"));
    assert_eq!(delivered["metadata"]["author_id"], json!(person_id));
    assert_eq!(delivered["metadata"]["author_kind"], json!("person"));
    wait_for_checkpoint(&receipts_path, "502", Duration::from_secs(60)).await;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        received.lock().expect("received").len(),
        1,
        "agent-authored follow-ups are never delivered to the person handler"
    );

    for task in tasks {
        task.abort();
    }
    receiver_task.abort();
}
