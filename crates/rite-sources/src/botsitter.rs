#![allow(clippy::doc_markdown)]
//! BotSitter change-stream subscription source.
//!
//! BotSitter never wakes anyone; it publishes an ordered change stream and the
//! consumer decides who hears about it (BotSitter Law 6). This adapter follows
//! `GET /changes` from the merged BotSitter contract (`docs/contract.md`,
//! BOTSITTER-2 merge `9ab7c538`) and normalizes at most one Rite event per
//! deliverable change. Topic and folder change records carry no deliverable
//! event; they only advance the durable position.
//!
//! Mapping is derived only from the contract:
//! - `message_created` → `message`, author read from the message object;
//! - `question_created` / open `question_updated` → `question`;
//! - `question_updated` whose re-read question is `answered` → `answer`;
//! - `task_created` → `task`;
//! - `task_updated` whose re-read status differs from the value this source
//!   last recorded for that task → `status`.
//!
//! The source never invents an author id: when a referenced object cannot be
//! read the change fails closed and the stream reconnects without advancing
//! its durable position.

use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, Utc};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use rite_core::{Result, RiteError, RiteEvent, Severity, SourceMetadata};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};

const METADATA: SourceMetadata = SourceMetadata {
    id: "botsitter",
    name: "BotSitter",
    capabilities: &["changes", "polling", "reconnect"],
};

/// Maximum changes requested per page; the contract allows 1–500.
const PAGE_LIMIT: u32 = 500;
/// Maximum messages/questions requested when resolving one change.
const ENTITY_PAGE_LIMIT: u32 = 200;
/// Idle poll interval once the stream is caught up.
const POLL_INTERVAL: Duration = Duration::from_secs(1);
/// Capped reconnect backoff ceiling.
const MAX_BACKOFF: Duration = Duration::from_mins(1);

/// One delivered BotSitter change normalized into a Rite event.
#[derive(Debug, Clone)]
pub struct BotSitterDelivery {
    /// Normalized Rite event.
    pub event: RiteEvent,
    /// Stable change identity used for receipt deduplication.
    pub change_id: String,
    /// Cursor this change advanced past.
    pub cursor: u64,
    /// Task id carried by the change record, when present.
    pub task_id: Option<String>,
}

/// Control records carried on the BotSitter subscription stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BotSitterControl {
    /// The persisted cursor was rejected; a visible degraded state is required.
    Degraded {
        /// Stable machine-readable reason.
        reason: String,
    },
}

/// Ordered durable-mode stream item.
#[derive(Debug, Clone)]
pub enum BotSitterStreamItem {
    /// One deliverable change with its cursor.
    Delivery(BotSitterDelivery),
    /// A position with no deliverable event; only the checkpoint advances.
    Skipped {
        /// Cursor to record once every earlier delivery is durably committed.
        cursor: u64,
    },
    /// One control record.
    Control(BotSitterControl),
}

/// One record in BotSitter's ordered change stream (§2.8).
#[derive(Debug, Clone, Deserialize)]
pub struct ChangeRecord {
    /// Monotonic change cursor.
    pub cursor: u64,
    /// `topic` | `folder` | `task` | `message` | `question`.
    pub entity_type: String,
    /// `created` | `updated` | `deleted`.
    pub action: String,
    /// The changed entity id.
    pub entity_id: String,
    /// Affected topic when there is one.
    #[serde(default)]
    pub topic_id: Option<String>,
    /// Affected task when there is one.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Author kind of the write that caused the change, when it carries one.
    #[serde(default)]
    pub author_kind: Option<String>,
    /// When the change was recorded.
    pub occurred_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct ChangePage {
    /// Changes returned in ascending cursor order.
    #[serde(default)]
    pub changes: Vec<ChangeRecord>,
    /// Cursor of the last change examined; pass as `after_cursor` next time.
    pub next_cursor: u64,
    /// Latest allocated cursor at read time.
    pub head_cursor: u64,
}

#[derive(Debug, Deserialize)]
struct ChangeHead {
    cursor: u64,
}

/// Why one stream connection attempt ended.
#[derive(Debug)]
enum StreamError {
    /// BotSitter rejected the cursor as unknown; reload from a snapshot.
    CursorRejected(String),
    /// Any transport, protocol or mapping failure.
    Transport(String),
}

/// A long-lived subscription to BotSitter's ordered change stream.
#[derive(Debug, Clone)]
pub struct BotSitterSource {
    base_url: String,
    client: reqwest::Client,
}

impl BotSitterSource {
    /// Creates a BotSitter source for an HTTP base URL and optional bearer key.
    pub fn new(base_url: impl AsRef<str>, api_key: Option<&str>) -> Result<Self> {
        let base_url = base_url.as_ref().trim().trim_end_matches('/');
        let parsed = reqwest::Url::parse(base_url)
            .map_err(|error| RiteError::Config(format!("invalid BotSitter base URL: {error}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(RiteError::Config(
                "BotSitter base URL must use http or https".into(),
            ));
        }

        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(key) = api_key {
            let mut value = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| {
                RiteError::Config("BotSitter API key contains invalid header characters".into())
            })?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .build()
            .map_err(|error| {
                RiteError::Config(format!("failed to configure BotSitter client: {error}"))
            })?;

        Ok(Self {
            base_url: base_url.into(),
            client,
        })
    }

    /// Static source description.
    #[must_use]
    pub const fn metadata(&self) -> &'static SourceMetadata {
        &METADATA
    }

    /// Stable subscription identity persisted with durable receipts.
    #[must_use]
    pub fn subscription_identity(&self) -> String {
        format!("botsitter:{}", self.base_url)
    }

    async fn fetch_json(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> std::result::Result<Value, StreamError> {
        let response = self
            .client
            .get(format!("{}{path}", self.base_url))
            .query(query)
            .send()
            .await
            .map_err(|error| {
                StreamError::Transport(format!("BotSitter request failed: {error}"))
            })?;
        let status = response.status();
        if status == reqwest::StatusCode::CONFLICT {
            let body = response.text().await.unwrap_or_default();
            let reason = serde_json::from_str::<Value>(&body)
                .ok()
                .and_then(|value| {
                    value
                        .pointer("/error/code")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| "unknown_cursor".to_owned());
            return Err(StreamError::CursorRejected(reason));
        }
        if !status.is_success() {
            return Err(StreamError::Transport(format!(
                "BotSitter request returned {status}"
            )));
        }
        response
            .json::<Value>()
            .await
            .map_err(|error| StreamError::Transport(format!("invalid BotSitter JSON: {error}")))
    }

    async fn fetch_head(&self) -> std::result::Result<u64, StreamError> {
        let value = self.fetch_json("/changes/head", &[]).await?;
        serde_json::from_value::<ChangeHead>(value)
            .map(|head| head.cursor)
            .map_err(|error| StreamError::Transport(format!("invalid BotSitter head: {error}")))
    }

    async fn fetch_changes(
        &self,
        after_cursor: u64,
        limit: u32,
    ) -> std::result::Result<ChangePage, StreamError> {
        let query = [
            ("after_cursor", after_cursor.to_string()),
            ("limit", limit.to_string()),
        ];
        let value = self.fetch_json("/changes", &query).await?;
        serde_json::from_value(value)
            .map_err(|error| StreamError::Transport(format!("invalid BotSitter changes: {error}")))
    }

    /// Reads the current head cursor; `0` when the service has no changes.
    pub async fn head_cursor(&self) -> Result<u64> {
        self.fetch_head()
            .await
            .map_err(|error| RiteError::Action(format!("BotSitter head read failed: {error:?}")))
    }

    /// Reads one change page after `after_cursor`.
    pub async fn changes_page(&self, after_cursor: u64, limit: u32) -> Result<ChangePage> {
        self.fetch_changes(after_cursor, limit)
            .await
            .map_err(|error| RiteError::Action(format!("BotSitter changes read failed: {error:?}")))
    }

    async fn fetch_entity(&self, change: &ChangeRecord) -> Result<Option<Value>> {
        match change.entity_type.as_str() {
            "message" if change.action == "created" => {
                let (key, value) = if let Some(task_id) = &change.task_id {
                    ("task_id", task_id)
                } else if let Some(topic_id) = &change.topic_id {
                    ("topic_id", topic_id)
                } else {
                    return Err(RiteError::Parse(
                        "BotSitter message change carries neither topic_id nor task_id".into(),
                    ));
                };
                // `message_list` returns the newest page first, so the change's
                // message can sit on an older page after a busy thread. Follow
                // `next_cursor` through `before` until the id is found; a
                // closed cursor chain fails the change closed.
                let mut before: Option<String> = None;
                loop {
                    let mut query = vec![
                        (key, value.clone()),
                        ("limit", ENTITY_PAGE_LIMIT.to_string()),
                    ];
                    if let Some(cursor) = &before {
                        query.push(("before", cursor.clone()));
                    }
                    let page = self
                        .fetch_json("/messages", &query)
                        .await
                        .map_err(|error| {
                            RiteError::Action(format!("BotSitter message read failed: {error:?}"))
                        })?;
                    let messages =
                        page.get("messages")
                            .and_then(Value::as_array)
                            .ok_or_else(|| {
                                RiteError::Parse("BotSitter message page has no messages".into())
                            })?;
                    if let Some(message) = messages.iter().find(|message| {
                        message.get("id").and_then(Value::as_str) == Some(change.entity_id.as_str())
                    }) {
                        return Ok(Some(message.clone()));
                    }
                    match page.get("next_cursor").and_then(Value::as_str) {
                        Some(cursor) if before.as_deref() != Some(cursor) => {
                            before = Some(cursor.to_owned());
                        }
                        Some(_) => {
                            return Err(RiteError::Parse(format!(
                                "BotSitter message paging did not advance while resolving {}",
                                change.entity_id
                            )));
                        }
                        None => {
                            return Err(RiteError::Parse(format!(
                                "BotSitter message {} is missing from its thread",
                                change.entity_id
                            )));
                        }
                    }
                }
            }
            "question" if matches!(change.action.as_str(), "created" | "updated") => {
                let task_id = change.task_id.as_deref().ok_or_else(|| {
                    RiteError::Parse("BotSitter question change carries no task_id".into())
                })?;
                let path = format!("/tasks/{task_id}/questions");
                let page = self.fetch_json(&path, &[]).await.map_err(|error| {
                    RiteError::Action(format!("BotSitter question read failed: {error:?}"))
                })?;
                let questions =
                    page.get("questions")
                        .and_then(Value::as_array)
                        .ok_or_else(|| {
                            RiteError::Parse("BotSitter question list has no questions".into())
                        })?;
                questions
                    .iter()
                    .find(|question| {
                        question.get("id").and_then(Value::as_str)
                            == Some(change.entity_id.as_str())
                    })
                    .cloned()
                    .map(Some)
                    .ok_or_else(|| {
                        RiteError::Parse(format!(
                            "BotSitter question {} is missing from its task",
                            change.entity_id
                        ))
                    })
            }
            "task" if matches!(change.action.as_str(), "created" | "updated") => {
                let path = format!("/tasks/{}", change.entity_id);
                self.fetch_json(&path, &[])
                    .await
                    .map(Some)
                    .map_err(|error| {
                        RiteError::Action(format!("BotSitter task read failed: {error:?}"))
                    })
            }
            _ => Ok(None),
        }
    }

    /// Runs the change stream forever, delivering normalized changes.
    ///
    /// The resume cursor is read before every connection attempt. A `null`
    /// checkpoint baselines at the current head so enabling the source on an
    /// existing workspace never replays history. A `409 unknown_cursor`
    /// becomes a visible [`BotSitterControl::Degraded`] record and a fresh
    /// baseline at the current head; the durable checkpoint is advanced so the
    /// rejected position is not retried forever.
    pub async fn subscribe_durable(
        self,
        sender: mpsc::Sender<BotSitterStreamItem>,
        resume: watch::Receiver<Option<String>>,
    ) {
        let mut delay = Duration::from_secs(1);
        let mut last_status: BTreeMap<String, String> = BTreeMap::new();
        let mut force_baseline = false;
        loop {
            let checkpoint = resume.borrow().clone();
            let mut start = None;
            if !force_baseline && let Some(raw) = checkpoint.as_deref() {
                if let Ok(cursor) = raw.parse::<u64>() {
                    start = Some(cursor);
                } else {
                    tracing::warn!("BotSitter persisted checkpoint is not a cursor; rebaselining");
                    if sender
                        .send(BotSitterStreamItem::Control(BotSitterControl::Degraded {
                            reason: "invalid_persisted_cursor".into(),
                        }))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
            force_baseline = false;
            match self.follow(&sender, start, &mut last_status).await {
                Ok(()) => return,
                Err(StreamError::CursorRejected(reason)) => {
                    tracing::warn!(%reason, "BotSitter rejected the persisted cursor");
                    if sender
                        .send(BotSitterStreamItem::Control(BotSitterControl::Degraded {
                            reason,
                        }))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    force_baseline = true;
                }
                Err(StreamError::Transport(error)) => {
                    tracing::warn!(%error, "BotSitter stream connection failed; reconnecting");
                }
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(MAX_BACKOFF);
        }
    }

    /// Runs the change stream without a durable receipt store.
    ///
    /// The in-process position still advances so a reconnect neither replays
    /// nor skips changes; only a restart rebaselines at the current head.
    pub async fn subscribe(self, sender: mpsc::Sender<RiteEvent>) {
        let (stream_sender, mut stream_receiver) = mpsc::channel::<BotSitterStreamItem>(64);
        let (resume_sender, resume_receiver) = watch::channel(None);
        let pump = tokio::spawn(async move {
            while let Some(item) = stream_receiver.recv().await {
                match item {
                    BotSitterStreamItem::Delivery(delivery) => {
                        let cursor = delivery.cursor;
                        if sender.send(delivery.event).await.is_err() {
                            return;
                        }
                        resume_sender.send_replace(Some(cursor.to_string()));
                    }
                    BotSitterStreamItem::Skipped { cursor } => {
                        resume_sender.send_replace(Some(cursor.to_string()));
                    }
                    BotSitterStreamItem::Control(_) => {}
                }
            }
        });
        self.subscribe_durable(stream_sender, resume_receiver).await;
        pump.abort();
    }

    async fn follow(
        &self,
        sender: &mpsc::Sender<BotSitterStreamItem>,
        start: Option<u64>,
        last_status: &mut BTreeMap<String, String>,
    ) -> std::result::Result<(), StreamError> {
        let mut after = if let Some(cursor) = start {
            cursor
        } else {
            let head = self.fetch_head().await?;
            if sender
                .send(BotSitterStreamItem::Skipped { cursor: head })
                .await
                .is_err()
            {
                return Ok(());
            }
            head
        };
        loop {
            let page = self.fetch_changes(after, PAGE_LIMIT).await?;
            for change in &page.changes {
                let entity = self
                    .fetch_entity(change)
                    .await
                    .map_err(|error| StreamError::Transport(error.to_string()))?;
                let previous = last_status.get(&change.entity_id).map(String::as_str);
                let event = map_change(change, entity.as_ref(), previous)
                    .map_err(|error| StreamError::Transport(error.to_string()))?;
                if change.entity_type == "task"
                    && let Some(status) = entity
                        .as_ref()
                        .and_then(|task| task.get("status"))
                        .and_then(Value::as_str)
                {
                    last_status.insert(change.entity_id.clone(), status.to_owned());
                }
                let item = match event {
                    Some(event) => BotSitterStreamItem::Delivery(BotSitterDelivery {
                        event,
                        change_id: format!("chg-{}", change.cursor),
                        cursor: change.cursor,
                        task_id: change.task_id.clone(),
                    }),
                    None => BotSitterStreamItem::Skipped {
                        cursor: change.cursor,
                    },
                };
                if sender.send(item).await.is_err() {
                    return Ok(());
                }
                after = change.cursor;
            }
            if page.next_cursor > after {
                after = page.next_cursor;
            }
            if after >= page.head_cursor {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
    }
}

/// Maps one BotSitter change record and its referenced entity to a Rite event.
///
/// `last_recorded_status` is the task status this source last observed for a
/// `task_updated` change; when it is absent the first observation is recorded
/// without emitting a `status` event, so the source never guesses.
pub fn map_change(
    change: &ChangeRecord,
    entity: Option<&Value>,
    last_recorded_status: Option<&str>,
) -> Result<Option<RiteEvent>> {
    let author_kind = normalized_author_kind(change)?;
    match (change.entity_type.as_str(), change.action.as_str()) {
        ("message", "created") => {
            let message = required_entity(change, entity)?;
            let author_id = string_at(message, "/author/id")?;
            let body = string_at(message, "/body")?;
            let mut metadata = base_metadata(change, author_kind);
            metadata.insert("author_id".into(), json!(author_id));
            metadata.insert("task_status".into(), Value::Null);
            Ok(Some(build_event(
                change,
                "message",
                first_line(body),
                Some(body.to_owned()),
                metadata,
            )))
        }
        ("question", "created") => {
            let question = required_entity(change, entity)?;
            Ok(Some(question_event(change, question, author_kind)?))
        }
        ("question", "updated") => {
            let question = required_entity(change, entity)?;
            if string_at(question, "/status")? == "answered" {
                let answer = question.get("answer").ok_or_else(|| {
                    RiteError::Parse("BotSitter answered question has no answer".into())
                })?;
                let author_id = string_at(answer, "/answered_by/id")?;
                let text = answer.get("text").and_then(Value::as_str);
                let title =
                    text.map_or_else(|| "BotSitter question answered".to_owned(), first_line);
                let mut metadata = base_metadata(change, author_kind);
                metadata.insert("author_id".into(), json!(author_id));
                metadata.insert(
                    "question_status".into(),
                    json!(string_at(question, "/status")?),
                );
                metadata.insert("task_status".into(), Value::Null);
                let body = text.map(str::to_owned);
                Ok(Some(build_event(change, "answer", title, body, metadata)))
            } else {
                Ok(Some(question_event(change, question, author_kind)?))
            }
        }
        ("task", "created") => {
            let task = required_entity(change, entity)?;
            let title = string_at(task, "/title")?;
            let mut metadata = base_metadata(change, author_kind);
            metadata.insert("author_id".into(), Value::Null);
            metadata.insert("task_status".into(), json!(string_at(task, "/status")?));
            Ok(Some(build_event(
                change,
                "task",
                title.to_owned(),
                None,
                metadata,
            )))
        }
        ("task", "updated") => {
            let task = required_entity(change, entity)?;
            let status = string_at(task, "/status")?;
            let Some(previous) = last_recorded_status else {
                return Ok(None);
            };
            if previous == status {
                return Ok(None);
            }
            let title = format!("{}: {status}", string_at(task, "/title")?);
            let mut metadata = base_metadata(change, author_kind);
            metadata.insert("author_id".into(), Value::Null);
            metadata.insert("task_status".into(), json!(status));
            Ok(Some(build_event(change, "status", title, None, metadata)))
        }
        _ => Ok(None),
    }
}

fn question_event(
    change: &ChangeRecord,
    question: &Value,
    author_kind: Option<&str>,
) -> Result<RiteEvent> {
    let author_id = string_at(question, "/author/id")?;
    let text = string_at(question, "/text")?;
    let mut metadata = base_metadata(change, author_kind);
    metadata.insert("author_id".into(), json!(author_id));
    metadata.insert(
        "question_status".into(),
        json!(string_at(question, "/status")?),
    );
    metadata.insert("task_status".into(), Value::Null);
    Ok(build_event(
        change,
        "question",
        first_line(text),
        Some(text.to_owned()),
        metadata,
    ))
}

fn normalized_author_kind(change: &ChangeRecord) -> Result<Option<&str>> {
    match change.author_kind.as_deref() {
        None => Ok(None),
        Some(kind @ ("person" | "agent")) => Ok(Some(kind)),
        Some(other) => Err(RiteError::Parse(format!(
            "BotSitter change carries unknown author kind '{other}'"
        ))),
    }
}

fn base_metadata(change: &ChangeRecord, author_kind: Option<&str>) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("topic_id".into(), json!(change.topic_id)),
        ("task_id".into(), json!(change.task_id)),
        ("author_kind".into(), json!(author_kind)),
        ("entity_id".into(), json!(change.entity_id)),
        ("action".into(), json!(change.action)),
        ("cursor".into(), json!(change.cursor)),
    ])
}

fn build_event(
    change: &ChangeRecord,
    event_type: &str,
    title: String,
    body: Option<String>,
    metadata: BTreeMap<String, Value>,
) -> RiteEvent {
    RiteEvent {
        source: "botsitter".into(),
        event_type: event_type.into(),
        action: Some(change.action.clone()),
        timestamp: change.occurred_at,
        severity: Severity::Info,
        title,
        body,
        metadata,
    }
}

fn required_entity<'a>(change: &ChangeRecord, entity: Option<&'a Value>) -> Result<&'a Value> {
    entity.ok_or_else(|| {
        RiteError::Parse(format!(
            "BotSitter {} change {} has no readable entity",
            change.entity_type, change.entity_id
        ))
    })
}

fn string_at<'a>(value: &'a Value, pointer: &str) -> Result<&'a str> {
    value
        .pointer(pointer)
        .and_then(Value::as_str)
        .ok_or_else(|| RiteError::Parse(format!("BotSitter object is missing {pointer}")))
}

fn first_line(text: &str) -> String {
    let line = text.lines().next().unwrap_or(text).trim();
    let truncated = line.chars().take(120).collect::<String>();
    if truncated.is_empty() {
        "BotSitter change".to_owned()
    } else {
        truncated
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(value: Value) -> ChangeRecord {
        serde_json::from_value(value).expect("change record parses")
    }

    fn message_change(kind: &str) -> ChangeRecord {
        change(json!({
            "cursor": 7,
            "entity_type": "message",
            "action": "created",
            "entity_id": "00000000-0000-0000-0000-000000000101",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "task_id": null,
            "author_kind": kind,
            "occurred_at": "2027-01-02T00:00:07Z"
        }))
    }

    fn message(kind: &str) -> Value {
        json!({
            "id": "00000000-0000-0000-0000-000000000101",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "task_id": null,
            "author": {
                "id": "00000000-0000-0000-0000-0000000000aa",
                "name": "Alice",
                "kind": kind
            },
            "body": "first line\nsecond line",
            "created_at": "2027-01-02T00:00:07Z"
        })
    }

    #[test]
    fn person_message_maps_with_author_metadata() {
        let record = message_change("person");
        let event = map_change(&record, Some(&message("person")), None)
            .expect("message maps")
            .expect("message is deliverable");
        assert_eq!(event.source, "botsitter");
        assert_eq!(event.event_type, "message");
        assert_eq!(event.title, "first line");
        assert_eq!(event.body.as_deref(), Some("first line\nsecond line"));
        assert_eq!(event.metadata["author_kind"], json!("person"));
        assert_eq!(
            event.metadata["author_id"],
            json!("00000000-0000-0000-0000-0000000000aa")
        );
        assert_eq!(event.metadata["cursor"], json!(7));
    }

    #[test]
    fn agent_message_keeps_agent_author_kind() {
        let record = message_change("agent");
        let event = map_change(&record, Some(&message("agent")), None)
            .expect("message maps")
            .expect("message is deliverable");
        assert_eq!(event.metadata["author_kind"], json!("agent"));
    }

    #[test]
    fn missing_message_entity_fails_closed() {
        let record = message_change("person");
        assert!(map_change(&record, None, None).is_err());
    }

    #[test]
    fn unknown_author_kind_fails_closed() {
        let record = message_change("robot");
        assert!(map_change(&record, Some(&message("person")), None).is_err());
    }

    #[test]
    fn question_created_maps_question() {
        let record = change(json!({
            "cursor": 8,
            "entity_type": "question",
            "action": "created",
            "entity_id": "00000000-0000-0000-0000-000000000201",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "task_id": "00000000-0000-0000-0000-000000000301",
            "author_kind": "person",
            "occurred_at": "2027-01-02T00:00:08Z"
        }));
        let question = json!({
            "id": "00000000-0000-0000-0000-000000000201",
            "task_id": "00000000-0000-0000-0000-000000000301",
            "author": {"id": "00000000-0000-0000-0000-0000000000aa", "name": "Alice", "kind": "person"},
            "text": "Ship it?",
            "status": "open",
            "answer": null
        });
        let event = map_change(&record, Some(&question), None)
            .expect("question maps")
            .expect("question is deliverable");
        assert_eq!(event.event_type, "question");
        assert_eq!(event.metadata["question_status"], json!("open"));
    }

    #[test]
    fn answered_question_maps_answer_with_answered_by() {
        let record = change(json!({
            "cursor": 9,
            "entity_type": "question",
            "action": "updated",
            "entity_id": "00000000-0000-0000-0000-000000000201",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "task_id": "00000000-0000-0000-0000-000000000301",
            "author_kind": "agent",
            "occurred_at": "2027-01-02T00:00:09Z"
        }));
        let question = json!({
            "id": "00000000-0000-0000-0000-000000000201",
            "task_id": "00000000-0000-0000-0000-000000000301",
            "author": {"id": "00000000-0000-0000-0000-0000000000aa", "name": "Alice", "kind": "person"},
            "text": "Ship it?",
            "status": "answered",
            "answer": {
                "choice_id": "yes",
                "text": null,
                "answered_by": {"id": "00000000-0000-0000-0000-0000000000bb", "name": "Bot", "kind": "agent"},
                "answered_at": "2027-01-02T00:00:09Z"
            }
        });
        let event = map_change(&record, Some(&question), None)
            .expect("answer maps")
            .expect("answer is deliverable");
        assert_eq!(event.event_type, "answer");
        assert_eq!(
            event.metadata["author_id"],
            json!("00000000-0000-0000-0000-0000000000bb")
        );
        assert_eq!(event.metadata["question_status"], json!("answered"));
    }

    #[test]
    fn task_created_maps_task() {
        let record = change(json!({
            "cursor": 10,
            "entity_type": "task",
            "action": "created",
            "entity_id": "00000000-0000-0000-0000-000000000301",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "task_id": "00000000-0000-0000-0000-000000000301",
            "author_kind": "person",
            "occurred_at": "2027-01-02T00:00:10Z"
        }));
        let task = json!({
            "id": "00000000-0000-0000-0000-000000000301",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "title": "Fix the stream",
            "status": "working",
            "created_at": "2027-01-02T00:00:10Z"
        });
        let event = map_change(&record, Some(&task), None)
            .expect("task maps")
            .expect("task is deliverable");
        assert_eq!(event.event_type, "task");
        assert_eq!(event.title, "Fix the stream");
        assert_eq!(event.metadata["task_status"], json!("working"));
    }

    #[test]
    fn task_status_event_requires_a_recorded_change() {
        let record = change(json!({
            "cursor": 11,
            "entity_type": "task",
            "action": "updated",
            "entity_id": "00000000-0000-0000-0000-000000000301",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "task_id": "00000000-0000-0000-0000-000000000301",
            "author_kind": "person",
            "occurred_at": "2027-01-02T00:00:11Z"
        }));
        let task = json!({
            "id": "00000000-0000-0000-0000-000000000301",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "title": "Fix the stream",
            "status": "done",
            "created_at": "2027-01-02T00:00:10Z"
        });
        assert!(
            map_change(&record, Some(&task), None)
                .expect("first observation is not an event")
                .is_none()
        );
        assert!(
            map_change(&record, Some(&task), Some("done"))
                .expect("unchanged status is not an event")
                .is_none()
        );
        let event = map_change(&record, Some(&task), Some("working"))
            .expect("changed status maps")
            .expect("changed status is deliverable");
        assert_eq!(event.event_type, "status");
        assert_eq!(event.metadata["task_status"], json!("done"));
    }

    #[test]
    fn topic_and_folder_changes_have_no_event() {
        let topic = change(json!({
            "cursor": 12,
            "entity_type": "topic",
            "action": "updated",
            "entity_id": "00000000-0000-0000-0000-000000000001",
            "topic_id": "00000000-0000-0000-0000-000000000001",
            "task_id": null,
            "author_kind": null,
            "occurred_at": "2027-01-02T00:00:12Z"
        }));
        assert!(
            map_change(&topic, None, None)
                .expect("topic change is ignorable")
                .is_none()
        );
        let folder = change(json!({
            "cursor": 13,
            "entity_type": "folder",
            "action": "created",
            "entity_id": "00000000-0000-0000-0000-000000000401",
            "topic_id": null,
            "task_id": null,
            "author_kind": null,
            "occurred_at": "2027-01-02T00:00:13Z"
        }));
        assert!(
            map_change(&folder, None, None)
                .expect("folder change is ignorable")
                .is_none()
        );
    }
}
