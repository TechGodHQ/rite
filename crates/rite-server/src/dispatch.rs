//! Shared operation dispatch for rite's generated surfaces.
//!
//! Every generated surface (HTTP today; CLI/MCP when rite grows them)
//! funnels into [`execute_operation`], and raw-request operations
//! (webhook ingress needing the untouched wire bytes) funnel into
//! [`execute_raw_operation_http`], keeping each operation implemented
//! exactly once. Typed errors carry an HTTP status so all surfaces report
//! the same status/message pair.

use axum::{Json, http::StatusCode, response::IntoResponse};
use rite_core::{RiteAction, RiteEvent, RiteHandler};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::AppState;

/// Generated surfaces for rite, committed under `generated/`.
pub mod generated {
    include!("../../../generated/http.rs");
}

/// Input for a generated operation call, mirroring the generated HTTP
/// handler contract.
#[derive(Debug, Clone, Default)]
pub struct OperationInput {
    /// Path parameters.
    pub path: BTreeMap<String, String>,
    /// Query parameters.
    pub query: BTreeMap<String, String>,
    /// JSON body.
    pub body: Value,
}

/// Raw-request input for a generated raw operation call: the exact body
/// bytes and headers as received, for signature verification.
#[derive(Debug, Clone)]
pub struct RawOperationInput {
    /// Path parameters.
    pub path: BTreeMap<String, String>,
    /// Request headers (lowercase names, non-UTF-8 values dropped).
    pub headers: Vec<(String, String)>,
    /// Raw request body bytes.
    pub raw_body: Vec<u8>,
}

impl From<generated::GeneratedOperationInput> for OperationInput {
    fn from(value: generated::GeneratedOperationInput) -> Self {
        Self {
            path: value.path,
            query: value.query,
            body: value.body,
        }
    }
}

/// Typed operation error carrying an HTTP status.
#[derive(Debug)]
pub struct OperationError {
    /// HTTP status for the HTTP surface.
    pub status: StatusCode,
    /// Human-readable message used on all surfaces.
    pub message: String,
}

impl OperationError {
    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn service_unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: message.into(),
        }
    }
}

/// The single dispatch every generated surface funnels through.
///
/// Operation helpers stay `async` so arms can await real I/O; the current
/// generated reads are pure snapshots/configuration queries.
///
/// # Errors
///
/// Returns a typed [`OperationError`] with an HTTP status and message; the
/// HTTP adapter maps it to a JSON error response.
pub async fn execute_operation(
    state: &AppState,
    operation: &str,
    input: OperationInput,
) -> Result<Value, OperationError> {
    match operation {
        "list_sources" => list_sources(state).await,
        "list_handlers" => list_handlers(state).await,
        "list_watches" => list_watches(state).await,
        "get_status" => Ok(crate::status_snapshot(state)),
        "get_handler" => {
            let handler_id = input
                .path
                .get("handler_id")
                .ok_or_else(|| OperationError::bad_request("missing path parameter: handler_id"))?;
            get_handler(state, handler_id).await
        }
        "get_watch" => {
            let name = input
                .path
                .get("name")
                .ok_or_else(|| OperationError::bad_request("missing path parameter: name"))?;
            get_watch(state, name).await
        }
        other => Err(OperationError::not_found(format!(
            "unknown operation: {other}"
        ))),
    }
}

/// HTTP adapter the generated handlers call: runs the operation and maps
/// typed errors to status codes with JSON error bodies.
pub async fn execute_operation_http(
    state: &AppState,
    operation: &str,
    input: generated::GeneratedOperationInput,
) -> axum::response::Response {
    match execute_operation(state, operation, input.into()).await {
        Ok(value) => Json(value).into_response(),
        Err(err) => (err.status, Json(json!({ "error": err.message }))).into_response(),
    }
}

/// HTTP adapter the generated raw-request handlers call: the wire bytes and
/// headers arrive untouched, so HMAC signature verification runs over the
/// exact received representation.
///
/// Unknown operations fall through to the typed JSON error path so every
/// generated surface reports the same status/message pairs.
pub async fn execute_raw_operation_http(
    state: &AppState,
    operation: &str,
    input: generated::GeneratedRawOperationInput,
) -> axum::response::Response {
    let raw_input = RawOperationInput {
        path: input.path,
        headers: input.headers.into_iter().collect::<Vec<_>>(),
        raw_body: input.raw_body,
    };
    match operation {
        "receive_event" if !state.metrics.watch_runtime_is_supervised() => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "configured watches require supervised serving" })),
        )
            .into_response(),
        "receive_event" => receive_event(state, raw_input).await,
        other => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("unknown operation: {other}") })),
        )
            .into_response(),
    }
}

fn watch_runtime_unavailable() -> axum::response::Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": "configured watches require supervised serving" })),
    )
        .into_response()
}

/// Webhook ingress: verify the delivery signature, normalize the payload,
/// and dispatch every matching handler.
///
/// Status contract (unchanged from the pre-generated handwritten handler):
/// 404 unknown source, 401 failed verification, 400 unparseable payload,
/// 202 with a JSON ack once handlers have run.
async fn receive_event(state: &AppState, input: RawOperationInput) -> axum::response::Response {
    let Some(source_id) = input.path.get("source") else {
        return (StatusCode::NOT_FOUND, "unknown event source").into_response();
    };
    let Some(source) = state.sources.get(source_id) else {
        return (StatusCode::NOT_FOUND, "unknown event source").into_response();
    };
    if let Err(error) = source.verify(&input.headers, &input.raw_body).await {
        return (StatusCode::UNAUTHORIZED, error.to_string()).into_response();
    }
    if !state.metrics.watch_runtime_is_supervised() {
        return watch_runtime_unavailable();
    }
    let event = match source.parse(&input.headers, &input.raw_body).await {
        Ok(event) => event,
        Err(error) => return (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    if !state.metrics.watch_runtime_is_supervised() {
        return watch_runtime_unavailable();
    }
    state
        .metrics
        .events_received
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if let Some(watches) = state.metrics.watch_service.get()
        && watches.observe(&event).is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "watch state admission failed",
        )
            .into_response();
    }
    if !state.metrics.watch_runtime_is_supervised() {
        return watch_runtime_unavailable();
    }
    tracing::info!(source = %event.source, event_type = %event.event_type, action = ?event.action, "Webhook event received");
    let matched = state
        .handlers
        .iter()
        .filter(|handler| handler.matches(&event))
        .collect::<Vec<_>>();
    if !matched.is_empty() {
        state
            .metrics
            .events_matched
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let Ok(executed) = run_matched_handlers(state, &event, &matched).await else {
        return watch_runtime_unavailable();
    };
    let matched_handlers = matched
        .into_iter()
        .map(|handler| handler.name.clone())
        .collect::<Vec<_>>();
    (
        StatusCode::ACCEPTED,
        Json(json!({"event": event, "matched_handlers": matched_handlers, "actions_executed": executed})),
    )
        .into_response()
}

async fn run_matched_handlers(
    state: &AppState,
    event: &RiteEvent,
    matched: &[&RiteHandler],
) -> Result<usize, ()> {
    let mut executed = 0_usize;
    for handler in matched {
        if !state.metrics.watch_runtime_is_supervised() {
            return Err(());
        }
        tracing::info!(handler = %handler.name, "Webhook event matched handler");
        match &handler.action {
            RiteAction::HttpPost {
                url,
                headers,
                body_template,
                body_json,
            } => match crate::http_post_request(
                &state.client,
                url,
                headers,
                body_template.as_deref(),
                body_json.as_ref(),
                event,
            ) {
                Ok(request) => {
                    let Some(_permit) = state.metrics.authorize_action_dispatch() else {
                        return Err(());
                    };
                    match request.send().await {
                        Ok(response) if response.status().is_success() => {
                            executed += 1;
                            state
                                .metrics
                                .actions_succeeded
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            tracing::info!(handler = %handler.name, status = %response.status(), "rite action completed");
                        }
                        Ok(response) => {
                            state
                                .metrics
                                .actions_failed
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            tracing::warn!(handler = %handler.name, status = %response.status(), "rite action returned failure status");
                        }
                        Err(_error) => {
                            state
                                .metrics
                                .actions_failed
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            tracing::warn!(handler = %handler.name, "rite action request failed");
                        }
                    }
                }
                Err(error) => {
                    state
                        .metrics
                        .actions_failed
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::warn!(handler = %handler.name, error = %error, "rite action request could not be built");
                }
            },
        }
    }
    Ok(executed)
}

#[allow(clippy::unused_async)]
async fn list_sources(state: &AppState) -> Result<Value, OperationError> {
    let mut sources = state
        .sources
        .values()
        .map(|source| {
            let metadata = source.metadata();
            json!({"id": metadata.id, "name": metadata.name})
        })
        .collect::<Vec<_>>();
    if state.iris.is_some() {
        sources.push(json!({"id": "iris", "name": "Iris"}));
    }
    Ok(Value::Array(sources))
}

#[allow(clippy::unused_async)]
async fn list_handlers(state: &AppState) -> Result<Value, OperationError> {
    let handlers: Vec<Value> = state
        .handlers
        .iter()
        .map(|handler| serde_json::to_value(handler).unwrap_or(Value::Null))
        .collect();
    Ok(Value::Array(handlers))
}

#[allow(clippy::unused_async)]
async fn get_handler(state: &AppState, handler_id: &str) -> Result<Value, OperationError> {
    state
        .handlers
        .iter()
        .find(|handler| handler.name == handler_id)
        .map(|handler| serde_json::to_value(handler).unwrap_or(Value::Null))
        .ok_or_else(|| OperationError::not_found(format!("handler not found: {handler_id}")))
}

#[allow(clippy::unused_async)]
async fn list_watches(state: &AppState) -> Result<Value, OperationError> {
    crate::watch_read::list_watches(
        &state.metrics.watch_configs,
        state.metrics.watch_state_path.as_deref(),
    )
    .map_err(watch_read_error)
}

#[allow(clippy::unused_async)]
async fn get_watch(state: &AppState, name: &str) -> Result<Value, OperationError> {
    crate::watch_read::get_watch(
        &state.metrics.watch_configs,
        state.metrics.watch_state_path.as_deref(),
        name,
    )
    .map_err(watch_read_error)
}

fn watch_read_error(error: crate::watch_read::WatchReadError) -> OperationError {
    use crate::watch_read::WatchReadError;
    match error {
        WatchReadError::StateUnavailable => {
            OperationError::service_unavailable("watch state is unavailable or invalid")
        }
        WatchReadError::NotFound(name) => {
            OperationError::not_found(format!("watch not found: {name}"))
        }
    }
}
