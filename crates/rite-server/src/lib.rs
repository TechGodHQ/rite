//! HTTP service for Rite.

pub mod deliveries;
pub mod dispatch;
pub mod mcp;
pub mod receipts;
mod watch_read;
mod watch_runtime;
use deliveries::DeliveryPolicy;
use watch_runtime::{ActionDispatchGate, ActionDispatchPermit, WatchService};

use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{Router, routing::get};
use receipts::{
    CommitOutcome, HandlerPlan, PendingReceipt, ReceiptStore, ReceiptStoreConfig, handler_plan,
    resolve_planned_handlers,
};
use rite_core::watch::MIN_WATCH_WINDOW_SECS;
use rite_core::{
    ACTION_VALIDATION_ERROR_PREFIX, EventSource, MATCH_VALIDATION_ERROR_PREFIX, RiteAction,
    RiteEvent, RiteHandler, RiteWatch,
};
use rite_sources::{
    botsitter::{BotSitterControl, BotSitterSource, BotSitterStreamItem},
    github::GitHubSource,
    iris::{IrisControl, IrisSource, IrisStreamItem, RetainedCoverage},
    uptime_kuma::UptimeKumaSource,
};
use serde::Deserialize;

/// Severity emitted while checking a loaded configuration before the server starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticLevel {
    /// Configuration is usable but likely accidental.
    Warning,
    /// Configuration cannot safely be served.
    Error,
}

/// A secret-free configuration diagnostic suitable for startup logging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// Severity that determines whether startup may continue.
    pub level: DiagnosticLevel,
    /// Human-readable explanation of the configuration problem.
    pub message: String,
}

/// Server configuration loaded from TOML.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct RiteConfig {
    #[serde(default)]
    pub rites: Vec<RiteHandler>,
    /// Internal dead-man watches; omitted from legacy configurations.
    #[serde(default)]
    pub watches: Vec<RiteWatch>,
    /// Explicit durable state location, required only when watches exist.
    pub watch_state: Option<WatchStateConfig>,
    #[serde(default)]
    pub sources: SourcesConfig,
}

/// Explicit path for durable dead-man watch state.
#[derive(Debug, Clone, Deserialize)]
pub struct WatchStateConfig {
    /// Versioned state file path, relative to the process working directory when not absolute.
    pub path: PathBuf,
}

/// Source configuration loaded from TOML.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SourcesConfig {
    /// Optional Iris SSE subscription source.
    pub iris: Option<IrisConfig>,
    /// Optional `BotSitter` change-stream subscription source.
    pub botsitter: Option<BotSitterConfig>,
    /// Optional authenticated Uptime Kuma webhook source.
    pub uptime_kuma: Option<UptimeKumaConfig>,
}

/// Uptime Kuma webhook configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct UptimeKumaConfig {
    #[serde(default)]
    pub enabled: bool,
    pub secret: String,
}

/// Iris subscription configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct IrisConfig {
    #[serde(default)]
    pub enabled: bool,
    pub base_url: String,
    #[serde(default)]
    pub api_token: Option<String>,
    /// Explicit opt-in durable receipt/checkpoint state.
    #[serde(default)]
    pub receipt_state: Option<ReceiptStateConfig>,
}

/// `BotSitter` change-stream subscription configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct BotSitterConfig {
    #[serde(default)]
    pub enabled: bool,
    pub base_url: String,
    /// Optional bearer key sent on every `BotSitter` request.
    #[serde(default)]
    pub api_key: Option<String>,
    /// Explicit opt-in durable receipt/checkpoint state.
    #[serde(default)]
    pub receipt_state: Option<ReceiptStateConfig>,
}

/// Durable subscription receipt state configuration shared by subscription sources.
#[derive(Debug, Clone, Deserialize)]
pub struct ReceiptStateConfig {
    /// Versioned state file path, relative to the process working directory when not absolute.
    pub path: PathBuf,
    /// Maximum retained receipt records; also the deduplication horizon.
    #[serde(default = "default_max_receipts")]
    pub max_receipts: usize,
    /// Explicit per-delivery request timeout in milliseconds.
    #[serde(default = "default_delivery_timeout_ms")]
    pub delivery_timeout_ms: u64,
    /// Maximum started attempts per handler delivery.
    #[serde(default = "default_delivery_max_attempts")]
    pub delivery_max_attempts: u32,
    /// Base delay for the first provably-safe retry, in milliseconds.
    #[serde(default = "default_delivery_base_backoff_ms")]
    pub delivery_base_backoff_ms: u64,
    /// Cap for exponential safe-retry backoff, in milliseconds.
    #[serde(default = "default_delivery_max_backoff_ms")]
    pub delivery_max_backoff_ms: u64,
}

/// Backwards-compatible name for the Iris receipt state configuration.
pub type IrisReceiptStateConfig = ReceiptStateConfig;

fn default_max_receipts() -> usize {
    receipts::DEFAULT_MAX_RECEIPTS
}

fn default_delivery_timeout_ms() -> u64 {
    10_000
}

fn default_delivery_max_attempts() -> u32 {
    5
}

fn default_delivery_base_backoff_ms() -> u64 {
    500
}

fn default_delivery_max_backoff_ms() -> u64 {
    60_000
}

/// Bounds for the durable delivery policy accepted from configuration.
pub const MIN_DELIVERY_TIMEOUT_MS: u64 = 100;
/// Upper bound for the durable delivery request timeout.
pub const MAX_DELIVERY_TIMEOUT_MS: u64 = 300_000;
/// Upper bound for durable delivery attempts.
pub const MAX_DELIVERY_ATTEMPTS: u32 = 10;
/// Lower bound for the safe-retry base delay.
pub const MIN_DELIVERY_BASE_BACKOFF_MS: u64 = 10;
/// Upper bound for the safe-retry backoff cap.
pub const MAX_DELIVERY_BACKOFF_MS: u64 = 3_600_000;

/// Shared HTTP application state.
#[derive(Clone)]
pub struct AppState {
    pub handlers: Arc<Vec<RiteHandler>>,
    /// Ingress sources keyed by their stable source ID.
    pub sources: Arc<BTreeMap<String, Arc<dyn EventSource>>>,
    pub client: reqwest::Client,
    pub iris: Option<IrisSource>,
    /// Durable Iris receipt configuration, when opted in.
    pub iris_receipt_config: Option<ReceiptStoreConfig>,
    /// Opened durable Iris receipt store, when serving with durable mode.
    pub iris_receipts: Option<Arc<ReceiptStore>>,
    /// Optional `BotSitter` change-stream subscription source.
    pub botsitter: Option<BotSitterSource>,
    /// Durable `BotSitter` receipt configuration, when opted in.
    pub botsitter_receipt_config: Option<ReceiptStoreConfig>,
    /// Opened durable `BotSitter` receipt store, when serving with durable mode.
    pub botsitter_receipts: Option<Arc<ReceiptStore>>,
    /// Bounded durable per-handler delivery execution policy.
    pub delivery_policy: DeliveryPolicy,
    pub metrics: Arc<Metrics>,
}

/// Process-local counters exposed by `/status`.
pub struct Metrics {
    pub events_received: AtomicU64,
    pub events_matched: AtomicU64,
    pub actions_succeeded: AtomicU64,
    pub actions_failed: AtomicU64,
    started_at: Instant,
    watch_configs: Vec<RiteWatch>,
    watch_state_path: Option<PathBuf>,
    watch_service: OnceLock<Arc<WatchService>>,
    watch_supervisor_active: AtomicBool,
    action_dispatch_gate: Arc<ActionDispatchGate>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            events_received: AtomicU64::new(0),
            events_matched: AtomicU64::new(0),
            actions_succeeded: AtomicU64::new(0),
            actions_failed: AtomicU64::new(0),
            started_at: Instant::now(),
            watch_configs: Vec::new(),
            watch_state_path: None,
            watch_service: OnceLock::new(),
            watch_supervisor_active: AtomicBool::new(false),
            action_dispatch_gate: Arc::new(ActionDispatchGate::default()),
        }
    }
}

impl Metrics {
    fn watch_runtime_is_supervised(&self) -> bool {
        self.watch_configs.is_empty()
            || (self.watch_supervisor_active.load(Ordering::Acquire)
                && !self.action_dispatch_gate.is_closed()
                && self
                    .watch_service
                    .get()
                    .is_some_and(|service| !service.is_fatal()))
    }

    fn authorize_action_dispatch(&self) -> Option<ActionDispatchPermit> {
        self.watch_runtime_is_supervised()
            .then(|| self.action_dispatch_gate.try_acquire())
            .flatten()
    }
}

struct WatchSupervisorGuard {
    metrics: Arc<Metrics>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for WatchSupervisorGuard {
    fn drop(&mut self) {
        self.metrics
            .watch_supervisor_active
            .store(false, Ordering::Release);
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Creates the Rite HTTP application.
///
/// Every route except `/health` comes from the generated hydra surface
/// (`generated/http.rs`): read ops dispatch through
/// [`dispatch::execute_operation_http`], and the `receive_event` webhook
/// (`POST /event/{source}`) is a `raw_request` operation dispatching
/// through [`dispatch::execute_raw_operation_http`] so HMAC verification
/// sees the exact wire bytes and headers. The generated read tools are also
/// served over MCP Streamable HTTP at `/mcp` through the `hydra-mcp-http`
/// runtime; REST and MCP share one listener, one process, and the same
/// watch-runtime admission layer.
pub fn app(state: AppState) -> Router {
    if !state.metrics.watch_runtime_is_supervised() {
        return Router::new().fallback(watch_runtime_unavailable);
    }
    // The MCP runtime is stateless, so it is constructed before `with_state`
    // consumes Rite's state; merging it onto the stateless router lets the
    // shared admission layer wrap both REST and MCP routes.
    let metrics = Arc::clone(&state.metrics);
    let mcp = mcp::mcp_http_router(state.clone());
    Router::new()
        .route("/health", get(health))
        .merge(dispatch::generated::generated_router())
        .with_state(state)
        .merge(mcp)
        .layer(axum::middleware::from_fn_with_state(
            metrics,
            enforce_watch_runtime,
        ))
}

async fn enforce_watch_runtime(
    axum::extract::State(metrics): axum::extract::State<Arc<Metrics>>,
    request: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if metrics.watch_runtime_is_supervised() {
        next.run(request).await
    } else {
        watch_runtime_unavailable().await
    }
}

async fn watch_runtime_unavailable() -> axum::response::Response {
    axum::response::IntoResponse::into_response((
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "configured watches require supervised serving",
    ))
}

/// A configuration-load failure safe to display in CLI output and logs.
///
/// Parser errors can retain a copy of their complete source document for span
/// rendering. This type deliberately retains only known-safe matcher/action
/// diagnostics or a generic parse/type error, never raw TOML values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigLoadError(String);

impl ConfigLoadError {
    fn from_toml(error: &toml::de::Error) -> Self {
        let message = error.message();
        let safe_message = message
            .strip_prefix(MATCH_VALIDATION_ERROR_PREFIX)
            .or_else(|| message.strip_prefix(ACTION_VALIDATION_ERROR_PREFIX))
            .map_or_else(
                || "configuration syntax or value type is invalid".to_owned(),
                ToOwned::to_owned,
            );
        Self(safe_message)
    }
}

impl std::fmt::Display for ConfigLoadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "invalid Rite configuration: {}", self.0)
    }
}

impl std::error::Error for ConfigLoadError {}

/// Parse handler configuration from TOML text without retaining raw input in
/// user-facing errors.
pub fn load_config(input: &str) -> Result<RiteConfig, ConfigLoadError> {
    toml::from_str(input).map_err(|error| ConfigLoadError::from_toml(&error))
}

/// Validate configuration without performing network or filesystem I/O.
#[must_use]
pub fn validate(config: &RiteConfig) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    let configured_sources = [
        Some("github"),
        config.sources.iris.as_ref().map(|_| "iris"),
        config.sources.botsitter.as_ref().map(|_| "botsitter"),
        config.sources.uptime_kuma.as_ref().map(|_| "uptime_kuma"),
    ]
    .into_iter()
    .flatten()
    .collect::<std::collections::BTreeSet<_>>();

    if config.rites.is_empty() {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Warning,
            message: "no handlers configured; Rite will receive events but take no actions".into(),
        });
    }
    if let Some(iris) = &config.sources.iris
        && iris.enabled
        && iris.base_url.trim().is_empty()
    {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: "enabled source 'iris' has an empty base_url".into(),
        });
    }
    if let Some(iris) = &config.sources.iris
        && iris.enabled
        && !iris.base_url.trim().is_empty()
    {
        match iris.api_token.as_deref() {
            Some(token) if token.trim().is_empty() => diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: "enabled source 'iris' has a blank api_token".into(),
            }),
            None => diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Warning,
                message: "enabled source 'iris' has no api_token; this only works with unauthenticated Iris".into(),
            }),
            Some(_) => {}
        }
    }
    validate_botsitter_config(config.sources.botsitter.as_ref(), &mut diagnostics);
    validate_subscription_receipt_configs(config, &mut diagnostics);
    if let Some(kuma) = &config.sources.uptime_kuma
        && kuma.enabled
        && kuma.secret.trim().is_empty()
    {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: "enabled source 'uptime_kuma' has an empty secret".into(),
        });
    }

    diagnostics.extend(validate_handler_config(config, &configured_sources));

    let enabled_sources = [
        Some("github"),
        config
            .sources
            .iris
            .as_ref()
            .filter(|source| source.enabled)
            .map(|_| "iris"),
        config
            .sources
            .botsitter
            .as_ref()
            .filter(|source| source.enabled)
            .map(|_| "botsitter"),
        config
            .sources
            .uptime_kuma
            .as_ref()
            .filter(|source| source.enabled)
            .map(|_| "uptime_kuma"),
    ]
    .into_iter()
    .flatten()
    .collect::<std::collections::BTreeSet<_>>();
    diagnostics.extend(validate_watch_config(config, &enabled_sources));
    diagnostics
}

fn validate_botsitter_config(
    botsitter: Option<&BotSitterConfig>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let Some(botsitter) = botsitter else {
        return;
    };
    if !botsitter.enabled {
        return;
    }
    if botsitter.base_url.trim().is_empty() {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: "enabled source 'botsitter' has an empty base_url".into(),
        });
        return;
    }
    match botsitter.api_key.as_deref() {
        Some(key) if key.trim().is_empty() => diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: "enabled source 'botsitter' has a blank api_key".into(),
        }),
        None => diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Warning,
            message: "enabled source 'botsitter' has no api_key; this only works while BotSitter reads are unauthenticated".into(),
        }),
        Some(_) => {}
    }
}

fn validate_subscription_receipt_configs(config: &RiteConfig, diagnostics: &mut Vec<Diagnostic>) {
    validate_receipt_config(
        "Iris",
        config
            .sources
            .iris
            .as_ref()
            .is_some_and(|iris| iris.enabled),
        config
            .sources
            .iris
            .as_ref()
            .and_then(|iris| iris.receipt_state.as_ref()),
        diagnostics,
    );
    validate_receipt_config(
        "BotSitter",
        config
            .sources
            .botsitter
            .as_ref()
            .is_some_and(|botsitter| botsitter.enabled),
        config
            .sources
            .botsitter
            .as_ref()
            .and_then(|botsitter| botsitter.receipt_state.as_ref()),
        diagnostics,
    );
}

fn validate_receipt_config(
    source_label: &str,
    source_enabled: bool,
    receipt_state: Option<&ReceiptStateConfig>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let Some(receipt_state) = receipt_state else {
        return;
    };
    if receipt_state.path.as_os_str().is_empty() || receipt_state.path.file_name().is_none() {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: format!("{source_label} receipt_state.path must name a state file"),
        });
    }
    if receipt_state.max_receipts < receipts::MIN_MAX_RECEIPTS {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: format!(
                "{source_label} receipt_state.max_receipts must be at least {}",
                receipts::MIN_MAX_RECEIPTS
            ),
        });
    }
    if !source_enabled {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: format!(
                "{source_label} receipt_state requires an enabled {} source",
                source_label.to_lowercase()
            ),
        });
    }
    if !(MIN_DELIVERY_TIMEOUT_MS..=MAX_DELIVERY_TIMEOUT_MS)
        .contains(&receipt_state.delivery_timeout_ms)
    {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: format!(
                "{source_label} receipt_state.delivery_timeout_ms must be between {MIN_DELIVERY_TIMEOUT_MS} and {MAX_DELIVERY_TIMEOUT_MS}"
            ),
        });
    }
    if receipt_state.delivery_max_attempts == 0
        || receipt_state.delivery_max_attempts > MAX_DELIVERY_ATTEMPTS
    {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: format!(
                "{source_label} receipt_state.delivery_max_attempts must be between 1 and {MAX_DELIVERY_ATTEMPTS}"
            ),
        });
    }
    if receipt_state.delivery_base_backoff_ms < MIN_DELIVERY_BASE_BACKOFF_MS
        || receipt_state.delivery_base_backoff_ms > MAX_DELIVERY_BACKOFF_MS
    {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: format!(
                "{source_label} receipt_state.delivery_base_backoff_ms must be between {MIN_DELIVERY_BASE_BACKOFF_MS} and {MAX_DELIVERY_BACKOFF_MS}"
            ),
        });
    }
    if receipt_state.delivery_max_backoff_ms < receipt_state.delivery_base_backoff_ms
        || receipt_state.delivery_max_backoff_ms > MAX_DELIVERY_BACKOFF_MS
    {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: format!(
                "{source_label} receipt_state.delivery_max_backoff_ms must be at least delivery_base_backoff_ms and at most the supported maximum"
            ),
        });
    }
}

fn validate_handler_config(
    config: &RiteConfig,
    configured_sources: &std::collections::BTreeSet<&str>,
) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    let mut names = std::collections::BTreeSet::new();
    for handler in &config.rites {
        if let Err(error) = handler.condition_tree() {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!(
                    "handler '{}' has an invalid match table: {error}",
                    handler.name
                ),
            });
        }
        if rite_core::validate_action(&handler.action).is_err() {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!("handler '{}' has an invalid action", handler.name),
            });
        }
        if !configured_sources.contains(handler.source.as_str()) {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!(
                    "handler '{}' references unknown source '{}'",
                    handler.name, handler.source
                ),
            });
        }
        if !names.insert(handler.name.as_str()) {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!("duplicate handler name '{}'", handler.name),
            });
        }
    }
    diagnostics
}

fn validate_watch_config(
    config: &RiteConfig,
    configured_sources: &std::collections::BTreeSet<&str>,
) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    let mut watch_names = std::collections::BTreeSet::new();
    for watch in &config.watches {
        if watch.name.trim().is_empty() {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: "watch name must not be empty".into(),
            });
        }
        if !watch_names.insert(watch.name.as_str()) {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!("duplicate watch name '{}'", watch.name),
            });
        }
        if watch.condition_tree().is_err() {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!("watch '{}' matcher is malformed", watch.name),
            });
        }
        if rite_core::validate_action(&watch.action).is_err() {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!("watch '{}' has an invalid action", watch.name),
            });
        }
        if watch.window_secs < MIN_WATCH_WINDOW_SECS {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!(
                    "watch '{}' window_secs must be at least {MIN_WATCH_WINDOW_SECS}",
                    watch.name
                ),
            });
        }
        if watch
            .window_secs
            .checked_mul(1_000)
            .is_none_or(|millis| i64::try_from(millis).is_err())
        {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!(
                    "watch '{}' window_secs exceeds the supported durable time range",
                    watch.name
                ),
            });
        }
        if watch.watch_source.is_empty() {
            diagnostics.push(Diagnostic {
                level: DiagnosticLevel::Error,
                message: format!("watch '{}' must name at least one watch_source", watch.name),
            });
        }
        let mut watch_sources = std::collections::BTreeSet::new();
        for source in &watch.watch_source {
            if source.trim().is_empty() {
                diagnostics.push(Diagnostic {
                    level: DiagnosticLevel::Error,
                    message: format!("watch '{}' has an empty watch_source", watch.name),
                });
            }
            if !watch_sources.insert(source.as_str()) {
                diagnostics.push(Diagnostic {
                    level: DiagnosticLevel::Error,
                    message: format!("watch '{}' repeats watch_source '{}'", watch.name, source),
                });
            }
            if !configured_sources.contains(source.as_str()) {
                diagnostics.push(Diagnostic {
                    level: DiagnosticLevel::Error,
                    message: format!(
                        "watch '{}' references unknown or disabled source '{}'",
                        watch.name, source
                    ),
                });
            }
        }
    }
    if !config.watches.is_empty()
        && config
            .watch_state
            .as_ref()
            .is_none_or(|state| state.path.as_os_str().is_empty())
    {
        diagnostics.push(Diagnostic {
            level: DiagnosticLevel::Error,
            message: "configured watches require an explicit watch_state.path".into(),
        });
    }
    diagnostics
}

/// A secret-free configuration inventory for startup logs.
#[must_use]
pub fn startup_summary(config: &RiteConfig) -> String {
    let source_count = 1
        + usize::from(config.sources.iris.is_some())
        + usize::from(config.sources.botsitter.is_some())
        + usize::from(config.sources.uptime_kuma.is_some());
    let enabled_count =
        1 + usize::from(
            config
                .sources
                .iris
                .as_ref()
                .is_some_and(|source| source.enabled),
        ) + usize::from(
            config
                .sources
                .botsitter
                .as_ref()
                .is_some_and(|source| source.enabled),
        ) + usize::from(
            config
                .sources
                .uptime_kuma
                .as_ref()
                .is_some_and(|source| source.enabled),
        );
    format!(
        "rite: {source_count} sources ({enabled_count} enabled), {} handlers loaded",
        config.rites.len()
    )
}

async fn health() -> &'static str {
    "ok"
}

/// Return the live, process-local metric snapshot shared by every public
/// surface that can truthfully address the running server.
#[must_use]
pub(crate) fn status_snapshot(state: &AppState) -> serde_json::Value {
    let mut delivery_health = receipts::DeliveryHealth::default();
    if let Some(store) = state.iris_receipts.as_ref() {
        delivery_health.absorb(&store.delivery_health());
    }
    if let Some(store) = state.botsitter_receipts.as_ref() {
        delivery_health.absorb(&store.delivery_health());
    }
    serde_json::json!({
        "events_received": state.metrics.events_received.load(Ordering::Relaxed),
        "events_matched": state.metrics.events_matched.load(Ordering::Relaxed),
        "actions_succeeded": state.metrics.actions_succeeded.load(Ordering::Relaxed),
        "actions_failed": state.metrics.actions_failed.load(Ordering::Relaxed),
        "uptime_seconds": state.metrics.started_at.elapsed().as_secs(),
        "handlers_loaded": state.handlers.len(),
        "durable_deliveries": state.iris_receipts.is_some() || state.botsitter_receipts.is_some(),
        "deliveries": {
            "pending": delivery_health.pending,
            "attempting": delivery_health.attempting,
            "retry_wait": delivery_health.retry_wait,
            "due_retry_wait": delivery_health.due_retry_wait,
            "accepted": delivery_health.accepted,
            "uncertain": delivery_health.uncertain,
            "terminal": delivery_health.terminal,
            "pending_receipts": delivery_health.pending_receipts,
        },
    })
}

/// Builds state with a GitHub source and TOML-configured handlers.
pub fn configured_state(secret: &str, config: RiteConfig) -> rite_core::Result<AppState> {
    if validate(&config)
        .iter()
        .any(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
    {
        return Err(rite_core::RiteError::Config(
            "Rite configuration failed validation".to_owned(),
        ));
    }
    let mut metrics = Metrics::default();
    metrics.watch_configs.clone_from(&config.watches);
    metrics.watch_state_path = config
        .watch_state
        .as_ref()
        .map(|watch_state| watch_state.path.clone());
    let iris_config = config.sources.iris.as_ref().filter(|iris| iris.enabled);
    let iris = iris_config
        .map(|iris| IrisSource::new_with_token(&iris.base_url, iris.api_token.as_deref()))
        .transpose()?;
    let iris_receipt_config = iris_config
        .and_then(|iris| iris.receipt_state.as_ref())
        .map(|state| ReceiptStoreConfig {
            path: state.path.clone(),
            max_receipts: state.max_receipts,
        });
    let botsitter_config = config
        .sources
        .botsitter
        .as_ref()
        .filter(|botsitter| botsitter.enabled);
    let botsitter = botsitter_config
        .map(|botsitter| BotSitterSource::new(&botsitter.base_url, botsitter.api_key.as_deref()))
        .transpose()?;
    let botsitter_receipt_config = botsitter_config
        .and_then(|botsitter| botsitter.receipt_state.as_ref())
        .map(|state| ReceiptStoreConfig {
            path: state.path.clone(),
            max_receipts: state.max_receipts,
        });
    // One bounded delivery policy applies to whichever subscription source
    // opted into durable receipts; when both do, the Iris section wins.
    let delivery_policy = iris_config
        .and_then(|iris| iris.receipt_state.as_ref())
        .or_else(|| botsitter_config.and_then(|botsitter| botsitter.receipt_state.as_ref()))
        .map_or_else(DeliveryPolicy::default, |state| DeliveryPolicy {
            request_timeout: Duration::from_millis(state.delivery_timeout_ms),
            max_attempts: state.delivery_max_attempts,
            base_backoff_ms: state.delivery_base_backoff_ms,
            max_backoff_ms: state.delivery_max_backoff_ms,
        });
    let mut sources: BTreeMap<String, Arc<dyn EventSource>> = BTreeMap::new();
    sources.insert("github".into(), Arc::new(GitHubSource::new(secret)?));
    if let Some(kuma) = config.sources.uptime_kuma.filter(|config| config.enabled) {
        sources.insert(
            "uptime_kuma".into(),
            Arc::new(UptimeKumaSource::new(kuma.secret)?),
        );
    }
    Ok(AppState {
        handlers: Arc::new(config.rites),
        sources: Arc::new(sources),
        client: reqwest::Client::new(),
        iris,
        iris_receipt_config,
        iris_receipts: None,
        botsitter,
        botsitter_receipt_config,
        botsitter_receipts: None,
        delivery_policy,
        metrics: Arc::new(metrics),
    })
}

/// Initialize serving-only durable watch state before opening the listener.
///
/// Read-only generated CLI operations call `configured_state` but never this
/// function, so reading configuration cannot lock, create or re-arm state.
pub fn initialize_watch_service(state: &mut AppState) -> Result<(), String> {
    let config = watch_runtime::RiteConfigView {
        watches: &state.metrics.watch_configs,
        state_path: state.metrics.watch_state_path.as_ref(),
    };
    if let Some(service) =
        WatchService::open(&config, Arc::clone(&state.metrics.action_dispatch_gate))
            .map_err(|error| error.to_string())?
        && state.metrics.watch_service.set(service).is_err()
    {
        return Err("watch coordinator already initialized".to_owned());
    }
    Ok(())
}

/// Initialize serving-only durable Iris receipt state before opening the
/// listener. Read-only generated CLI operations call `configured_state` but
/// never this function, so reading configuration cannot create, lock or alter
/// durable subscription state.
pub fn initialize_iris_receipts(state: &mut AppState) -> Result<(), String> {
    let Some(config) = state.iris_receipt_config.clone() else {
        return Ok(());
    };
    let iris = state
        .iris
        .as_ref()
        .ok_or("Iris receipt_state requires an enabled iris source")?;
    let store = ReceiptStore::open(&config, &iris.subscription_identity())
        .map_err(|error| format!("Iris receipt state is unavailable: {error}"))?;
    state.iris_receipts = Some(Arc::new(store));
    Ok(())
}

/// Initialize serving-only durable `BotSitter` receipt state before opening the
/// listener. Read-only generated CLI operations call `configured_state` but
/// never this function, so reading configuration cannot create, lock or alter
/// durable subscription state.
pub fn initialize_botsitter_receipts(state: &mut AppState) -> Result<(), String> {
    let Some(config) = state.botsitter_receipt_config.clone() else {
        return Ok(());
    };
    let botsitter = state
        .botsitter
        .as_ref()
        .ok_or("BotSitter receipt_state requires an enabled botsitter source")?;
    let store = ReceiptStore::open(&config, &botsitter.subscription_identity())
        .map_err(|error| format!("BotSitter receipt state is unavailable: {error}"))?;
    state.botsitter_receipts = Some(Arc::new(store));
    Ok(())
}

/// Serve HTTP while supervising the coordinator as a process-critical task.
pub async fn serve(listener: tokio::net::TcpListener, state: AppState) -> Result<(), String> {
    if state.iris_receipt_config.is_some() && state.iris_receipts.is_none() {
        return Err("durable Iris receipts require an initialized receipt store".to_owned());
    }
    if state.botsitter_receipt_config.is_some() && state.botsitter_receipts.is_none() {
        return Err("durable BotSitter receipts require an initialized receipt store".to_owned());
    }
    if !state.metrics.watch_configs.is_empty() && state.metrics.watch_service.get().is_none() {
        return Err("configured watches require an initialized watch coordinator".to_owned());
    }
    if !state.metrics.watch_configs.is_empty()
        && state
            .metrics
            .watch_supervisor_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
    {
        return Err("configured watches already have an active supervisor".to_owned());
    }
    let mut supervisor = WatchSupervisorGuard {
        metrics: Arc::clone(&state.metrics),
        tasks: Vec::new(),
    };
    supervisor.tasks = start_iris_subscription_tasks(&state);
    supervisor
        .tasks
        .extend(start_botsitter_subscription_tasks(&state));
    let watch_service = state.metrics.watch_service.get().cloned();
    let server = axum::serve(listener, app(state));
    if let Some(service) = watch_service {
        let runner = Arc::clone(&service);
        tokio::select! {
            result = server => result.map_err(|_| "Rite HTTP serving failed".to_owned()),
            result = runner.run() => match result {
                Ok(()) => Err("watch coordinator stopped unexpectedly".to_owned()),
                Err(error) => Err(error.to_string()),
            },
            () = service.fatal() => Err("watch admission failed; stopping Rite".to_owned()),
        }
    } else {
        server
            .await
            .map_err(|_| "Rite HTTP serving failed".to_owned())
    }
}

/// Builds the generic HTTP action request shared by webhook and subscription dispatch.
///
/// Structured JSON actions default to `application/json`; template actions
/// default to plain text unless the handler explicitly provides a content type.
/// Legacy actions keep their normalized-event JSON payload.
pub(crate) fn http_post_request(
    client: &reqwest::Client,
    url: &url::Url,
    headers: &BTreeMap<String, String>,
    body_template: Option<&str>,
    body_json: Option<&serde_json::Value>,
    event: &RiteEvent,
) -> std::result::Result<reqwest::RequestBuilder, rite_core::JsonTemplateError> {
    if body_template.is_some() && body_json.is_some() {
        return Err(rite_core::JsonTemplateError::InvalidConfiguration);
    }

    let mut request = client.post(url.clone());
    for (name, value) in headers {
        request = request.header(name, value);
    }
    if let Some(body_json) = body_json {
        let rendered = rite_core::render_json_template(body_json, event)?;
        let body = serde_json::to_vec(&rendered)
            .map_err(|_| rite_core::JsonTemplateError::InvalidConfiguration)?;
        if !headers
            .keys()
            .any(|name| name.eq_ignore_ascii_case("content-type"))
        {
            request = request.header("content-type", "application/json");
        }
        Ok(request.body(body))
    } else if let Some(template) = body_template {
        if !headers
            .keys()
            .any(|name| name.eq_ignore_ascii_case("content-type"))
        {
            request = request.header("content-type", "text/plain");
        }
        Ok(request.body(rite_core::render_template(template, event)))
    } else {
        Ok(request.json(event))
    }
}

/// Starts an Iris subscription for configurations without watches.
///
/// Configured watches require [`serve`], which owns and supervises the source tasks.
pub fn start_iris_subscription(state: &AppState) {
    if !state.metrics.watch_configs.is_empty() {
        tracing::error!("configured watches require serve() to supervise Iris subscription");
        return;
    }
    if state.iris_receipt_config.is_some() && state.iris_receipts.is_none() {
        tracing::error!("durable Iris receipts require an initialized receipt store");
        return;
    }
    drop(start_iris_subscription_tasks(state));
}

fn start_iris_subscription_tasks(state: &AppState) -> Vec<tokio::task::JoinHandle<()>> {
    if !state.metrics.watch_runtime_is_supervised() {
        tracing::error!("configured watches require supervised serving before Iris subscription");
        return Vec::new();
    }
    let Some(iris) = state.iris.clone() else {
        return Vec::new();
    };
    let handlers = Arc::clone(&state.handlers);
    let client = state.client.clone();
    let metrics = Arc::clone(&state.metrics);
    let watch_service = state.metrics.watch_service.get().cloned();
    if let Some(receipts) = state.iris_receipts.clone() {
        return start_durable_iris_tasks(
            iris,
            receipts,
            handlers,
            client,
            metrics,
            watch_service,
            state.delivery_policy,
        );
    }
    let (sender, receiver) = tokio::sync::mpsc::channel(64);
    let (action_sender, action_receiver) = tokio::sync::mpsc::channel(64);
    let action_metrics = Arc::clone(&metrics);
    let source_task = tokio::spawn(iris.subscribe(sender));
    let ingress_task =
        spawn_subscription_ingress_task(metrics, watch_service, receiver, action_sender);
    let action_task =
        spawn_subscription_action_task(action_metrics, handlers, client, action_receiver);
    vec![source_task, ingress_task, action_task]
}

/// Starts a `BotSitter` subscription for configurations without watches.
///
/// Configured watches require [`serve`], which owns and supervises the source tasks.
pub fn start_botsitter_subscription(state: &AppState) {
    if !state.metrics.watch_configs.is_empty() {
        tracing::error!(
            "configured watches require serve() to supervise the BotSitter subscription"
        );
        return;
    }
    if state.botsitter_receipt_config.is_some() && state.botsitter_receipts.is_none() {
        tracing::error!("durable BotSitter receipts require an initialized receipt store");
        return;
    }
    drop(start_botsitter_subscription_tasks(state));
}

/// Starts the `BotSitter` subscription and returns the spawned task handles.
///
/// Exposed so supervised serving can own the tasks and tests can end a run
/// deterministically without leaving a detached poller behind.
pub fn start_botsitter_subscription_tasks(state: &AppState) -> Vec<tokio::task::JoinHandle<()>> {
    if !state.metrics.watch_runtime_is_supervised() {
        tracing::error!(
            "configured watches require supervised serving before the BotSitter subscription"
        );
        return Vec::new();
    }
    let Some(botsitter) = state.botsitter.clone() else {
        return Vec::new();
    };
    let handlers = Arc::clone(&state.handlers);
    let client = state.client.clone();
    let metrics = Arc::clone(&state.metrics);
    let watch_service = state.metrics.watch_service.get().cloned();
    if let Some(receipts) = state.botsitter_receipts.clone() {
        return start_durable_botsitter_tasks(
            botsitter,
            receipts,
            handlers,
            client,
            metrics,
            watch_service,
            state.delivery_policy,
        );
    }
    let (sender, receiver) = tokio::sync::mpsc::channel(64);
    let (action_sender, action_receiver) = tokio::sync::mpsc::channel(64);
    let action_metrics = Arc::clone(&metrics);
    let source_task = tokio::spawn(botsitter.subscribe(sender));
    let ingress_task =
        spawn_subscription_ingress_task(metrics, watch_service, receiver, action_sender);
    let action_task =
        spawn_subscription_action_task(action_metrics, handlers, client, action_receiver);
    vec![source_task, ingress_task, action_task]
}

fn spawn_subscription_ingress_task(
    metrics: Arc<Metrics>,
    watch_service: Option<Arc<WatchService>>,
    mut receiver: tokio::sync::mpsc::Receiver<RiteEvent>,
    action_sender: tokio::sync::mpsc::Sender<RiteEvent>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(event) = receiver.recv().await {
            if !metrics.watch_runtime_is_supervised() {
                break;
            }
            if let Some(watches) = &watch_service
                && watches.observe(&event).is_err()
            {
                break;
            }
            metrics.events_received.fetch_add(1, Ordering::Relaxed);
            if action_sender.send(event).await.is_err() {
                break;
            }
        }
    })
}

fn spawn_subscription_action_task(
    action_metrics: Arc<Metrics>,
    handlers: Arc<Vec<RiteHandler>>,
    client: reqwest::Client,
    mut action_receiver: tokio::sync::mpsc::Receiver<RiteEvent>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(event) = action_receiver.recv().await {
            if !action_metrics.watch_runtime_is_supervised() {
                break;
            }
            tracing::info!(source = %event.source, event_type = %event.event_type, action = ?event.action, "subscription event received");
            let matched = handlers
                .iter()
                .filter(|handler| handler.matches(&event))
                .collect::<Vec<_>>();
            if !matched.is_empty() {
                action_metrics
                    .events_matched
                    .fetch_add(1, Ordering::Relaxed);
            }
            for handler in matched {
                if !action_metrics.watch_runtime_is_supervised() {
                    break;
                }
                tracing::info!(handler = %handler.name, "subscription event matched handler");
                let RiteAction::HttpPost {
                    url,
                    headers,
                    body_template,
                    body_json,
                } = &handler.action;
                match http_post_request(
                    &client,
                    url,
                    headers,
                    body_template.as_deref(),
                    body_json.as_ref(),
                    &event,
                ) {
                    Ok(request) => {
                        let Some(_permit) = action_metrics.authorize_action_dispatch() else {
                            break;
                        };
                        match request.send().await {
                            Ok(response) if response.status().is_success() => {
                                action_metrics
                                    .actions_succeeded
                                    .fetch_add(1, Ordering::Relaxed);
                                tracing::info!(handler = %handler.name, "subscription event action completed");
                            }
                            Ok(response) => {
                                action_metrics
                                    .actions_failed
                                    .fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(handler = %handler.name, status = %response.status(), "subscription event action returned failure status");
                            }
                            Err(_error) => {
                                action_metrics
                                    .actions_failed
                                    .fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(handler = %handler.name, "subscription event action request failed");
                            }
                        }
                    }
                    Err(error) => {
                        action_metrics
                            .actions_failed
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(handler = %handler.name, error = %error, "subscription event action request could not be built");
                    }
                }
            }
        }
    })
}

struct DurableWorkItem {
    receipt_id: String,
}

#[derive(Clone, Copy)]
enum ReconcileMode {
    Baseline,
    Recover,
}

struct RetainedSnapshotData {
    generation: u64,
    messages: Vec<serde_json::Value>,
}

#[allow(clippy::too_many_arguments)]
fn start_durable_iris_tasks(
    iris: IrisSource,
    receipts: Arc<ReceiptStore>,
    handlers: Arc<Vec<RiteHandler>>,
    client: reqwest::Client,
    metrics: Arc<Metrics>,
    watch_service: Option<Arc<WatchService>>,
    policy: DeliveryPolicy,
) -> Vec<tokio::task::JoinHandle<()>> {
    let (stream_sender, stream_receiver) = tokio::sync::mpsc::channel::<IrisStreamItem>(64);
    let (work_sender, work_receiver) = tokio::sync::mpsc::channel::<DurableWorkItem>(64);
    let (resume_sender, resume_receiver) = tokio::sync::watch::channel(receipts.checkpoint());
    let source_iris = iris.clone();
    let source_task = tokio::spawn(source_iris.subscribe_durable(stream_sender, resume_receiver));
    let ingress_task = spawn_durable_iris_ingress(
        iris,
        Arc::clone(&receipts),
        Arc::clone(&handlers),
        Arc::clone(&metrics),
        watch_service.clone(),
        work_sender.clone(),
        stream_receiver,
        resume_sender,
    );
    let action_task = spawn_durable_action(
        Arc::clone(&metrics),
        handlers.clone(),
        client,
        Arc::clone(&receipts),
        policy,
        work_sender.clone(),
        work_receiver,
    );
    let replay_task =
        spawn_pending_receipt_replay(receipts, handlers, metrics, watch_service, work_sender);
    vec![source_task, ingress_task, action_task, replay_task]
}

#[allow(clippy::too_many_arguments)]
fn start_durable_botsitter_tasks(
    botsitter: BotSitterSource,
    receipts: Arc<ReceiptStore>,
    handlers: Arc<Vec<RiteHandler>>,
    client: reqwest::Client,
    metrics: Arc<Metrics>,
    watch_service: Option<Arc<WatchService>>,
    policy: DeliveryPolicy,
) -> Vec<tokio::task::JoinHandle<()>> {
    let (stream_sender, stream_receiver) = tokio::sync::mpsc::channel::<BotSitterStreamItem>(64);
    let (work_sender, work_receiver) = tokio::sync::mpsc::channel::<DurableWorkItem>(64);
    let (resume_sender, resume_receiver) = tokio::sync::watch::channel(receipts.checkpoint());
    let source_task = tokio::spawn(botsitter.subscribe_durable(stream_sender, resume_receiver));
    let ingress_task = spawn_durable_botsitter_ingress(
        Arc::clone(&receipts),
        Arc::clone(&handlers),
        Arc::clone(&metrics),
        watch_service.clone(),
        work_sender.clone(),
        stream_receiver,
        resume_sender,
    );
    let action_task = spawn_durable_action(
        Arc::clone(&metrics),
        handlers.clone(),
        client,
        Arc::clone(&receipts),
        policy,
        work_sender.clone(),
        work_receiver,
    );
    let replay_task =
        spawn_pending_receipt_replay(receipts, handlers, metrics, watch_service, work_sender);
    vec![source_task, ingress_task, action_task, replay_task]
}

#[allow(clippy::too_many_arguments)]
fn spawn_durable_botsitter_ingress(
    receipts: Arc<ReceiptStore>,
    handlers: Arc<Vec<RiteHandler>>,
    metrics: Arc<Metrics>,
    watch_service: Option<Arc<WatchService>>,
    work_sender: tokio::sync::mpsc::Sender<DurableWorkItem>,
    mut stream_receiver: tokio::sync::mpsc::Receiver<BotSitterStreamItem>,
    resume: tokio::sync::watch::Sender<Option<String>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(item) = stream_receiver.recv().await {
            if !metrics.watch_runtime_is_supervised() {
                break;
            }
            match item {
                BotSitterStreamItem::Control(BotSitterControl::Degraded { reason }) => {
                    tracing::warn!(%reason, "BotSitter subscription entered a degraded state");
                    if let Err(error) = receipts.mark_degraded(&reason, None) {
                        tracing::error!(%error, "cannot persist BotSitter degraded state");
                    }
                }
                BotSitterStreamItem::Skipped { cursor } => {
                    if let Err(error) = receipts.advance_checkpoint(&cursor.to_string()) {
                        tracing::error!(%error, "cannot persist BotSitter checkpoint");
                        break;
                    }
                    resume.send_replace(Some(cursor.to_string()));
                }
                BotSitterStreamItem::Delivery(delivery) => {
                    let plan = match handler_plan(handlers.as_slice(), &delivery.event) {
                        Ok(plan) => plan,
                        Err(error) => {
                            tracing::error!(
                                %error,
                                change_id = %delivery.change_id,
                                "cannot pin BotSitter handler plan; checkpoint not advanced"
                            );
                            break;
                        }
                    };
                    let cursor = delivery.cursor.to_string();
                    match receipts.commit_message(
                        &delivery.change_id,
                        delivery.task_id.as_deref(),
                        Some(&cursor),
                        &delivery.event,
                        &plan,
                    ) {
                        Ok(CommitOutcome::Accepted) => {
                            resume.send_replace(Some(cursor));
                            metrics.events_received.fetch_add(1, Ordering::Relaxed);
                            if !plan.handlers.is_empty() {
                                metrics.events_matched.fetch_add(1, Ordering::Relaxed);
                            }
                            if let Err(error) = dispatch_durable_event(
                                &delivery.event,
                                watch_service.as_ref(),
                                &work_sender,
                                delivery.change_id.clone(),
                            )
                            .await
                            {
                                tracing::error!(%error, "BotSitter event dispatch failed");
                                break;
                            }
                        }
                        Ok(CommitOutcome::Duplicate) => {
                            tracing::info!(
                                change_id = %delivery.change_id,
                                disposition = receipts::DEDUPLICATED_DISPOSITION,
                                "BotSitter replay deduplicated without a second receipt"
                            );
                            resume.send_replace(Some(cursor));
                        }
                        Err(error) => {
                            tracing::error!(
                                %error,
                                "durable BotSitter receipt commit failed; checkpoint not advanced"
                            );
                            break;
                        }
                    }
                }
            }
        }
    })
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_lines)]
fn spawn_durable_iris_ingress(
    iris: IrisSource,
    receipts: Arc<ReceiptStore>,
    handlers: Arc<Vec<RiteHandler>>,
    metrics: Arc<Metrics>,
    watch_service: Option<Arc<WatchService>>,
    work_sender: tokio::sync::mpsc::Sender<DurableWorkItem>,
    mut stream_receiver: tokio::sync::mpsc::Receiver<IrisStreamItem>,
    resume: tokio::sync::watch::Sender<Option<String>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(item) = stream_receiver.recv().await {
            if !metrics.watch_runtime_is_supervised() {
                break;
            }
            match item {
                IrisStreamItem::Control(IrisControl::Degraded { reason }) => {
                    tracing::warn!(%reason, "Iris subscription entered a degraded state");
                    if let Err(error) = receipts.mark_degraded(&reason, None) {
                        tracing::error!(%error, "cannot persist Iris degraded state");
                    }
                }
                IrisStreamItem::Control(IrisControl::BufferOverflow) => {
                    tracing::error!(
                        "Iris live buffer overflowed; durable work is retained for reconciliation"
                    );
                    if let Err(error) = receipts.mark_degraded("inbox_live_buffer_overflow", None) {
                        tracing::error!(%error, "cannot persist Iris degraded state");
                    }
                }
                IrisStreamItem::Control(IrisControl::Ready {
                    registration_generation,
                }) => {
                    let baseline = !receipts.is_baseline_complete();
                    let recovery = receipts.degraded().is_some();
                    if !baseline && !recovery {
                        continue;
                    }
                    let mode = if baseline {
                        ReconcileMode::Baseline
                    } else {
                        ReconcileMode::Recover
                    };
                    match reconcile_retained(
                        &iris,
                        &receipts,
                        handlers.as_slice(),
                        &metrics,
                        watch_service.as_ref(),
                        &work_sender,
                        mode,
                        registration_generation,
                    )
                    .await
                    {
                        Ok(generation) => {
                            let cleared = if baseline {
                                receipts.clear_degraded(None)
                            } else {
                                receipts.clear_degraded(Some(generation))
                            };
                            if let Err(error) = cleared {
                                tracing::error!(%error, "cannot persist Iris recovery cursor");
                            }
                            tracing::info!(
                                generation,
                                mode = if baseline { "baseline" } else { "recovery" },
                                "Iris retained-history reconciliation completed"
                            );
                        }
                        Err(error) => {
                            tracing::error!(%error, "Iris retained-history reconciliation failed");
                            if let Err(store_error) = receipts.mark_degraded(
                                "retained_history_reconciliation_failed",
                                Some(&error),
                            ) {
                                tracing::error!(%store_error, "cannot persist Iris degraded state");
                            }
                        }
                    }
                }
                IrisStreamItem::Delivery(delivery) => {
                    if is_outbound_delivery(&delivery.event) {
                        continue;
                    }
                    let plan = match handler_plan(handlers.as_slice(), &delivery.event) {
                        Ok(plan) => plan,
                        Err(error) => {
                            tracing::error!(
                                %error,
                                message_id = %delivery.message_id,
                                "cannot pin Iris handler plan; checkpoint not advanced"
                            );
                            break;
                        }
                    };
                    let thread_id = delivery_thread_id(&delivery.event);
                    match receipts.commit_message(
                        &delivery.message_id,
                        thread_id.as_deref(),
                        delivery.cursor.as_deref(),
                        &delivery.event,
                        &plan,
                    ) {
                        Ok(CommitOutcome::Accepted) => {
                            if let Some(cursor) = &delivery.cursor {
                                resume.send_replace(Some(cursor.clone()));
                            }
                            metrics.events_received.fetch_add(1, Ordering::Relaxed);
                            if !plan.handlers.is_empty() {
                                metrics.events_matched.fetch_add(1, Ordering::Relaxed);
                            }
                            if let Err(error) = dispatch_durable_event(
                                &delivery.event,
                                watch_service.as_ref(),
                                &work_sender,
                                delivery.message_id.clone(),
                            )
                            .await
                            {
                                tracing::error!(%error, "subscription event dispatch failed");
                                break;
                            }
                        }
                        Ok(CommitOutcome::Duplicate) => {
                            tracing::info!(
                                message_id = %delivery.message_id,
                                disposition = receipts::DEDUPLICATED_DISPOSITION,
                                "Iris replay deduplicated without a second receipt"
                            );
                            if let Some(cursor) = &delivery.cursor {
                                resume.send_replace(Some(cursor.clone()));
                            }
                        }
                        Err(error) => {
                            tracing::error!(
                                %error,
                                "durable Iris receipt commit failed; checkpoint not advanced"
                            );
                            break;
                        }
                    }
                }
            }
        }
    })
}

fn pinned_handlers_or_block<'a>(
    handlers: &'a [RiteHandler],
    receipts: &ReceiptStore,
    receipt_id: &str,
    plan: &HandlerPlan,
) -> Option<Vec<&'a RiteHandler>> {
    match resolve_planned_handlers(handlers, plan) {
        Ok(matched) => Some(matched),
        Err(reason) => {
            tracing::error!(
                receipt = %receipt_id,
                %reason,
                "pinned handler configuration no longer matches; receipt retained"
            );
            if let Err(error) = receipts.mark_blocked(receipt_id, &reason) {
                tracing::error!(
                    %error,
                    receipt = %receipt_id,
                    "cannot persist blocked receipt"
                );
            }
            None
        }
    }
}

fn spawn_pending_receipt_replay(
    receipts: Arc<ReceiptStore>,
    handlers: Arc<Vec<RiteHandler>>,
    metrics: Arc<Metrics>,
    watch_service: Option<Arc<WatchService>>,
    work_sender: tokio::sync::mpsc::Sender<DurableWorkItem>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let pending = receipts.pending();
        if pending.is_empty() {
            return;
        }
        tracing::info!(
            count = pending.len(),
            "replaying pending receipts from durable state"
        );
        for receipt in pending {
            if !metrics.watch_runtime_is_supervised() {
                return;
            }
            let PendingReceipt {
                message_id,
                event,
                plan,
            } = receipt;
            if pinned_handlers_or_block(handlers.as_slice(), &receipts, &message_id, &plan)
                .is_none()
            {
                continue;
            }
            metrics.events_received.fetch_add(1, Ordering::Relaxed);
            if !plan.handlers.is_empty() {
                metrics.events_matched.fetch_add(1, Ordering::Relaxed);
            }
            match dispatch_durable_event(
                &event,
                watch_service.as_ref(),
                &work_sender,
                message_id.clone(),
            )
            .await
            {
                Ok(()) => {}
                Err(error) => {
                    tracing::error!(%error, receipt = %message_id, "pending receipt replay stopped");
                    return;
                }
            }
        }
    })
}

async fn dispatch_durable_event(
    event: &RiteEvent,
    watch_service: Option<&Arc<WatchService>>,
    work_sender: &tokio::sync::mpsc::Sender<DurableWorkItem>,
    receipt_id: String,
) -> Result<(), String> {
    if let Some(watches) = watch_service
        && watches.observe(event).is_err()
    {
        return Err("watch observation failed".to_owned());
    }
    work_sender
        .send(DurableWorkItem { receipt_id })
        .await
        .map_err(|_| "action receiver stopped".to_owned())
}

fn spawn_durable_action(
    action_metrics: Arc<Metrics>,
    handlers: Arc<Vec<RiteHandler>>,
    client: reqwest::Client,
    receipts: Arc<ReceiptStore>,
    policy: DeliveryPolicy,
    work_sender: tokio::sync::mpsc::Sender<DurableWorkItem>,
    mut action_receiver: tokio::sync::mpsc::Receiver<DurableWorkItem>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(item) = action_receiver.recv().await {
            if !action_metrics.watch_runtime_is_supervised() {
                break;
            }
            let receipt_id = item.receipt_id;
            let authorize = || action_metrics.authorize_action_dispatch();
            match deliveries::dispatch_receipt(
                &receipts,
                handlers.as_slice(),
                &client,
                policy,
                &authorize,
                &receipt_id,
            )
            .await
            {
                Ok(report) => {
                    if report.matched > 0 {
                        tracing::info!(
                            receipt = %receipt_id,
                            matched = report.matched,
                            "subscription event matched durable handlers"
                        );
                    }
                    if report.accepted > 0 {
                        action_metrics
                            .actions_succeeded
                            .fetch_add(report.accepted as u64, Ordering::Relaxed);
                    }
                    let failed = report.retried + report.uncertain + report.terminal;
                    if failed > 0 {
                        action_metrics
                            .actions_failed
                            .fetch_add(failed as u64, Ordering::Relaxed);
                    }
                    if let Some(deadline) = report.next_retry_at_ms {
                        schedule_retry_wakeup(work_sender.clone(), receipt_id, deadline);
                    }
                }
                Err(error) => {
                    tracing::error!(
                        %error,
                        receipt = %receipt_id,
                        "durable delivery dispatch failed; receipt remains pending"
                    );
                }
            }
        }
    })
}

/// Re-enqueues a receipt when its earliest scheduled safe retry is due.
fn schedule_retry_wakeup(
    work_sender: tokio::sync::mpsc::Sender<DurableWorkItem>,
    receipt_id: String,
    deadline_ms: i64,
) {
    let delay_ms = deadline_ms.saturating_sub(receipts::now_millis()).max(0);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(u64::try_from(delay_ms).unwrap_or(0))).await;
        let _ = work_sender.send(DurableWorkItem { receipt_id }).await;
    });
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_retained(
    iris: &IrisSource,
    receipts: &ReceiptStore,
    handlers: &[RiteHandler],
    metrics: &Metrics,
    watch_service: Option<&Arc<WatchService>>,
    work_sender: &tokio::sync::mpsc::Sender<DurableWorkItem>,
    mode: ReconcileMode,
    required_generation: u64,
) -> Result<u64, String> {
    let snapshot =
        open_retained_snapshot(iris, receipts.max_receipts(), required_generation).await?;
    match mode {
        ReconcileMode::Baseline => {
            let mut records = Vec::new();
            for message in &snapshot.messages {
                let (Some(message_id), thread_id) = retained_message_identity(message) else {
                    continue;
                };
                records.push(receipts::BaselineRecord {
                    message_id: message_id.to_owned(),
                    thread_id,
                });
            }
            receipts
                .commit_baseline(&records, snapshot.generation)
                .map_err(|error| format!("baseline receipt commit failed: {error}"))?;
            tracing::info!(
                count = records.len(),
                generation = snapshot.generation,
                "recorded Iris retained-history baseline"
            );
        }
        ReconcileMode::Recover => {
            let mut messages = snapshot.messages;
            messages.sort_by(|left, right| {
                let left_key = (
                    left.get("timestamp").and_then(serde_json::Value::as_str),
                    left.get("id").and_then(serde_json::Value::as_str),
                );
                let right_key = (
                    right.get("timestamp").and_then(serde_json::Value::as_str),
                    right.get("id").and_then(serde_json::Value::as_str),
                );
                left_key.cmp(&right_key)
            });
            let mut dispatched = 0_usize;
            for message in messages {
                let (Some(message_id), thread_id) = retained_message_identity(&message) else {
                    continue;
                };
                if receipts.has_receipt(message_id) {
                    continue;
                }
                let event = IrisSource::parse_message(&message.to_string())
                    .map_err(|error| format!("retained message parse failed: {error}"))?;
                let plan = handler_plan(handlers, &event)
                    .map_err(|error| format!("retained handler plan failed: {error}"))?;
                match receipts.commit_message(message_id, thread_id.as_deref(), None, &event, &plan)
                {
                    Ok(CommitOutcome::Accepted) => {
                        metrics.events_received.fetch_add(1, Ordering::Relaxed);
                        dispatch_durable_event(
                            &event,
                            watch_service,
                            work_sender,
                            message_id.to_owned(),
                        )
                        .await?;
                        dispatched += 1;
                    }
                    Ok(CommitOutcome::Duplicate) => {}
                    Err(error) => {
                        return Err(format!(
                            "receipt commit during reconciliation failed: {error}"
                        ));
                    }
                }
            }
            tracing::info!(
                count = dispatched,
                generation = snapshot.generation,
                "recovered Iris retained history"
            );
        }
    }
    Ok(snapshot.generation)
}

async fn open_retained_snapshot(
    iris: &IrisSource,
    max_messages: usize,
    required_generation: u64,
) -> Result<RetainedSnapshotData, String> {
    let mut last_error = String::new();
    for _attempt in 0..3 {
        match collect_retained_snapshot(iris, max_messages).await {
            Ok(snapshot) if snapshot.generation >= required_generation => return Ok(snapshot),
            Ok(snapshot) => {
                last_error = format!(
                    "retained snapshot generation {} is behind the ready generation {required_generation}",
                    snapshot.generation
                );
            }
            Err(error) => last_error = error,
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Err(last_error)
}

async fn collect_retained_snapshot(
    iris: &IrisSource,
    max_messages: usize,
) -> Result<RetainedSnapshotData, String> {
    let mut generation = None;
    let mut thread_cursor = None;
    let mut threads = Vec::new();
    loop {
        let page = iris
            .retained_threads_page(200, thread_cursor.as_deref())
            .await
            .map_err(|error| format!("retained thread page failed: {error}"))?;
        ensure_recoverable_coverage(&page.coverage)?;
        generation.get_or_insert(page.snapshot.commit_generation);
        for item in &page.items {
            if let Some(id) = item.get("id").and_then(serde_json::Value::as_str) {
                threads.push(id.to_owned());
            }
        }
        match page.next_cursor {
            Some(cursor) => thread_cursor = Some(cursor),
            None => break,
        }
    }
    let Some(generation) = generation else {
        return Err("retained history returned no thread pages".to_owned());
    };
    let mut messages = Vec::new();
    for thread_id in threads {
        let mut cursor = None;
        loop {
            let page = iris
                .retained_messages_page(&thread_id, 200, cursor.as_deref())
                .await
                .map_err(|error| format!("retained message page failed: {error}"))?;
            ensure_recoverable_coverage(&page.coverage)?;
            for item in page.items {
                if item
                    .get("is_outbound")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false)
                {
                    continue;
                }
                messages.push(item);
                if messages.len() > max_messages {
                    return Err("retained history exceeds the configured max_receipts".to_owned());
                }
            }
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
    }
    Ok(RetainedSnapshotData {
        generation,
        messages,
    })
}

fn ensure_recoverable_coverage(page: &RetainedCoverage) -> Result<(), String> {
    if page.is_complete() {
        return Ok(());
    }
    // `partial` with `source_limited` is the declared boundary of Iris-managed
    // ingest storage, not a gap in the committed ingest stream this consumer
    // reconciles. Every other non-complete declaration fails closed.
    if page.status == "partial" && page.reason.as_deref() == Some("source_limited") {
        return Ok(());
    }
    let reason = page.reason.as_deref().unwrap_or("no reason reported");
    Err(format!(
        "retained history coverage is {}: {reason}",
        page.status
    ))
}

fn retained_message_identity(message: &serde_json::Value) -> (Option<&str>, Option<String>) {
    let message_id = message
        .get("id")
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty());
    let thread_id = message
        .get("thread_id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    (message_id, thread_id)
}

fn delivery_thread_id(event: &RiteEvent) -> Option<String> {
    event
        .metadata
        .get("message")
        .and_then(|message| message.get("thread_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

fn is_outbound_delivery(event: &RiteEvent) -> bool {
    event
        .metadata
        .get("message")
        .and_then(|message| message.get("is_outbound"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use axum::{
        body::{Body, to_bytes},
        extract::State,
        http::{HeaderMap, Request, StatusCode, header},
        routing::post,
    };
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    use std::collections::BTreeSet;
    use tokio::io::AsyncWriteExt;
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::{Duration, timeout};
    use tower::ServiceExt;

    use super::*;

    struct GatedEventSource {
        metadata: rite_core::SourceMetadata,
        entered: mpsc::UnboundedSender<()>,
        release: tokio::sync::Mutex<Option<oneshot::Receiver<()>>>,
        parse_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl EventSource for GatedEventSource {
        fn metadata(&self) -> &rite_core::SourceMetadata {
            &self.metadata
        }

        async fn verify(
            &self,
            _headers: &[(String, String)],
            _body: &[u8],
        ) -> rite_core::Result<()> {
            let _ = self.entered.send(());
            self.release
                .lock()
                .await
                .take()
                .expect("test verification gate exists")
                .await
                .expect("test verification gate releases");
            Ok(())
        }

        async fn parse(
            &self,
            _headers: &[(String, String)],
            _body: &[u8],
        ) -> rite_core::Result<RiteEvent> {
            self.parse_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(RiteEvent {
                source: "github".into(),
                event_type: "push".into(),
                action: None,
                timestamp: chrono::DateTime::from_timestamp_millis(1).unwrap(),
                severity: rite_core::Severity::Info,
                title: "gated source event".into(),
                body: None,
                metadata: BTreeMap::new(),
            })
        }
    }

    fn signature(secret: &str, body: &[u8]) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("valid key");
        mac.update(body);
        format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
    }

    fn kuma_signature(secret: &str, body: &[u8]) -> String {
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("valid key");
        mac.update(body);
        STANDARD.encode(mac.finalize().into_bytes())
    }

    fn assert_status_schema(status: &serde_json::Value) {
        let object = status.as_object().expect("status is an object");
        let keys = object.keys().cloned().collect::<BTreeSet<_>>();
        let expected = [
            "actions_failed",
            "actions_succeeded",
            "deliveries",
            "durable_deliveries",
            "events_matched",
            "events_received",
            "handlers_loaded",
            "uptime_seconds",
        ]
        .into_iter()
        .map(String::from)
        .collect::<BTreeSet<_>>();
        assert_eq!(keys, expected);
        for (key, value) in object {
            match key.as_str() {
                "durable_deliveries" => assert!(value.is_boolean()),
                "deliveries" => {
                    let deliveries = value.as_object().expect("deliveries is an object");
                    let delivery_keys = [
                        "accepted",
                        "attempting",
                        "due_retry_wait",
                        "pending",
                        "pending_receipts",
                        "retry_wait",
                        "terminal",
                        "uncertain",
                    ]
                    .into_iter()
                    .map(String::from)
                    .collect::<BTreeSet<_>>();
                    assert_eq!(
                        deliveries.keys().cloned().collect::<BTreeSet<_>>(),
                        delivery_keys
                    );
                    assert!(
                        deliveries.values().all(serde_json::Value::is_u64),
                        "every delivery health value is a nonnegative integer: {status}"
                    );
                }
                _ => assert!(
                    value.is_u64(),
                    "every scalar status value is a nonnegative integer: {status}"
                ),
            }
        }
    }

    async fn capture_request(
        State(sender): State<mpsc::Sender<(HeaderMap, String)>>,
        headers: HeaderMap,
        body: String,
    ) -> StatusCode {
        sender
            .send((headers, body))
            .await
            .expect("test receiver open");
        StatusCode::NO_CONTENT
    }

    async fn receiver() -> (
        String,
        mpsc::Receiver<(HeaderMap, String)>,
        oneshot::Sender<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("receiver binds");
        let address = listener.local_addr().expect("receiver address");
        let (sender, receiver) = mpsc::channel(4);
        let (shutdown_sender, shutdown_receiver) = oneshot::channel();
        tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/capture", post(capture_request))
                    .with_state(sender),
            )
            .with_graceful_shutdown(async { _ = shutdown_receiver.await })
            .await
            .expect("receiver serves");
        });
        (
            format!("http://{address}/capture"),
            receiver,
            shutdown_sender,
        )
    }

    fn github_push_body() -> &'static [u8] {
        br#"{"ref":"refs/heads/main","repository":{"name":"rite"}}"#
    }

    #[test]
    fn validation_reports_invalid_configuration() {
        let config = load_config(
            "[[rites]]\nname = \"duplicate\"\nsource = \"missing\"\naction = { type = \"http_post\", url = \"http://example.test\" }\n\n[[rites]]\nname = \"duplicate\"\nsource = \"github\"\naction = { type = \"http_post\", url = \"http://example.test\" }\n\n[sources.iris]\nenabled = true\nbase_url = \"  \"\n",
        )
        .expect("config parses");
        let diagnostics = validate(&config);
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message.contains("unknown source"))
        );
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message.contains("duplicate handler"))
        );
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message.contains("empty base_url"))
        );
        assert!(
            diagnostics
                .iter()
                .all(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
        );
    }

    #[test]
    fn validation_warns_when_no_handlers_are_configured() {
        let diagnostics = validate(&RiteConfig::default());
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].level, DiagnosticLevel::Warning);
        assert!(diagnostics[0].message.contains("no handlers"));
        assert_eq!(
            startup_summary(&RiteConfig::default()),
            "rite: 1 sources (1 enabled), 0 handlers loaded"
        );
    }

    #[tokio::test]
    async fn health_and_github_ingress_work() {
        let state = configured_state("secret", RiteConfig::default()).expect("valid state");
        let app = app(state);
        let health = app
            .clone()
            .oneshot(
                Request::get("/health")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(health.status(), StatusCode::OK);

        let before = app
            .clone()
            .oneshot(
                Request::get("/status")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(before.status(), StatusCode::OK);
        assert!(
            before
                .headers()
                .get(header::CONTENT_TYPE)
                .expect("JSON content type")
                .to_str()
                .expect("valid content type")
                .starts_with("application/json")
        );
        let before = to_bytes(before.into_body(), usize::MAX)
            .await
            .expect("body");
        let before: serde_json::Value = serde_json::from_slice(&before).expect("json");
        assert_status_schema(&before);
        assert_eq!(before["events_received"], 0);
        assert_eq!(before["events_matched"], 0);
        assert_eq!(before["actions_succeeded"], 0);
        assert_eq!(before["actions_failed"], 0);
        assert_eq!(before["handlers_loaded"], 0);

        let body = br#"{"ref":"refs/heads/main","repository":{"name":"rite"}}"#;
        let response = app
            .clone()
            .oneshot(
                Request::post("/event/github")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("X-GitHub-Event", "push")
                    .header("X-Hub-Signature-256", signature("secret", body))
                    .body(Body::from(body.as_slice()))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert!(
            std::str::from_utf8(&bytes)
                .expect("utf8")
                .contains("GitHub push to rite")
        );

        let status = app
            .oneshot(
                Request::get("/status")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(status.status(), StatusCode::OK);
        let status = to_bytes(status.into_body(), usize::MAX)
            .await
            .expect("body");
        let status: serde_json::Value = serde_json::from_slice(&status).expect("json");
        assert_status_schema(&status);
        assert_eq!(status["events_received"], 1);
        assert_eq!(status["events_matched"], 0);
        assert_eq!(status["actions_succeeded"], 0);
        assert_eq!(status["actions_failed"], 0);
        assert_eq!(status["handlers_loaded"], 0);
    }

    #[tokio::test]
    async fn generated_status_route_and_shared_dispatch_report_same_live_metrics() {
        let config = load_config(
            "[[rites]]\nname = \"status-handler\"\nsource = \"github\"\nmatch = { event_type = \"push\" }\naction = { type = \"http_post\", url = \"http://127.0.0.1:9\" }\n",
        )
        .expect("config parses");
        let state = configured_state("secret", config).expect("state configures");
        state
            .metrics
            .events_received
            .store(7, std::sync::atomic::Ordering::Relaxed);
        state
            .metrics
            .events_matched
            .store(5, std::sync::atomic::Ordering::Relaxed);
        state
            .metrics
            .actions_succeeded
            .store(3, std::sync::atomic::Ordering::Relaxed);
        state
            .metrics
            .actions_failed
            .store(2, std::sync::atomic::Ordering::Relaxed);

        let dispatched = crate::dispatch::execute_operation(
            &state,
            "get_status",
            crate::dispatch::OperationInput::default(),
        )
        .await
        .expect("generated operation succeeds");
        assert_status_schema(&dispatched);

        let response = app(state.clone())
            .oneshot(
                Request::get("/status")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .expect("JSON content type")
                .to_str()
                .expect("valid content type")
                .starts_with("application/json")
        );
        let response = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let routed: serde_json::Value = serde_json::from_slice(&response).expect("json");
        assert_status_schema(&routed);

        for field in [
            "events_received",
            "events_matched",
            "actions_succeeded",
            "actions_failed",
            "handlers_loaded",
        ] {
            assert_eq!(routed[field], dispatched[field], "field {field}");
        }
        let dispatched_uptime = dispatched["uptime_seconds"]
            .as_u64()
            .expect("dispatch uptime is an integer");
        let routed_uptime = routed["uptime_seconds"]
            .as_u64()
            .expect("route uptime is an integer");
        assert!(
            routed_uptime >= dispatched_uptime,
            "uptime can advance between snapshots"
        );
        assert_eq!(routed["events_received"], 7);
        assert_eq!(routed["events_matched"], 5);
        assert_eq!(routed["actions_succeeded"], 3);
        assert_eq!(routed["actions_failed"], 2);
        assert_eq!(routed["handlers_loaded"], 1);
    }

    #[test]
    fn status_route_is_generated_and_health_is_the_only_handwritten_app_route() {
        let status_routes = crate::dispatch::generated::GENERATED_ROUTES
            .iter()
            .filter(|route| route.name == "get_status")
            .collect::<Vec<_>>();
        assert_eq!(status_routes.len(), 1);
        assert_eq!(status_routes[0].method, "GET");
        assert_eq!(status_routes[0].path, "/status");

        let source = include_str!("lib.rs");
        let app_body = source
            .split("pub fn app")
            .nth(1)
            .and_then(|remainder| remainder.split("/// Parse handler configuration").next())
            .expect("app body remains delimited by its following API docs");
        assert!(app_body.contains(".route(\"/health\", get(health))"));
        assert_eq!(
            app_body.matches(".route(").count(),
            1,
            "only /health may be registered by hand"
        );
        let status_registration = format!(".route(\"/{}", "status");
        assert!(
            !app_body.contains(&status_registration),
            "/status must remain owned by generated routing"
        );
    }

    #[tokio::test]
    async fn uptime_kuma_ingress_requires_signature_and_acks_valid_heartbeats() {
        let config =
            load_config("[sources.uptime_kuma]\nenabled = true\nsecret = \"kuma-secret\"\n")
                .expect("config parses");
        let app = app(configured_state("github-secret", config).expect("valid state"));
        let body = br#"{"monitor":{"id":7,"name":"API"},"heartbeat":{"status":0,"msg":"connection refused"}}"#;
        let response = app
            .clone()
            .oneshot(
                Request::post("/event/uptime_kuma")
                    .header("Signature", kuma_signature("kuma-secret", body))
                    .body(Body::from(body.as_slice()))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert!(
            std::str::from_utf8(&bytes)
                .expect("utf8")
                .contains("uptime_kuma")
        );

        let rejected = app
            .oneshot(
                Request::post("/event/uptime_kuma")
                    .body(Body::from(body.as_slice()))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    }

    async fn hold_action_until_released(
        State((notifications, release)): State<(
            mpsc::UnboundedSender<()>,
            tokio::sync::watch::Receiver<bool>,
        )>,
    ) -> StatusCode {
        notifications
            .send(())
            .expect("action test receiver is open");
        let mut release = release;
        while !*release.borrow() {
            if release.changed().await.is_err() {
                break;
            }
        }
        StatusCode::NO_CONTENT
    }

    fn watch_ingress_config(action_url: &str, state_path: PathBuf) -> RiteConfig {
        let action = RiteAction::HttpPost {
            url: url::Url::parse(action_url).unwrap(),
            headers: BTreeMap::new(),
            body_template: None,
            body_json: None,
        };
        let matcher = BTreeMap::from([(
            "event_type".to_owned(),
            rite_core::MatchValue::String("push".to_owned()),
        )]);
        RiteConfig {
            rites: vec![RiteHandler {
                name: "slow-handler".into(),
                source: "github".into(),
                matcher: matcher.clone(),
                action: action.clone(),
            }],
            watches: vec![RiteWatch {
                name: "ingress-watch".into(),
                watch_source: vec!["github".into()],
                matcher,
                window_secs: 60,
                action,
            }],
            watch_state: Some(WatchStateConfig { path: state_path }),
            sources: SourcesConfig::default(),
        }
    }

    #[tokio::test]
    async fn serve_refuses_configured_watches_without_prebind_initialization() {
        let state_path = std::env::temp_dir().join(format!(
            "rite-watch-uninitialized-{}.json",
            std::process::id()
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = configured_state(
            "synthetic-secret",
            watch_ingress_config("http://127.0.0.1:9/action", state_path.clone()),
        )
        .unwrap();

        let result = timeout(Duration::from_millis(100), serve(listener, state)).await;
        assert!(matches!(
            result,
            Ok(Err(message)) if message.contains("watch coordinator")
        ));
        assert!(!state_path.exists());
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
    }

    #[tokio::test]
    async fn public_app_refuses_configured_watches_without_supervision() {
        let state_path = std::env::temp_dir().join(format!(
            "rite-watch-app-unsupervised-{}.json",
            std::process::id()
        ));
        let state = configured_state(
            "synthetic-secret",
            watch_ingress_config("http://127.0.0.1:9/action", state_path),
        )
        .unwrap();
        let response = app(state)
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn raw_event_dispatch_refuses_configured_watches_without_supervision() {
        let state_path = std::env::temp_dir().join(format!(
            "rite-watch-dispatch-unsupervised-{}.json",
            std::process::id()
        ));
        let state = configured_state(
            "synthetic-secret",
            watch_ingress_config("http://127.0.0.1:9/action", state_path),
        )
        .unwrap();
        let response = dispatch::execute_raw_operation_http(
            &state,
            "receive_event",
            dispatch::generated::GeneratedRawOperationInput {
                path: std::collections::BTreeMap::from([("source".into(), "github".into())]),
                ..Default::default()
            },
        )
        .await;

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn fatal_admission_rejects_already_admitted_and_future_webhooks() {
        let state_path = std::env::temp_dir().join(format!(
            "rite-watch-fatal-admission-{}.json",
            std::process::id()
        ));
        let mut state = configured_state(
            "synthetic-secret",
            watch_ingress_config("http://127.0.0.1:9/action", state_path.clone()),
        )
        .unwrap();
        initialize_watch_service(&mut state).unwrap();
        state
            .metrics
            .watch_supervisor_active
            .store(true, Ordering::Release);
        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
        let (release_tx, release_rx) = oneshot::channel();
        let source = Arc::new(GatedEventSource {
            metadata: rite_core::SourceMetadata {
                id: "github",
                name: "gated synthetic source",
                capabilities: &[],
            },
            entered: entered_tx,
            release: tokio::sync::Mutex::new(Some(release_rx)),
            parse_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let source_for_state: Arc<dyn EventSource> = source.clone();
        state.sources = Arc::new(BTreeMap::from([("github".to_owned(), source_for_state)]));
        let router = app(state.clone());
        let request_state = state.clone();
        let request = tokio::spawn(async move {
            dispatch::execute_raw_operation_http(
                &request_state,
                "receive_event",
                dispatch::generated::GeneratedRawOperationInput {
                    path: BTreeMap::from([("source".into(), "github".into())]),
                    ..Default::default()
                },
            )
            .await
        });
        entered_rx
            .recv()
            .await
            .expect("request passes the initial dispatch gate");
        state.metrics.watch_service.get().unwrap().signal_fatal();
        release_tx.send(()).expect("verification gate releases");

        let response = request.await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            source
                .parse_calls
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "fatal state is checked again after asynchronous source verification"
        );
        let response = dispatch::execute_raw_operation_http(
            &state,
            "receive_event",
            dispatch::generated::GeneratedRawOperationInput {
                path: BTreeMap::from([("source".into(), "github".into())]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let response = router
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        drop(state);
        std::fs::remove_file(&state_path).unwrap();
        std::fs::remove_file(format!("{}.lock", state_path.display())).unwrap();
    }

    #[tokio::test]
    async fn cancelling_watch_supervisor_clears_shared_readiness() {
        let state_path = std::env::temp_dir().join(format!(
            "rite-watch-supervisor-cancel-{}.json",
            std::process::id()
        ));
        let mut state = configured_state(
            "synthetic-secret",
            watch_ingress_config("http://127.0.0.1:9/action", state_path.clone()),
        )
        .unwrap();
        initialize_watch_service(&mut state).unwrap();
        let retained = state.clone();
        let metrics = Arc::clone(&state.metrics);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let serving = tokio::spawn(serve(listener, state));
        timeout(Duration::from_secs(1), async {
            while !metrics.watch_supervisor_active.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("supervisor starts");

        serving.abort();
        assert!(serving.await.unwrap_err().is_cancelled());
        assert!(!metrics.watch_supervisor_active.load(Ordering::Acquire));
        let response = app(retained.clone())
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let response = dispatch::execute_raw_operation_http(
            &retained,
            "receive_event",
            dispatch::generated::GeneratedRawOperationInput {
                path: std::collections::BTreeMap::from([("source".into(), "github".into())]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        drop(retained);
        drop(metrics);
        std::fs::remove_file(&state_path).unwrap();
        std::fs::remove_file(format!("{}.lock", state_path.display())).unwrap();
    }

    #[tokio::test]
    async fn supervisor_guard_aborts_owned_subscription_tasks() {
        let task = tokio::spawn(std::future::pending::<()>());
        let abort = task.abort_handle();
        let guard = WatchSupervisorGuard {
            metrics: Arc::new(Metrics::default()),
            tasks: vec![task],
        };
        drop(guard);

        timeout(Duration::from_secs(1), async {
            while !abort.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscription task aborts with its supervisor");
    }

    fn signed_github_push(secret: &str, body: &[u8]) -> Request<Body> {
        Request::post("/event/github")
            .header("X-GitHub-Event", "push")
            .header("X-Hub-Signature-256", signature(secret, body))
            .body(Body::from(body.to_vec()))
            .unwrap()
    }

    #[tokio::test]
    async fn authenticated_webhook_persists_heartbeat_while_prior_action_is_blocked() {
        use std::os::unix::fs::MetadataExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let action_url = format!("http://{}/action", listener.local_addr().unwrap());
        let (notifications_tx, mut notifications_rx) = mpsc::unbounded_channel();
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let receiver = Router::new()
            .route("/action", post(hold_action_until_released))
            .with_state((notifications_tx, release_rx));
        let receiver_task = tokio::spawn(async move {
            axum::serve(listener, receiver).await.unwrap();
        });

        let state_path =
            std::env::temp_dir().join(format!("rite-watch-ingress-{}.json", std::process::id()));
        let mut state = configured_state(
            "synthetic-webhook-secret",
            watch_ingress_config(&action_url, state_path.clone()),
        )
        .unwrap();
        initialize_watch_service(&mut state).unwrap();
        state
            .metrics
            .watch_supervisor_active
            .store(true, Ordering::Release);
        let webhook = app(state);
        let body = br#"{"ref":"refs/heads/main","repository":{"name":"rite"}}"#;

        let first = tokio::spawn({
            let webhook = webhook.clone();
            let request = signed_github_push("synthetic-webhook-secret", body);
            async move { webhook.oneshot(request).await.unwrap() }
        });
        notifications_rx.recv().await.unwrap();
        let first_inode = std::fs::metadata(&state_path).unwrap().ino();
        assert!(
            std::fs::read_to_string(&state_path)
                .unwrap()
                .contains("last_seen_utc_ms")
        );

        let invalid_app = webhook.clone();
        let second_request = signed_github_push("synthetic-webhook-secret", body);
        let second = tokio::spawn(async move { webhook.oneshot(second_request).await.unwrap() });
        notifications_rx.recv().await.unwrap();
        let second_inode = std::fs::metadata(&state_path).unwrap().ino();
        assert_ne!(
            first_inode, second_inode,
            "second admission was durably replaced"
        );
        let saved = std::fs::read_to_string(&state_path).unwrap();
        assert!(!saved.contains("refs/heads/main"));
        assert!(!saved.contains("synthetic-webhook-secret"));

        let invalid_body = br#"{"ref":"refs/heads/invalid","repository":{"name":"rite"}}"#;
        let before_invalid = std::fs::metadata(&state_path).unwrap().ino();
        let invalid = invalid_app
            .oneshot(
                Request::post("/event/github")
                    .header("X-GitHub-Event", "push")
                    .header(
                        "X-Hub-Signature-256",
                        signature("wrong-secret", invalid_body),
                    )
                    .body(Body::from(invalid_body.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(invalid.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            std::fs::metadata(&state_path).unwrap().ino(),
            before_invalid,
            "untrusted webhook input must not be admitted as a heartbeat"
        );

        release_tx.send(true).unwrap();
        assert_eq!(first.await.unwrap().status(), StatusCode::ACCEPTED);
        assert_eq!(second.await.unwrap().status(), StatusCode::ACCEPTED);
        receiver_task.abort();
        let _ = receiver_task.await;
        let lock_path = state_path.with_file_name(format!(
            "{}.lock",
            state_path.file_name().unwrap().to_string_lossy()
        ));
        std::fs::remove_file(state_path).unwrap();
        std::fs::remove_file(lock_path).unwrap();
    }

    #[tokio::test]
    async fn invalid_signature_is_unauthorized() {
        let state = configured_state("secret", RiteConfig::default()).expect("valid state");
        let app = app(state);
        let body = br#"{"ref":"refs/heads/main","repository":{"name":"rite"}}"#;
        let response = app
            .oneshot(
                Request::post("/event/github")
                    .header("X-GitHub-Event", "push")
                    .header("X-Hub-Signature-256", signature("wrong", body))
                    .body(Body::from(body.as_slice()))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn unknown_source_is_not_found() {
        let state = configured_state("secret", RiteConfig::default()).expect("valid state");
        let app = app(state);
        let body = br#"{"ref":"refs/heads/main","repository":{"name":"rite"}}"#;
        let response = app
            .oneshot(
                Request::post("/event/gitlab")
                    .header("X-GitHub-Event", "push")
                    .header("X-Hub-Signature-256", signature("secret", body))
                    .body(Body::from(body.as_slice()))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn malformed_event_is_bad_request() {
        let state = configured_state("secret", RiteConfig::default()).expect("valid state");
        let app = app(state);
        let body = b"not json at all";
        let response = app
            .oneshot(
                Request::post("/event/github")
                    .header("X-GitHub-Event", "push")
                    .header("X-Hub-Signature-256", signature("secret", body))
                    .body(Body::from(body.as_slice()))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn webhook_actions_send_headers_template_content_types_and_legacy_json() {
        let (url, mut captured, shutdown) = receiver().await;
        let config = load_config(&format!(
            "[[rites]]\nname = \"plain\"\nsource = \"github\"\nmatch = {{ event_type = \"push\" }}\naction = {{ type = \"http_post\", url = \"{url}\", headers = {{ x_action = \"webhook\" }}, body_template = \"{{{{source}}}}:{{{{event_type}}}}\" }}\n\n[[rites]]\nname = \"explicit\"\nsource = \"github\"\nmatch = {{ event_type = \"push\" }}\naction = {{ type = \"http_post\", url = \"{url}\", headers = {{ \"content-type\" = \"application/custom\" }}, body_template = \"explicit\" }}\n\n[[rites]]\nname = \"legacy\"\nsource = \"github\"\nmatch = {{ event_type = \"push\" }}\naction = {{ type = \"http_post\", url = \"{url}\" }}"
        ))
        .expect("config parses");
        let app = app(configured_state("secret", config).expect("state configures"));
        let body = github_push_body();
        let response = app
            .oneshot(
                Request::post("/event/github")
                    .header("X-GitHub-Event", "push")
                    .header("X-Hub-Signature-256", signature("secret", body))
                    .body(Body::from(body))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::ACCEPTED);

        let (plain_headers, plain_body) = timeout(Duration::from_secs(1), captured.recv())
            .await
            .expect("plain action arrives")
            .expect("plain request captured");
        assert_eq!(plain_headers["x_action"], "webhook");
        assert_eq!(plain_headers[header::CONTENT_TYPE], "text/plain");
        assert_eq!(plain_body, "github:push");

        let (explicit_headers, explicit_body) = timeout(Duration::from_secs(1), captured.recv())
            .await
            .expect("explicit action arrives")
            .expect("explicit request captured");
        assert_eq!(explicit_headers[header::CONTENT_TYPE], "application/custom");
        assert_eq!(explicit_body, "explicit");

        let (legacy_headers, legacy_body) = timeout(Duration::from_secs(1), captured.recv())
            .await
            .expect("legacy action arrives")
            .expect("legacy request captured");
        assert_eq!(legacy_headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&legacy_body).expect("legacy JSON")["source"],
            "github"
        );
        shutdown.send(()).expect("receiver shuts down");
    }

    #[tokio::test]
    async fn webhook_structured_json_preserves_adversarial_text_and_fails_closed_on_missing_data() {
        let (action_url, mut captured, shutdown) = receiver().await;
        let config_text = r#"[sources.uptime_kuma]
enabled = true
secret = "kuma-secret"

[[rites]]
name = "structured-send"
source = "uptime_kuma"
match = { event_type = "heartbeat" }
action = { type = "http_post", url = "__ACTION_URL__", body_json = { body = "{{body}}", nested = { enabled = true, count = 4 }, provider = "telegram.synthetic" } }
"#
        .replace("__ACTION_URL__", &action_url);
        let config = load_config(&config_text).expect("structured action config parses");
        let state = configured_state("github-secret", config).expect("state configures");
        let valid_app = app(state.clone());
        let adversarial = "quotes: \"; slash: \\; newline:\n tab:\t Unicode: 雪; delimiters: {{title}} }}; injection: \"},\"provider\":\"evil\"";
        let body = serde_json::to_vec(&serde_json::json!({
            "monitor": { "id": 8, "name": "API" },
            "heartbeat": { "status": 0, "msg": adversarial }
        }))
        .expect("synthetic heartbeat serializes");
        let response = valid_app
            .oneshot(
                Request::post("/event/uptime_kuma")
                    .header("Signature", kuma_signature("kuma-secret", &body))
                    .body(Body::from(body))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::ACCEPTED);

        let (headers, captured_body) = timeout(Duration::from_secs(1), captured.recv())
            .await
            .expect("structured action arrives")
            .expect("request captured");
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        let json: serde_json::Value =
            serde_json::from_str(&captured_body).expect("receiver parses complete JSON");
        assert_eq!(json["body"], adversarial);
        assert_eq!(json["provider"], "telegram.synthetic");
        assert_eq!(
            json["nested"],
            serde_json::json!({ "enabled": true, "count": 4 })
        );
        assert_eq!(state.metrics.actions_succeeded.load(Ordering::Relaxed), 1);

        let missing_config = load_config(&format!(
            "[sources.uptime_kuma]\nenabled = true\nsecret = \"kuma-secret\"\n\n[[rites]]\nname = \"missing-body\"\nsource = \"uptime_kuma\"\nmatch = {{ event_type = \"heartbeat\" }}\naction = {{ type = \"http_post\", url = \"{action_url}\", body_json = {{ body = \"{{{{body}}}}\" }} }}"
        ))
        .expect("missing-data action config parses");
        let missing_state = configured_state("github-secret", missing_config)
            .expect("missing-data state configures");
        let missing_app = app(missing_state.clone());
        let no_message = serde_json::to_vec(&serde_json::json!({
            "monitor": { "id": 9, "name": "API" },
            "heartbeat": { "status": 0 }
        }))
        .expect("synthetic heartbeat serializes");
        let response = missing_app
            .oneshot(
                Request::post("/event/uptime_kuma")
                    .header("Signature", kuma_signature("kuma-secret", &no_message))
                    .body(Body::from(no_message))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(
            missing_state.metrics.actions_failed.load(Ordering::Relaxed),
            1
        );
        assert!(
            timeout(Duration::from_millis(100), captured.recv())
                .await
                .is_err()
        );
        shutdown.send(()).expect("receiver shuts down");
    }

    #[tokio::test]
    async fn generated_handler_views_round_trip_structured_body_json() {
        let config = load_config(
            r#"[[rites]]
name = "structured-view"
source = "github"
action = { type = "http_post", url = "https://example.test/hook", body_json = { body = "{{title}}", provider = "telegram.synthetic" } }
"#,
        )
        .expect("structured config parses");
        let app = app(configured_state("secret", config).expect("state configures"));
        let listed = app
            .clone()
            .oneshot(
                Request::get("/handlers")
                    .body(Body::empty())
                    .expect("list request"),
            )
            .await
            .expect("list response");
        assert_eq!(listed.status(), StatusCode::OK);
        let listed_body = to_bytes(listed.into_body(), usize::MAX)
            .await
            .expect("list body");
        let listed_json: serde_json::Value =
            serde_json::from_slice(&listed_body).expect("list response is JSON");
        let expected = serde_json::json!({ "body": "{{title}}", "provider": "telegram.synthetic" });
        assert_eq!(listed_json[0]["action"]["body_json"], expected);

        let fetched = app
            .oneshot(
                Request::get("/handlers/structured-view")
                    .body(Body::empty())
                    .expect("get request"),
            )
            .await
            .expect("get response");
        assert_eq!(fetched.status(), StatusCode::OK);
        let fetched_body = to_bytes(fetched.into_body(), usize::MAX)
            .await
            .expect("get body");
        let fetched_json: serde_json::Value =
            serde_json::from_slice(&fetched_body).expect("get response is JSON");
        assert_eq!(fetched_json["action"]["body_json"], expected);
    }

    #[test]
    fn structured_config_errors_are_value_free_at_the_production_load_boundary() {
        let config = r#"[[rites]]
name = "structured"
source = "github"
action = { type = "http_post", url = "https://example.test/hook?token=PRIVATE_CONFIG_TOKEN", body_json = { private = "PRIVATE_BODY_SENTINEL", timestamp = 2026-10-13 } }
"#;
        let error = load_config(config).expect_err("TOML datetimes are not JSON values");
        let displayed = error.to_string();
        assert!(displayed.contains("TOML datetime"));
        assert!(!displayed.contains("PRIVATE_CONFIG_TOKEN"));
        assert!(!displayed.contains("PRIVATE_BODY_SENTINEL"));
    }

    #[test]
    fn structured_policy_violations_fail_during_production_config_loading() {
        let invalid_action_fields = [
            r#"body_template = "legacy", body_json = { body = "fixed" }"#,
            r#"body_json = { body = "{{unknown_PRIVATE_BODY_SENTINEL}}" }"#,
            r#"body_json = { body = "unclosed {{body" }"#,
            r#"headers = { "Content-Type" = "text/plain" }, body_json = { body = "fixed" }"#,
            r#"headers = { "Content-Type" = "application/json; charset=latin1" }, body_json = { body = "fixed" }"#,
            r#"headers = { "Content-Type" = "application/json", "content-type" = "application/json" }, body_json = { body = "fixed" }"#,
            r#"body_json = { private = "PRIVATE_BODY_SENTINEL", timestamp = 2026-10-13 }"#,
            "body_json = nan",
        ];
        let template = r#"[[rites]]
name = "invalid-structured"
source = "github"
action = { type = "http_post", url = "https://example.test/hook?token=PRIVATE_CONFIG_TOKEN", __ACTION_FIELDS__ }
"#;

        for fields in invalid_action_fields {
            let config = template.replace("__ACTION_FIELDS__", fields);
            let error = load_config(&config)
                .expect_err("invalid structured action config must fail during loading");
            let displayed = error.to_string();
            assert!(!displayed.contains("PRIVATE_CONFIG_TOKEN"));
            assert!(!displayed.contains("PRIVATE_BODY_SENTINEL"));
        }
    }

    #[tokio::test]
    async fn iris_structured_json_uses_the_shared_request_builder() {
        let (action_url, mut captured, shutdown) = receiver().await;
        let iris_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Iris listener binds");
        let iris_address = iris_listener.local_addr().expect("Iris listener address");
        let adversarial = "quotes: \"; slash: \\; newline:\n tab:\t Unicode: 雪; delimiters: {{title}} }}; injection: \"},\"provider\":\"evil\"";
        let message = serde_json::json!({
            "id": "00000000-0000-0000-0000-000000000001",
            "thread_id": "00000000-0000-0000-0000-000000000002",
            "source": "telegram",
            "source_id": "42",
            "sender": { "source_id": "shiv", "display_name": "Shiv" },
            "kind": "text",
            "body": adversarial,
            "timestamp": "2026-08-15T00:00:00Z",
            "metadata": {}
        })
        .to_string();
        let (iris_shutdown, wait_for_shutdown) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut socket, _) = iris_listener.accept().await.expect("Iris client connects");
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\nevent: message\r\ndata: {message}\r\n\r\n"
            );
            socket
                .write_all(response.as_bytes())
                .await
                .expect("subscription event writes");
            let _ = wait_for_shutdown.await;
        });
        let config_text = r#"[sources.iris]
        enabled = true
        base_url = "__IRIS_URL__"

        [[rites]]
        name = "iris-structured"
        source = "iris"
        match = { event_type = "text" }
        action = { type = "http_post", url = "__ACTION_URL__", headers = { x_action = "iris" }, body_json = { body = "{{body}}", provider = "telegram.synthetic" } }
        "#
        .replace("__IRIS_URL__", &format!("http://{iris_address}"))
        .replace("__ACTION_URL__", &action_url);
        let config = load_config(&config_text).expect("config parses");
        let state = configured_state("fixture-secret", config).expect("state configures");
        start_iris_subscription(&state);

        let (headers, body) = timeout(Duration::from_secs(1), captured.recv())
            .await
            .expect("Iris action arrives")
            .expect("Iris request captured");
        assert_eq!(headers["x_action"], "iris");
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        let json: serde_json::Value = serde_json::from_str(&body).expect("complete body is JSON");
        assert_eq!(json["body"], adversarial);
        assert_eq!(json["provider"], "telegram.synthetic");
        timeout(Duration::from_secs(1), async {
            while state.metrics.actions_succeeded.load(Ordering::Relaxed) != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("successful HTTP response updates the action metric");
        iris_shutdown.send(()).expect("Iris stream shuts down");
        shutdown.send(()).expect("receiver shuts down");
    }

    #[tokio::test]
    async fn non_utf8_header_values_are_dropped_without_breaking_verification() {
        let state = configured_state("secret", RiteConfig::default()).expect("valid state");
        let app = app(state);
        let body = br#"{"ref":"refs/heads/main","repository":{"name":"rite"}}"#;
        let opaque = axum::http::HeaderValue::from_bytes(&[0xFF, 0xFE]).expect("obs-text value");
        let response = app
            .oneshot(
                Request::post("/event/github")
                    .header("X-GitHub-Event", "push")
                    .header("X-Hub-Signature-256", signature("secret", body))
                    .header("X-Custom-Opaque", opaque)
                    .body(Body::from(body.as_slice()))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn generated_handler_views_preserve_path_equals_configuration() {
        let config = load_config(
            r#"[sources.iris]
 enabled = true
 base_url = "http://127.0.0.1:1"

 [[rites]]
 name = "attention"
 source = "iris"
 match = { path_equals = { path = ["metadata", "message", "metadata", "event_kind"], value = "attention_required" } }
 action = { type = "http_post", url = "https://example.test/hook" }"#,
        )
        .expect("config parses");
        let state = configured_state("secret", config).expect("state configures");

        let listed = crate::dispatch::execute_operation(
            &state,
            "list_handlers",
            crate::dispatch::OperationInput::default(),
        )
        .await
        .expect("list_handlers succeeds");
        assert_eq!(
            listed[0]["match"]["path_equals"]["path"],
            serde_json::json!(["metadata", "message", "metadata", "event_kind"])
        );
        assert_eq!(
            listed[0]["match"]["path_equals"]["value"],
            "attention_required"
        );

        let get = crate::dispatch::execute_operation(
            &state,
            "get_handler",
            crate::dispatch::OperationInput {
                path: BTreeMap::from([(String::from("handler_id"), String::from("attention"))]),
                ..Default::default()
            },
        )
        .await
        .expect("get_handler succeeds");
        assert_eq!(get, listed[0]);
    }

    #[tokio::test]
    async fn generated_router_exposes_watch_reads() {
        for route in [
            ("list_watches", "GET", "/watches"),
            ("get_watch", "GET", "/watches/{name}"),
        ] {
            assert!(
                crate::dispatch::generated::GENERATED_ROUTES
                    .iter()
                    .any(|candidate| {
                        candidate.name == route.0
                            && candidate.method == route.1
                            && candidate.path == route.2
                    }),
                "generated route declaration is missing {route:?}"
            );
        }
        let state = configured_state("secret", RiteConfig::default()).expect("valid state");
        let app = app(state);
        let response = app
            .clone()
            .oneshot(
                Request::get("/watches")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 16 * 1024)
            .await
            .expect("watch body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("watch JSON");
        assert_eq!(body["observation_kind"], "durable_snapshot");
        assert_eq!(body["watches"], serde_json::json!([]));

        let response = app
            .oneshot(
                Request::get("/watches/anything")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), 16 * 1024)
            .await
            .expect("error body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("error JSON");
        assert_eq!(body["error"], "watch not found: anything");
    }

    #[tokio::test]
    async fn generated_http_watch_reads_project_the_committed_fixture() {
        let directory = std::env::temp_dir().join(format!(
            "rite-cod483-http-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir(&directory).expect("create fixture directory");
        let state_path = directory.join("watch-state.json");
        std::fs::write(
            &state_path,
            include_bytes!("../../../tests/fixtures/watch-read/watch-state.json"),
        )
        .expect("write fixture state");
        let config_text = include_str!("../../../tests/fixtures/watch-read/watch-read.toml")
            .replace(
                "path = \"watch-state.json\"",
                &format!("path = \"{}\"", state_path.display()),
            );
        let config = load_config(&config_text).expect("fixture configuration parses");
        let state = configured_state("secret", config).expect("fixture state configures");
        let response = crate::dispatch::execute_operation_http(
            &state,
            "list_watches",
            crate::dispatch::generated::GeneratedOperationInput::default(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("watch body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("watch JSON");
        assert_eq!(body["snapshot_version"], 1);
        assert_eq!(body["watches"].as_array().expect("watches").len(), 8);
        assert!(
            body["watches"]
                .as_array()
                .expect("watches")
                .iter()
                .any(
                    |watch| watch["name"] == "retry-wait" && watch["pending"]["phase"] == "waiting"
                )
        );

        let response = crate::dispatch::execute_operation_http(
            &state,
            "get_watch",
            crate::dispatch::generated::GeneratedOperationInput {
                path: BTreeMap::from([(String::from("name"), String::from("missing"))]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        std::fs::remove_dir_all(directory).expect("remove fixture directory");
    }

    async fn assert_iris_watch_admissions(state: &AppState, path: &std::path::Path, expected: u64) {
        timeout(Duration::from_secs(2), async {
            while state.metrics.events_received.load(Ordering::Relaxed) != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all SSE events pass through watch admission");
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).expect("watch state is durable"))
                .expect("watch state remains valid JSON");
        assert!(saved["watches"]["iris-watch"]["last_seen_utc_ms"].is_i64());
        let saved = saved.to_string();
        assert!(!saved.contains("turn_ended"));
        assert!(!saved.contains("occurrence_id"));
    }

    fn iris_fixture_messages() -> (Vec<serde_json::Value>, Vec<String>) {
        let fixtures: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/inbox-notifications/v1/fixtures.json"
        ))
        .expect("fixture JSON parses");
        let mut messages = Vec::new();
        let mut expected_records = Vec::new();
        for section in ["positive_cases", "replay_cases", "negative_cases"] {
            for case in fixtures[section]
                .as_array()
                .expect("fixture section is an array")
            {
                let message = case["iris_message"].clone();
                if case["expected_selection"].as_bool() == Some(true) {
                    let metadata = &message["metadata"];
                    expected_records.push(format!(
                        "{}:{}:{}",
                        metadata["event_kind"],
                        metadata["installation_id"],
                        metadata["occurrence_id"]
                    ));
                }
                messages.push(message);
            }
        }
        assert_eq!(expected_records.len(), 5, "fixture selection baseline");
        (messages, expected_records)
    }

    #[tokio::test]
    async fn configured_iris_dispatch_selects_literal_provenance_and_rejects_false_positives() {
        let (messages, expected_records) = iris_fixture_messages();
        let (action_url, mut captured, shutdown) = receiver().await;
        let watch_state_path =
            std::env::temp_dir().join(format!("rite-iris-watch-{}.json", std::process::id()));
        let incoming_event_count = u64::try_from(messages.len()).unwrap();
        let iris_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Iris listener binds");
        let iris_address = iris_listener.local_addr().expect("Iris listener address");
        tokio::spawn(async move {
            let (mut socket, _) = iris_listener.accept().await.expect("Iris client connects");
            let mut response = String::from(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            );
            for message in messages {
                response.push_str("event: message\r\ndata: ");
                response.push_str(&message.to_string());
                response.push_str("\r\n\r\n");
            }
            socket
                .write_all(response.as_bytes())
                .await
                .expect("fixture events write");
        });

        let config_text = r#"[sources.iris]
 enabled = true
 base_url = "__IRIS_URL__"

 [[rites]]
 name = "inbox-notification"
 source = "iris"
 match = { all_of = [{ path_equals = { path = ["metadata", "message", "source"], value = "agent_hook" } }, { any_of = [{ path_equals = { path = ["metadata", "message", "metadata", "installation_id"], value = "synthetic-alpha" } }, { path_equals = { path = ["metadata", "message", "metadata", "installation_id"], value = "synthetic-beta" } }] }, { path_equals = { path = ["metadata", "message", "metadata", "schema_version"], value = 1 } }, { any_of = [{ path_equals = { path = ["metadata", "message", "metadata", "event_kind"], value = "turn_ended" } }, { path_equals = { path = ["metadata", "message", "metadata", "event_kind"], value = "attention_required" } }, { path_equals = { path = ["metadata", "message", "metadata", "event_kind"], value = "execution_error" } }] }, { path_equals = { path = ["metadata", "message", "metadata", "direction"], value = "inbound" } }, { path_equals = { path = ["metadata", "message", "metadata", "content_opt_in"], value = true } }] }
 action = { type = "http_post", url = "__ACTION_URL__" }
 "#
        .replace("__IRIS_URL__", &format!("http://{iris_address}"))
        .replace("__ACTION_URL__", &action_url);
        let config_text = format!(
            "{config_text}\n[watch_state]\npath = {:?}\n\n[[watches]]\nname = \"iris-watch\"\nwatch_source = [\"iris\"]\nmatch = {{ event_type = \"text\" }}\nwindow_secs = 60\naction = {{ type = \"http_post\", url = \"{action_url}\" }}\n",
            watch_state_path.to_string_lossy()
        );
        let config = load_config(&config_text).expect("path predicate config parses");
        let mut state = configured_state("secret", config).expect("state configures");
        initialize_watch_service(&mut state).expect("Iris watch state initializes");
        state
            .metrics
            .watch_supervisor_active
            .store(true, Ordering::Release);
        let subscription_guard = WatchSupervisorGuard {
            metrics: Arc::clone(&state.metrics),
            tasks: start_iris_subscription_tasks(&state),
        };

        let mut observed_records = Vec::new();
        for _ in 0..expected_records.len() {
            let (_headers, body) = timeout(Duration::from_secs(2), captured.recv())
                .await
                .expect("selected event reaches action")
                .expect("action receiver remains open");
            let event: serde_json::Value =
                serde_json::from_str(&body).expect("action receives normalized JSON");
            let message = &event["metadata"]["message"];
            observed_records.push(format!(
                "{}:{}:{}",
                message["metadata"]["event_kind"],
                message["metadata"]["installation_id"],
                message["metadata"]["occurrence_id"]
            ));
        }
        assert_eq!(observed_records, expected_records);
        assert_iris_watch_admissions(&state, &watch_state_path, incoming_event_count).await;
        assert!(
            timeout(Duration::from_millis(100), captured.recv())
                .await
                .is_err(),
            "unselected provenance variants must not reach the action"
        );
        assert_eq!(
            state
                .metrics
                .events_matched
                .load(std::sync::atomic::Ordering::Relaxed),
            expected_records.len() as u64
        );
        shutdown.send(()).expect("action receiver shuts down");
        drop(subscription_guard);
        let lock_path = watch_state_path.with_file_name(format!(
            "{}.lock",
            watch_state_path.file_name().unwrap().to_string_lossy()
        ));
        std::fs::remove_file(watch_state_path).unwrap();
        std::fs::remove_file(lock_path).unwrap();
    }

    #[test]
    fn example_and_readme_configs_load_and_validate() {
        let readme = include_str!("../../../README.md");
        let example = include_str!("../../../rite.example.toml");
        let example_config = load_config(example)
            .unwrap_or_else(|e| panic!("rite.example.toml failed to parse: {e}"));
        let example_names = example_config
            .rites
            .iter()
            .map(|handler| handler.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            example_names,
            [
                "github-pr-opened",
                "discord-urgent-alert",
                "inbox-attention",
                "botsitter-person-message"
            ]
        );
        assert!(
            validate(&example_config)
                .iter()
                .all(|diagnostic| diagnostic.level != DiagnosticLevel::Error),
            "rite.example.toml must validate without errors"
        );
        let malformed_example = example.replacen(
            "match = { event_type = \"pull_request\", action = \"opened\" }",
            "match = { all_of = { event_type = \"pull_request\" } }",
            1,
        );
        assert!(
            load_config(&malformed_example).is_err(),
            "fixture validation must exercise the real loader"
        );

        let readme_configs = readme
            .split("```toml")
            .skip(1)
            .filter_map(|fence| fence.split("```").next())
            .filter(|toml_text| toml_text.contains("[[rites]]"))
            .collect::<Vec<_>>();
        assert_eq!(
            readme_configs.len(),
            3,
            "expected three handler TOML examples"
        );
        for toml_text in readme_configs {
            let config = load_config(toml_text)
                .unwrap_or_else(|e| panic!("README.md fence failed to parse: {e}\n{toml_text}"));
            assert!(
                !config.rites.is_empty(),
                "README handler fence must be nonempty"
            );
            for handler in &config.rites {
                handler.condition_tree().unwrap_or_else(|e| {
                    panic!("README.md fence has invalid match: {e}\n{toml_text}")
                });
            }
            // README fences deliberately omit source definitions when the
            // example is about a handler alone. No other validation error is
            // acceptable.
            let unexpected_errors = validate(&config)
                .into_iter()
                .filter(|diagnostic| {
                    diagnostic.level == DiagnosticLevel::Error
                        && !diagnostic.message.contains("unknown source")
                })
                .count();
            assert_eq!(
                unexpected_errors, 0,
                "README.md fence produced validation errors:\n{toml_text}"
            );
        }
    }

    #[test]
    fn load_config_redacts_source_values_but_keeps_match_diagnostics() {
        let malformed_match = r#"
[[rites]]
name = "unsafe-match"
source = "iris"
match = { labels = [{ category = "alerts" }] }
action = { type = "http_post", url = "https://example.test/hook", headers = { authorization = "synthetic-config-marker" } }
"#;
        let match_error = load_config(malformed_match).expect_err("bad match must not load");
        let match_message = match_error.to_string();
        assert!(
            match_message.contains("labels"),
            "safe matcher diagnostic must name the invalid key: {match_message}"
        );
        assert!(
            !match_message.contains("synthetic-config-marker"),
            "matcher load errors must never render raw config values"
        );

        let malformed_type = r#"
[[rites]]
name = "unsafe-type"
source = { token = "synthetic-config-marker" }
action = { type = "http_post", url = "https://example.test/hook" }
"#;
        let type_error = load_config(malformed_type).expect_err("bad source type must not load");
        assert!(
            !type_error.to_string().contains("synthetic-config-marker"),
            "generic parser errors must never render raw config values"
        );
    }

    #[test]
    fn validate_rejects_malformed_compound_match_tables() {
        // Malformed compound tables are rejected at load_config itself
        // (deserialization-time validation), which is stronger than a
        // post-load diagnostic: no caller can ever obtain them.
        let base = "[sources.iris]\nenabled = true\nbase_url = \"http://iris.test\"\n\n";
        for (label, matcher) in [
            ("empty all_of", "match = { all_of = [] }"),
            ("empty any_of", "match = { any_of = [] }"),
            (
                "all_of table",
                "match = { all_of = { event_type = \"chat\" } }",
            ),
            (
                "any_of table",
                "match = { any_of = { event_type = \"chat\" } }",
            ),
            ("not array", "match = { not = [{ event_type = \"chat\" }] }"),
            (
                "ordinary structured leaf",
                "match = { metadata = { event_type = \"chat\" } }",
            ),
            (
                "nested ordinary structured leaf",
                "match = { any_of = [{ labels = [{ event_type = \"chat\" }] }] }",
            ),
            (
                "nested malformed negation",
                "match = { not = { all_of = { event_type = \"chat\" } } }",
            ),
            (
                "multi-child not",
                "match = { not = { severity = \"info\", event_type = \"chat\" } }",
            ),
            (
                "operator mixed with leaf",
                "match = { any_of = [{ severity = \"critical\" }], event_type = \"chat\" }",
            ),
        ] {
            let text = format!(
                "{base}[[rites]]\nname = \"bad-{label}\"\nsource = \"iris\"\n{matcher}\naction = {{ type = \"http_post\", url = \"https://example.test/hook\" }}"
            );
            let err = load_config(&text)
                .err()
                .unwrap_or_else(|| panic!("{label} must be rejected at load"));
            assert!(
                err.to_string().contains("match"),
                "{label} error must name the match table: {err}"
            );
        }
    }

    #[test]
    fn watch_configuration_rejects_short_windows_and_requires_explicit_state_path() {
        let config = load_config(
            r#"[[watches]]
name = "too-short"
watch_source = ["github"]
match = { event_type = "push" }
window_secs = 3
action = { type = "http_post", url = "https://example.test/watch" }
"#,
        )
        .expect("watch configuration is syntactically valid");

        let errors = validate(&config)
            .into_iter()
            .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
            .map(|diagnostic| diagnostic.message)
            .collect::<Vec<_>>();
        assert!(
            errors.iter().any(|message| message.contains("window_secs")),
            "a sub-four-second window must fail validation: {errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|message| message.contains("watch_state.path")),
            "enabled watches require an explicit durable state path: {errors:?}"
        );
    }

    #[test]
    fn watch_configuration_rejects_duplicate_names_and_unknown_sources() {
        let config = load_config(
            r#"[watch_state]
path = "state.json"

[[watches]]
name = "duplicate"
watch_source = ["missing"]
match = { event_type = "push" }
window_secs = 60
action = { type = "http_post", url = "https://example.test/watch" }

[[watches]]
name = "duplicate"
watch_source = ["github"]
match = { event_type = "push" }
window_secs = 60
action = { type = "http_post", url = "https://example.test/watch" }
"#,
        )
        .expect("watch configuration is syntactically valid");

        let errors = validate(&config)
            .into_iter()
            .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
            .map(|diagnostic| diagnostic.message)
            .collect::<Vec<_>>();
        assert!(
            errors
                .iter()
                .any(|message| message.contains("duplicate watch")),
            "watch names are unique: {errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|message| message.contains("unknown or disabled source")),
            "watch sources must be available: {errors:?}"
        );

        let disabled_source = load_config(
            r#"[watch_state]
path = "state.json"

[sources.iris]
enabled = false
base_url = "http://127.0.0.1:9876"

[[watches]]
name = "disabled-iris"
watch_source = ["iris"]
match = { event_type = "text" }
window_secs = 60
action = { type = "http_post", url = "https://example.test/watch" }
"#,
        )
        .expect("disabled-source watch configuration parses");
        let disabled_errors = validate(&disabled_source)
            .into_iter()
            .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
            .map(|diagnostic| diagnostic.message)
            .collect::<Vec<_>>();
        assert!(disabled_errors.iter().any(|message| {
            message.contains("unknown or disabled source") && message.contains("iris")
        }));
    }

    #[test]
    fn direct_watch_config_rejects_a_malformed_matcher() {
        let mut config = load_config(
            r#"[watch_state]
path = "state.json"

[[watches]]
name = "malformed"
watch_source = ["github"]
match = { event_type = "push" }
window_secs = 60
action = { type = "http_post", url = "https://example.test/watch" }
"#,
        )
        .unwrap();
        config.watches[0].matcher = std::collections::BTreeMap::from([(
            "any_of".into(),
            rite_core::MatchValue::Array(Vec::new()),
        )]);

        let errors = validate(&config)
            .into_iter()
            .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
            .map(|diagnostic| diagnostic.message)
            .collect::<Vec<_>>();
        assert!(
            errors.iter().any(|message| message.contains("matcher")),
            "programmatically supplied matchers must be validated: {errors:?}"
        );
    }

    #[test]
    fn direct_watch_config_rejects_an_invalid_action() {
        let mut config = load_config(
            r#"[watch_state]
path = "state.json"

[[watches]]
name = "malformed-action"
watch_source = ["github"]
match = { event_type = "push" }
window_secs = 60
action = { type = "http_post", url = "https://example.test/watch" }
"#,
        )
        .unwrap();
        config.watches[0].action = RiteAction::HttpPost {
            url: url::Url::parse("https://example.test/watch").unwrap(),
            headers: BTreeMap::new(),
            body_template: Some("{{event_type}}".into()),
            body_json: Some(serde_json::json!({"event":"{{event_type}}"})),
        };

        let errors = validate(&config)
            .into_iter()
            .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
            .map(|diagnostic| diagnostic.message)
            .collect::<Vec<_>>();
        assert!(
            errors.iter().any(|message| message.contains("action")),
            "programmatically supplied actions must be validated: {errors:?}"
        );
        assert!(
            configured_state("synthetic-secret", config).is_err(),
            "configured_state must not serve a programmatically invalid action"
        );
    }

    #[test]
    fn watch_configuration_rejects_malformed_compound_matchers_at_load() {
        let error = load_config(
            r#"[watch_state]
path = "state.json"

[[watches]]
name = "malformed"
watch_source = ["github"]
match = { any_of = [] }
window_secs = 60
action = { type = "http_post", url = "https://example.test/watch" }
"#,
        )
        .expect_err("empty any_of watcher matchers must be rejected while loading");
        assert!(
            error.to_string().contains("match"),
            "matcher errors must remain value-free and actionable: {error}"
        );
    }
}
