//! Durable Iris subscription receipts and checkpoint state.
//!
//! Durable mode is explicit opt-in: it is only opened when
//! `[sources.iris.receipt_state]` names a path. The state file records every
//! received Iris message before its cursor becomes the reconnect checkpoint,
//! so a restart can never resume past work that exists only in memory.
//!
//! The file is a versioned JSON document owned by one process. It is replaced
//! atomically (private temp file, fsync, rename, parent fsync) and protected by
//! an advisory lock for the process lifetime.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
};

use fs2::FileExt;
use rite_core::{RiteEvent, RiteHandler, watch::action_fingerprint};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Schema version written by this build.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;
/// Retained receipt capacity used when configuration omits an explicit limit.
pub const DEFAULT_MAX_RECEIPTS: usize = 4096;
/// Smallest accepted receipt capacity; matches the Iris live replay window.
pub const MIN_MAX_RECEIPTS: usize = 512;
/// Explicit disposition recorded when a replayed identity creates no second receipt.
pub const DEDUPLICATED_DISPOSITION: &str = "deduplicated_no_second_receipt";

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// One handler selected when a receipt was durably committed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedHandler {
    /// Configured handler name.
    pub name: String,
    /// Stable lowercase SHA-256 identity of the selected action; credentials are never stored.
    pub action_fingerprint: String,
}

/// Handler configuration and selected pending work pinned to one receipt.
///
/// The fingerprint covers the complete loaded handler configuration, while
/// `handlers` is the exact selection made for this event at commit time. A
/// restart with any changed handler configuration cannot replay the receipt
/// until the operator restores the pinned configuration or performs an
/// explicit reset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandlerPlan {
    /// Stable fingerprint of the complete handler configuration at commit time.
    pub config_version: String,
    /// Selected handlers in name order; empty is a durable `no_match` decision.
    pub handlers: Vec<PlannedHandler>,
}

/// Stable fingerprint of the loaded handler configuration.
#[must_use]
pub fn handler_config_version(handlers: &[RiteHandler]) -> String {
    let mut ordered = handlers.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.name.cmp(&right.name));
    let mut hasher = Sha256::new();
    hasher.update(b"rite-handler-config-v1");
    for handler in ordered {
        let encoded = serde_json::to_vec(handler).unwrap_or_default();
        hasher.update(
            u64::try_from(handler.name.len())
                .unwrap_or(u64::MAX)
                .to_le_bytes(),
        );
        hasher.update(handler.name.as_bytes());
        hasher.update(
            u64::try_from(encoded.len())
                .unwrap_or(u64::MAX)
                .to_le_bytes(),
        );
        hasher.update(&encoded);
    }
    let digest = hasher.finalize();
    let mut result = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut result, "{byte:02x}");
    }
    result
}

/// Builds the configuration-pinned pending-work plan for one event.
///
/// # Errors
///
/// Returns [`ReceiptError::Corrupt`] when a selected action cannot be
/// fingerprinted, so the caller fails closed before the receipt or checkpoint
/// is persisted.
pub fn handler_plan(
    handlers: &[RiteHandler],
    event: &RiteEvent,
) -> Result<HandlerPlan, ReceiptError> {
    let mut selected = Vec::new();
    for handler in handlers.iter().filter(|handler| handler.matches(event)) {
        selected.push(PlannedHandler {
            name: handler.name.clone(),
            action_fingerprint: action_fingerprint(&handler.action)
                .map_err(|_| ReceiptError::Corrupt)?,
        });
    }
    selected.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(HandlerPlan {
        config_version: handler_config_version(handlers),
        handlers: selected,
    })
}

/// Resolves a pinned plan against the currently loaded handlers.
///
/// # Errors
///
/// Returns a secret-free reason when the configuration fingerprint or any
/// selected handler identity no longer matches the pinned receipt.
pub fn resolve_planned_handlers<'a>(
    handlers: &'a [RiteHandler],
    plan: &HandlerPlan,
) -> Result<Vec<&'a RiteHandler>, String> {
    let current_version = handler_config_version(handlers);
    if current_version != plan.config_version {
        return Err(format!(
            "handler configuration changed since the receipt was committed (pinned {}, current {})",
            short_fingerprint(&plan.config_version),
            short_fingerprint(&current_version)
        ));
    }
    let mut selected = Vec::with_capacity(plan.handlers.len());
    for pinned in &plan.handlers {
        let handler = handlers
            .iter()
            .find(|handler| handler.name == pinned.name)
            .ok_or_else(|| format!("pinned handler '{}' no longer exists", pinned.name))?;
        let fingerprint = action_fingerprint(&handler.action).map_err(|_| {
            format!(
                "pinned handler '{}' action cannot be fingerprinted",
                pinned.name
            )
        })?;
        if fingerprint != pinned.action_fingerprint {
            return Err(format!("pinned handler '{}' action changed", pinned.name));
        }
        selected.push(handler);
    }
    Ok(selected)
}

fn short_fingerprint(value: &str) -> &str {
    value.get(..12).unwrap_or(value)
}

/// Durable receipt state configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptStoreConfig {
    /// Explicit versioned state file path.
    pub path: PathBuf,
    /// Maximum retained receipt records; the deduplication horizon.
    pub max_receipts: usize,
}

/// Errors returned by the receipt store.
#[derive(Debug, Error)]
pub enum ReceiptError {
    /// A filesystem operation failed.
    #[error("Iris receipt state I/O failed: {0}")]
    Io(#[from] std::io::Error),
    /// The state document is not valid JSON or violates its schema.
    #[error("Iris receipt state is corrupt")]
    Corrupt,
    /// The state document was written by an unsupported schema version.
    #[error("Iris receipt state schema is unsupported")]
    UnsupportedSchema,
    /// The state document belongs to a different Iris subscription.
    #[error(
        "Iris receipt state belongs to a different subscription; explicit operator reset is required"
    )]
    SubscriptionMismatch,
    /// The state file or its parent directory is accessible by group or other users.
    #[error("Iris receipt state permissions are not restrictive")]
    InsecurePermissions,
    /// The bounded receipt capacity cannot admit another record.
    #[error("Iris receipt capacity is exhausted")]
    Capacity,
    /// Another process already holds the state lock.
    #[error("Iris receipt state is already locked by another process")]
    Locked,
    /// The configured path cannot be used for state.
    #[error("Iris receipt state path is invalid")]
    InvalidPath,
}

/// Outcome of committing one received message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    /// A new pending receipt was durably recorded.
    Accepted,
    /// The message identity was already received; nothing was dispatched again.
    Duplicate,
}

/// A pending receipt replayed at startup.
#[derive(Debug, Clone)]
pub struct PendingReceipt {
    /// Stable Iris message ID.
    pub message_id: String,
    /// Full normalized event retained until terminal handling.
    pub event: RiteEvent,
    /// Handler configuration and selected work pinned at commit time.
    pub plan: HandlerPlan,
}

/// Domain prefix for stable per-handler delivery identities.
const DELIVERY_ID_DOMAIN: &str = "rite-delivery-v1";

/// Bounded durable state for one handler delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    /// Planned; no attempt has started.
    Pending,
    /// An attempt is in flight, or was interrupted by a crash before its
    /// outcome could be recorded.
    Attempting,
    /// The receiving boundary returned a positive acknowledgement.
    Accepted,
    /// A provably non-dispatched attempt failed; a bounded retry is scheduled.
    RetryWait,
    /// The send outcome cannot be proven; never retried automatically.
    Uncertain,
    /// The delivery ended without acceptance and needs an operator decision.
    Terminal,
}

impl DeliveryState {
    /// Whether no further automatic work will happen for this delivery.
    #[must_use]
    pub const fn is_final(self) -> bool {
        matches!(self, Self::Accepted | Self::Uncertain | Self::Terminal)
    }
}

/// One durable per-handler delivery outcome.
///
/// Records are intentionally content-free: they carry the handler name, the
/// pinned action fingerprint, bounded state, attempt counts, scheduling and an
/// error class/status only. URLs, headers, templates, event bodies and
/// credential values are never stored here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryRecord {
    /// Stable delivery identity derived from subscription, message, handler
    /// and pinned action fingerprint.
    pub delivery_id: String,
    /// Configured handler name.
    pub handler_name: String,
    /// Stable lowercase SHA-256 identity of the pinned action.
    pub action_fingerprint: String,
    /// Current bounded delivery state.
    pub state: DeliveryState,
    /// Number of started attempts.
    pub attempts: u32,
    /// Milliseconds since the Unix epoch for the next permitted retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at_ms: Option<i64>,
    /// Secret-free error class such as `connect_failed` or `timeout_after_dispatch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_class: Option<String>,
    /// Last observed HTTP status code, when a response was received.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_status_code: Option<u16>,
    /// Milliseconds since the Unix epoch of the last state change.
    pub updated_at_ms: i64,
    /// Milliseconds since the Unix epoch of a positive acknowledgement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_at_ms: Option<i64>,
    /// Milliseconds since the Unix epoch when the delivery became terminal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_at_ms: Option<i64>,
    /// Secret-free terminal reason such as `attempts_exhausted`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_reason: Option<String>,
}

impl DeliveryRecord {
    fn pending(
        delivery_id: String,
        handler_name: String,
        action_fingerprint: String,
        now: i64,
    ) -> Self {
        Self {
            delivery_id,
            handler_name,
            action_fingerprint,
            state: DeliveryState::Pending,
            attempts: 0,
            next_retry_at_ms: None,
            last_error_class: None,
            last_status_code: None,
            updated_at_ms: now,
            accepted_at_ms: None,
            terminal_at_ms: None,
            terminal_reason: None,
        }
    }
}

/// Aggregate delivery-ledger health for the generated status contract.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeliveryHealth {
    /// Planned deliveries with no attempt yet.
    pub pending: u64,
    /// Attempts currently in flight (or crash-interrupted before reconciliation).
    pub attempting: u64,
    /// Deliveries waiting for a bounded safe retry.
    pub retry_wait: u64,
    /// Deliveries positively acknowledged at the receiver boundary.
    pub accepted: u64,
    /// Deliveries whose send outcome cannot be proven.
    pub uncertain: u64,
    /// Deliveries that ended without acceptance.
    pub terminal: u64,
    /// `retry_wait` deliveries whose retry time has arrived.
    pub due_retry_wait: u64,
    /// Receipts still awaiting delivery or an operator decision.
    pub pending_receipts: u64,
}

impl DeliveryHealth {
    /// Adds one store's health counters into this aggregate.
    pub fn absorb(&mut self, other: &Self) {
        self.pending += other.pending;
        self.attempting += other.attempting;
        self.retry_wait += other.retry_wait;
        self.accepted += other.accepted;
        self.uncertain += other.uncertain;
        self.terminal += other.terminal;
        self.due_retry_wait += other.due_retry_wait;
        self.pending_receipts += other.pending_receipts;
    }
}

/// Stable delivery identity over subscription, message, handler and the
/// pinned action fingerprint.
#[must_use]
pub fn delivery_id_for(
    subscription_id: &str,
    message_id: &str,
    handler_name: &str,
    action_fingerprint: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(DELIVERY_ID_DOMAIN.as_bytes());
    for part in [
        subscription_id,
        message_id,
        handler_name,
        action_fingerprint,
    ] {
        hasher.update(u64::try_from(part.len()).unwrap_or(u64::MAX).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    let digest = hasher.finalize();
    let mut result = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut result, "{byte:02x}");
    }
    result
}

/// Visible degraded subscription state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DegradedState {
    /// Machine-readable reason such as `invalid_replay_cursor`.
    pub reason: String,
    /// Milliseconds since the Unix epoch when the state was observed.
    pub since_ms: i64,
    /// Declared unresolved gap when recovery could not establish coverage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unresolved_gap: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ReceiptStatus {
    Pending,
    Handled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReceiptRecord {
    message_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
    received_at_ms: i64,
    state: ReceiptStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    handler_plan: Option<HandlerPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    handled_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    duplicate_disposition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deduplicated_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocked_reason: Option<String>,
    /// Per-handler durable delivery ledger; empty until planning runs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    deliveries: BTreeMap<String, DeliveryRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReceiptFile {
    schema_version: u32,
    subscription_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    degraded: Option<DegradedState>,
    #[serde(default)]
    receipts: BTreeMap<String, ReceiptRecord>,
}

impl ReceiptFile {
    fn empty(subscription_id: &str) -> Self {
        Self {
            schema_version: CURRENT_SCHEMA_VERSION,
            subscription_id: subscription_id.to_owned(),
            checkpoint: None,
            checkpoint_at_ms: None,
            baseline_generation: None,
            degraded: None,
            receipts: BTreeMap::new(),
        }
    }
}

/// One-process durable receipt and checkpoint store.
#[derive(Debug)]
pub struct ReceiptStore {
    path: PathBuf,
    subscription_id: String,
    max_receipts: usize,
    state: Mutex<ReceiptFile>,
    _lock: File,
}

/// One baseline record captured without dispatching historical messages.
#[derive(Debug, Clone)]
pub struct BaselineRecord {
    /// Stable Iris message ID.
    pub message_id: String,
    /// Retained thread identity.
    pub thread_id: Option<String>,
}

impl ReceiptStore {
    /// Opens or initializes the durable store and holds its process lock.
    pub fn open(config: &ReceiptStoreConfig, subscription_id: &str) -> Result<Self, ReceiptError> {
        if config.path.as_os_str().is_empty() || config.path.file_name().is_none() {
            return Err(ReceiptError::InvalidPath);
        }
        if config.max_receipts < MIN_MAX_RECEIPTS {
            return Err(ReceiptError::InvalidPath);
        }
        let parent = parent_directory(&config.path);
        if !parent.is_dir() {
            return Err(ReceiptError::InvalidPath);
        }
        if fs::metadata(parent)?.permissions().mode() & 0o022 != 0 {
            return Err(ReceiptError::InsecurePermissions);
        }
        let lock_path = lock_path(&config.path);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&lock_path)?;
        lock.try_lock_exclusive()
            .map_err(|_| ReceiptError::Locked)?;

        let state = if config.path.exists() {
            let metadata = fs::metadata(&config.path)?;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(ReceiptError::InsecurePermissions);
            }
            let payload = fs::read(&config.path)?;
            let file: ReceiptFile =
                serde_json::from_slice(&payload).map_err(|_| ReceiptError::Corrupt)?;
            if file.schema_version != CURRENT_SCHEMA_VERSION {
                return Err(ReceiptError::UnsupportedSchema);
            }
            if file.subscription_id != subscription_id {
                return Err(ReceiptError::SubscriptionMismatch);
            }
            validate_file(&file)?;
            let mut file = file;
            if reconcile_interrupted(&mut file) {
                persist_file(&config.path, &file)?;
            }
            file
        } else {
            let file = ReceiptFile::empty(subscription_id);
            persist_file(&config.path, &file)?;
            file
        };

        Ok(Self {
            path: config.path.clone(),
            subscription_id: subscription_id.to_owned(),
            max_receipts: config.max_receipts,
            state: Mutex::new(state),
            _lock: lock,
        })
    }

    /// Persisted subscription identity this state is bound to.
    #[must_use]
    pub fn subscription_id(&self) -> &str {
        &self.subscription_id
    }

    /// Latest durably committed replay cursor.
    #[must_use]
    pub fn checkpoint(&self) -> Option<String> {
        self.lock().checkpoint.clone()
    }

    /// Advances the durable checkpoint without recording a receipt.
    ///
    /// Used by subscription sources whose cursor domain is a decimal integer
    /// when a position carries no deliverable event (an ignored change, or a
    /// visible rebaseline). The checkpoint never moves backwards within that
    /// domain.
    pub fn advance_checkpoint(&self, cursor: &str) -> Result<(), ReceiptError> {
        let new_cursor: u64 = cursor.parse().map_err(|_| ReceiptError::Corrupt)?;
        let mut guard = self.lock();
        if let Some(current) = guard.checkpoint.as_deref() {
            let current_cursor: u64 = current.parse().map_err(|_| ReceiptError::Corrupt)?;
            if new_cursor <= current_cursor {
                return Ok(());
            }
        }
        let mut next = guard.clone();
        next.checkpoint = Some(cursor.to_owned());
        next.checkpoint_at_ms = Some(now_millis());
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(())
    }

    /// Whether the initial baseline snapshot has been recorded.
    #[must_use]
    pub fn is_baseline_complete(&self) -> bool {
        self.lock().baseline_generation.is_some()
    }

    /// Current visible degraded state, when present.
    #[must_use]
    pub fn degraded(&self) -> Option<DegradedState> {
        self.lock().degraded.clone()
    }

    /// Whether the exact message identity already has a receipt.
    #[must_use]
    pub fn has_receipt(&self, message_id: &str) -> bool {
        self.lock().receipts.contains_key(message_id)
    }

    /// Number of retained receipts.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().receipts.len()
    }

    /// Configured maximum retained receipts.
    #[must_use]
    pub fn max_receipts(&self) -> usize {
        self.max_receipts
    }

    /// Whether no receipts are retained.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock().receipts.is_empty()
    }

    /// Durably records a new pending receipt and advances the checkpoint in the
    /// same atomic replacement. The pinned handler plan is stored in that same
    /// replacement, so replay never replans against changed configuration. A
    /// duplicate identity never creates a second receipt; its explicit
    /// `deduplicated_no_second_receipt` disposition is persisted and its newer
    /// cursor only advances the checkpoint.
    pub fn commit_message(
        &self,
        message_id: &str,
        thread_id: Option<&str>,
        cursor: Option<&str>,
        event: &RiteEvent,
        plan: &HandlerPlan,
    ) -> Result<CommitOutcome, ReceiptError> {
        let mut guard = self.lock();
        let now = now_millis();
        let mut next = guard.clone();

        if next.receipts.contains_key(message_id) {
            let updated_cursor = cursor.is_some()
                && next
                    .receipts
                    .get(message_id)
                    .is_some_and(|record| record.cursor.as_deref() != cursor);
            let mut changed = updated_cursor;
            if let Some(record) = next.receipts.get_mut(message_id) {
                if updated_cursor {
                    record.cursor = cursor.map(str::to_owned);
                }
                if record.duplicate_disposition.as_deref() != Some(DEDUPLICATED_DISPOSITION) {
                    record.duplicate_disposition = Some(DEDUPLICATED_DISPOSITION.to_owned());
                    record.deduplicated_at_ms = Some(now);
                    changed = true;
                }
            }
            if updated_cursor {
                next.checkpoint = cursor.map(str::to_owned);
                next.checkpoint_at_ms = Some(now);
            }
            if changed {
                persist_file(&self.path, &next)?;
                *guard = next;
            }
            return Ok(CommitOutcome::Duplicate);
        }

        next.prune_for_capacity(self.max_receipts);
        if next.receipts.len() >= self.max_receipts {
            return Err(ReceiptError::Capacity);
        }
        let event = serde_json::to_value(event).map_err(|_| ReceiptError::Corrupt)?;
        next.receipts.insert(
            message_id.to_owned(),
            ReceiptRecord {
                message_id: message_id.to_owned(),
                thread_id: thread_id.map(str::to_owned),
                cursor: cursor.map(str::to_owned),
                received_at_ms: now,
                state: ReceiptStatus::Pending,
                event: Some(event),
                handler_plan: Some(plan.clone()),
                handled_at_ms: None,
                outcome: None,
                duplicate_disposition: None,
                deduplicated_at_ms: None,
                blocked_reason: None,
                deliveries: BTreeMap::new(),
            },
        );
        if cursor.is_some() {
            next.checkpoint = cursor.map(str::to_owned);
            next.checkpoint_at_ms = Some(now);
        }
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(CommitOutcome::Accepted)
    }

    /// Records the initial retained-history baseline without dispatching any
    /// historical message. All records are born handled, so only the declared
    /// deduplication horizon can later forget them.
    pub fn commit_baseline(
        &self,
        records: &[BaselineRecord],
        generation: u64,
    ) -> Result<(), ReceiptError> {
        let mut guard = self.lock();
        let mut next = guard.clone();
        let now = now_millis();
        let mut added = 0_usize;
        for record in records {
            if next.receipts.contains_key(&record.message_id) {
                continue;
            }
            next.prune_for_capacity(self.max_receipts);
            if next.receipts.len() >= self.max_receipts {
                return Err(ReceiptError::Capacity);
            }
            next.receipts.insert(
                record.message_id.clone(),
                ReceiptRecord {
                    message_id: record.message_id.clone(),
                    thread_id: record.thread_id.clone(),
                    cursor: None,
                    received_at_ms: now,
                    state: ReceiptStatus::Handled,
                    event: None,
                    handler_plan: None,
                    handled_at_ms: Some(now),
                    outcome: Some("baseline".to_owned()),
                    duplicate_disposition: None,
                    deduplicated_at_ms: None,
                    blocked_reason: None,
                    deliveries: BTreeMap::new(),
                },
            );
            added += 1;
        }
        if next.baseline_generation.is_some() && added == 0 {
            return Ok(());
        }
        next.baseline_generation = Some(generation);
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(())
    }

    /// Marks a pending receipt terminally handled and drops its event payload.
    pub fn mark_handled(&self, message_id: &str, outcome: &str) -> Result<(), ReceiptError> {
        let mut guard = self.lock();
        let mut next = guard.clone();
        let Some(record) = next.receipts.get_mut(message_id) else {
            return Ok(());
        };
        if record.state == ReceiptStatus::Handled {
            return Ok(());
        }
        record.state = ReceiptStatus::Handled;
        record.event = None;
        record.handled_at_ms = Some(now_millis());
        record.outcome = Some(outcome.to_owned());
        record.blocked_reason = None;
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(())
    }

    /// Persists a secret-free reason that dispatch or replay of a pending
    /// receipt was refused because the pinned handler configuration no longer
    /// matches the running configuration. The receipt stays pending and its
    /// checkpoint is never advanced on this path.
    pub fn mark_blocked(&self, message_id: &str, reason: &str) -> Result<(), ReceiptError> {
        let mut guard = self.lock();
        let mut next = guard.clone();
        let Some(record) = next.receipts.get_mut(message_id) else {
            return Ok(());
        };
        if record.state != ReceiptStatus::Pending
            || record.blocked_reason.as_deref() == Some(reason)
        {
            return Ok(());
        }
        record.blocked_reason = Some(reason.to_owned());
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(())
    }

    /// Secret-free blocked reason for one receipt, when present.
    #[must_use]
    pub fn blocked_reason(&self, message_id: &str) -> Option<String> {
        self.lock()
            .receipts
            .get(message_id)
            .and_then(|record| record.blocked_reason.clone())
    }

    /// Records a visible degraded state; pending receipts are untouched.
    pub fn mark_degraded(
        &self,
        reason: &str,
        unresolved_gap: Option<&str>,
    ) -> Result<(), ReceiptError> {
        let mut guard = self.lock();
        let mut next = guard.clone();
        next.degraded = Some(DegradedState {
            reason: reason.to_owned(),
            since_ms: now_millis(),
            unresolved_gap: unresolved_gap.map(str::to_owned),
        });
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(())
    }

    /// Clears the degraded state after a successful reconciliation.
    pub fn clear_degraded(&self, recovered_generation: Option<u64>) -> Result<(), ReceiptError> {
        let mut guard = self.lock();
        if guard.degraded.is_none() {
            if let Some(generation) = recovered_generation {
                let mut next = guard.clone();
                next.baseline_generation.get_or_insert(generation);
                persist_file(&self.path, &next)?;
                *guard = next;
            }
            return Ok(());
        }
        let mut next = guard.clone();
        next.degraded = None;
        if let Some(generation) = recovered_generation {
            next.baseline_generation.get_or_insert(generation);
        }
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(())
    }

    /// Pending receipts retained for restart replay, oldest first.
    #[must_use]
    pub fn pending(&self) -> Vec<PendingReceipt> {
        let guard = self.lock();
        let mut records = guard
            .receipts
            .values()
            .filter(|record| record.state == ReceiptStatus::Pending)
            .collect::<Vec<_>>();
        records.sort_by_key(|record| record.received_at_ms);
        records
            .into_iter()
            .filter_map(|record| {
                let event = record.event.as_ref()?;
                let plan = record.handler_plan.clone()?;
                let event = serde_json::from_value(event.clone()).ok()?;
                Some(PendingReceipt {
                    message_id: record.message_id.clone(),
                    event,
                    plan,
                })
            })
            .collect()
    }

    /// One pending receipt's event and pinned plan, when it is still pending.
    #[must_use]
    pub fn receipt_work(&self, message_id: &str) -> Option<PendingReceipt> {
        let guard = self.lock();
        let record = guard.receipts.get(message_id)?;
        if record.state != ReceiptStatus::Pending {
            return None;
        }
        let event = record.event.as_ref()?;
        let plan = record.handler_plan.clone()?;
        Some(PendingReceipt {
            message_id: record.message_id.clone(),
            event: serde_json::from_value(event.clone()).ok()?,
            plan,
        })
    }

    /// Persists the per-handler delivery plan for a pending receipt before any
    /// attempt. Idempotent: existing delivery records (including attempts and
    /// outcomes) are preserved, so replay never resets accepted or uncertain
    /// work. A crash between receipt commit and this planning step is
    /// recoverable because the pinned handler plan is already durable.
    pub fn plan_deliveries(&self, message_id: &str) -> Result<Vec<DeliveryRecord>, ReceiptError> {
        let mut guard = self.lock();
        let Some(record) = guard.receipts.get(message_id) else {
            return Ok(Vec::new());
        };
        let Some(plan) = record.handler_plan.clone() else {
            if record.state == ReceiptStatus::Handled {
                return Ok(Vec::new());
            }
            return Err(ReceiptError::Corrupt);
        };
        let mut next = guard.clone();
        let now = now_millis();
        let mut changed = false;
        let mut ordered = Vec::with_capacity(plan.handlers.len());
        {
            let receipt = next
                .receipts
                .get_mut(message_id)
                .ok_or(ReceiptError::Corrupt)?;
            for planned in &plan.handlers {
                let delivery_id = delivery_id_for(
                    &self.subscription_id,
                    message_id,
                    &planned.name,
                    &planned.action_fingerprint,
                );
                match receipt.deliveries.get(&delivery_id) {
                    Some(existing)
                        if existing.handler_name == planned.name
                            && existing.action_fingerprint == planned.action_fingerprint => {}
                    Some(_) => return Err(ReceiptError::Corrupt),
                    None => {
                        receipt.deliveries.insert(
                            delivery_id.clone(),
                            DeliveryRecord::pending(
                                delivery_id.clone(),
                                planned.name.clone(),
                                planned.action_fingerprint.clone(),
                                now,
                            ),
                        );
                        changed = true;
                    }
                }
                ordered.push(delivery_id);
            }
        }
        if changed {
            persist_file(&self.path, &next)?;
            *guard = next;
        }
        let current = guard.receipts.get(message_id);
        Ok(ordered
            .into_iter()
            .filter_map(|delivery_id| {
                current.and_then(|receipt| receipt.deliveries.get(&delivery_id).cloned())
            })
            .collect())
    }

    /// Current per-handler delivery records for one receipt, in plan order.
    #[must_use]
    pub fn delivery_records(&self, message_id: &str) -> Vec<DeliveryRecord> {
        let guard = self.lock();
        let Some(record) = guard.receipts.get(message_id) else {
            return Vec::new();
        };
        let Some(plan) = record.handler_plan.as_ref() else {
            return Vec::new();
        };
        plan.handlers
            .iter()
            .filter_map(|planned| {
                let delivery_id = delivery_id_for(
                    &self.subscription_id,
                    message_id,
                    &planned.name,
                    &planned.action_fingerprint,
                );
                record.deliveries.get(&delivery_id).cloned()
            })
            .collect()
    }

    /// Starts one attempt for a planned or due retry-wait delivery.
    ///
    /// The `attempting` state is persisted before the caller sends anything, so
    /// a crash after the remote side might have accepted the request can never
    /// be mistaken for a provably non-dispatched attempt.
    ///
    /// Returns the attempt ordinal, or `None` when the delivery is already
    /// final, in flight, or scheduled for a later retry.
    pub fn begin_delivery_attempt(
        &self,
        message_id: &str,
        delivery_id: &str,
    ) -> Result<Option<u32>, ReceiptError> {
        let mut guard = self.lock();
        let now = now_millis();
        let mut next = guard.clone();
        let Some(receipt) = next.receipts.get_mut(message_id) else {
            return Ok(None);
        };
        if receipt.state != ReceiptStatus::Pending {
            return Ok(None);
        }
        let Some(delivery) = receipt.deliveries.get_mut(delivery_id) else {
            return Err(ReceiptError::Corrupt);
        };
        let actionable = match delivery.state {
            DeliveryState::Pending => true,
            DeliveryState::RetryWait => delivery.next_retry_at_ms.is_some_and(|at| at <= now),
            _ => false,
        };
        if !actionable {
            return Ok(None);
        }
        delivery.state = DeliveryState::Attempting;
        delivery.attempts = delivery.attempts.saturating_add(1);
        delivery.next_retry_at_ms = None;
        delivery.updated_at_ms = now;
        let attempt = delivery.attempts;
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(Some(attempt))
    }

    /// Returns an attempt that was never sent (dispatch admission denied) to a
    /// due retry without pretending the delivery was attempted. A first
    /// attempt returns to `pending`; a retry attempt returns to `retry_wait`
    /// with an immediate deadline, so reopening the state remains valid.
    pub fn abort_delivery_attempt(
        &self,
        message_id: &str,
        delivery_id: &str,
        attempt: u32,
    ) -> Result<bool, ReceiptError> {
        self.update_delivery_attempt(message_id, delivery_id, attempt, |delivery, now| {
            if delivery.attempts <= 1 {
                delivery.state = DeliveryState::Pending;
                delivery.attempts = 0;
                delivery.next_retry_at_ms = None;
                delivery.last_error_class = None;
            } else {
                delivery.state = DeliveryState::RetryWait;
                delivery.next_retry_at_ms = Some(now);
                delivery.last_error_class = Some("dispatch_deferred".to_owned());
            }
        })
    }

    /// Records a positive acknowledgement for the exact in-flight attempt.
    pub fn record_delivery_accepted(
        &self,
        message_id: &str,
        delivery_id: &str,
        attempt: u32,
        status_code: u16,
    ) -> Result<bool, ReceiptError> {
        self.update_delivery_attempt(message_id, delivery_id, attempt, |delivery, now| {
            delivery.state = DeliveryState::Accepted;
            delivery.accepted_at_ms = Some(now);
            delivery.last_error_class = None;
            delivery.last_status_code = Some(status_code);
            delivery.next_retry_at_ms = None;
        })
    }

    /// Schedules a bounded safe retry after a provably non-dispatched attempt.
    pub fn record_delivery_retry(
        &self,
        message_id: &str,
        delivery_id: &str,
        attempt: u32,
        next_retry_at_ms: i64,
        error_class: &str,
    ) -> Result<bool, ReceiptError> {
        self.update_delivery_attempt(message_id, delivery_id, attempt, |delivery, _now| {
            delivery.state = DeliveryState::RetryWait;
            delivery.next_retry_at_ms = Some(next_retry_at_ms);
            delivery.last_error_class = Some(error_class.to_owned());
            delivery.last_status_code = None;
        })
    }

    /// Records an unprovable send outcome; it is never automatically retried.
    pub fn record_delivery_uncertain(
        &self,
        message_id: &str,
        delivery_id: &str,
        attempt: u32,
        error_class: &str,
        status_code: Option<u16>,
    ) -> Result<bool, ReceiptError> {
        self.update_delivery_attempt(message_id, delivery_id, attempt, |delivery, _now| {
            delivery.state = DeliveryState::Uncertain;
            delivery.next_retry_at_ms = None;
            delivery.last_error_class = Some(error_class.to_owned());
            delivery.last_status_code = status_code;
        })
    }

    /// Records a terminal delivery that needs an operator decision.
    pub fn record_delivery_terminal(
        &self,
        message_id: &str,
        delivery_id: &str,
        attempt: u32,
        terminal_reason: &str,
        error_class: &str,
        status_code: Option<u16>,
    ) -> Result<bool, ReceiptError> {
        self.update_delivery_attempt(message_id, delivery_id, attempt, |delivery, now| {
            delivery.state = DeliveryState::Terminal;
            delivery.next_retry_at_ms = None;
            delivery.last_error_class = Some(error_class.to_owned());
            delivery.last_status_code = status_code;
            delivery.terminal_at_ms = Some(now);
            delivery.terminal_reason = Some(terminal_reason.to_owned());
        })
    }

    fn update_delivery_attempt<F>(
        &self,
        message_id: &str,
        delivery_id: &str,
        attempt: u32,
        update: F,
    ) -> Result<bool, ReceiptError>
    where
        F: FnOnce(&mut DeliveryRecord, i64),
    {
        let mut guard = self.lock();
        let now = now_millis();
        let mut next = guard.clone();
        let Some(receipt) = next.receipts.get_mut(message_id) else {
            return Ok(false);
        };
        if receipt.state != ReceiptStatus::Pending {
            return Ok(false);
        }
        let Some(delivery) = receipt.deliveries.get_mut(delivery_id) else {
            return Err(ReceiptError::Corrupt);
        };
        if delivery.state != DeliveryState::Attempting || delivery.attempts != attempt {
            return Ok(false);
        }
        update(delivery, now);
        delivery.updated_at_ms = now;
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(true)
    }

    /// Earliest future retry deadline for one receipt, when one is scheduled.
    #[must_use]
    pub fn retry_deadline(&self, message_id: &str) -> Option<i64> {
        self.lock().receipts.get(message_id).and_then(|receipt| {
            receipt
                .deliveries
                .values()
                .filter(|delivery| delivery.state == DeliveryState::RetryWait)
                .filter_map(|delivery| delivery.next_retry_at_ms)
                .min()
        })
    }

    /// Marks one pending receipt handled once every planned handler delivery is
    /// final, dropping the retained event body. Returns the recorded outcome.
    pub fn finish_receipt_if_ready(
        &self,
        message_id: &str,
    ) -> Result<Option<String>, ReceiptError> {
        let mut guard = self.lock();
        let now = now_millis();
        let mut next = guard.clone();
        let Some(receipt) = next.receipts.get_mut(message_id) else {
            return Ok(None);
        };
        if receipt.state != ReceiptStatus::Pending {
            return Ok(None);
        }
        let Some(outcome) = receipt_outcome(&self.subscription_id, receipt) else {
            return Ok(None);
        };
        receipt.state = ReceiptStatus::Handled;
        receipt.event = None;
        receipt.handled_at_ms = Some(now);
        receipt.outcome = Some(outcome.clone());
        receipt.blocked_reason = None;
        persist_file(&self.path, &next)?;
        *guard = next;
        Ok(Some(outcome))
    }

    /// Aggregate ledger health for the generated status contract.
    #[must_use]
    pub fn delivery_health(&self) -> DeliveryHealth {
        let guard = self.lock();
        let now = now_millis();
        let mut health = DeliveryHealth::default();
        for receipt in guard.receipts.values() {
            if receipt.state == ReceiptStatus::Pending {
                health.pending_receipts += 1;
            }
            for delivery in receipt.deliveries.values() {
                match delivery.state {
                    DeliveryState::Pending => health.pending += 1,
                    DeliveryState::Attempting => health.attempting += 1,
                    DeliveryState::RetryWait => {
                        health.retry_wait += 1;
                        if delivery.next_retry_at_ms.is_some_and(|at| at <= now) {
                            health.due_retry_wait += 1;
                        }
                    }
                    DeliveryState::Accepted => health.accepted += 1,
                    DeliveryState::Uncertain => health.uncertain += 1,
                    DeliveryState::Terminal => health.terminal += 1,
                }
            }
        }
        health
    }

    fn lock(&self) -> MutexGuard<'_, ReceiptFile> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn receipt_outcome(subscription_id: &str, receipt: &ReceiptRecord) -> Option<String> {
    let plan = receipt.handler_plan.as_ref()?;
    if plan.handlers.is_empty() {
        return Some("no_match".to_owned());
    }
    if receipt.deliveries.is_empty() {
        return None;
    }
    let mut any_uncertain = false;
    let mut any_terminal = false;
    for planned in &plan.handlers {
        let delivery_id = delivery_id_for(
            subscription_id,
            &receipt.message_id,
            &planned.name,
            &planned.action_fingerprint,
        );
        let delivery = receipt.deliveries.get(&delivery_id)?;
        match delivery.state {
            DeliveryState::Accepted => {}
            DeliveryState::Uncertain => any_uncertain = true,
            DeliveryState::Terminal => any_terminal = true,
            DeliveryState::Pending | DeliveryState::Attempting | DeliveryState::RetryWait => {
                return None;
            }
        }
    }
    let outcome = if any_uncertain {
        "uncertain"
    } else if any_terminal {
        "failed"
    } else {
        "delivered"
    };
    Some(outcome.to_owned())
}

impl ReceiptFile {
    fn prune_for_capacity(&mut self, max: usize) {
        while self.receipts.len() >= max {
            let Some(oldest) = self
                .receipts
                .values()
                .filter(|record| record.state == ReceiptStatus::Handled)
                .min_by_key(|record| record.received_at_ms)
                .map(|record| record.message_id.clone())
            else {
                return;
            };
            self.receipts.remove(&oldest);
        }
    }
}

fn validate_file(file: &ReceiptFile) -> Result<(), ReceiptError> {
    for (key, record) in &file.receipts {
        if key != &record.message_id || record.message_id.is_empty() {
            return Err(ReceiptError::Corrupt);
        }
        if record.state == ReceiptStatus::Pending && record.event.is_none() {
            return Err(ReceiptError::Corrupt);
        }
        if record.state == ReceiptStatus::Handled && record.outcome.is_none() {
            return Err(ReceiptError::Corrupt);
        }
        match &record.handler_plan {
            Some(plan) => {
                if plan.config_version.is_empty() || !is_lowercase_sha256(&plan.config_version) {
                    return Err(ReceiptError::Corrupt);
                }
                let mut names = std::collections::BTreeSet::new();
                for planned in &plan.handlers {
                    if planned.name.is_empty() || !is_lowercase_sha256(&planned.action_fingerprint)
                    {
                        return Err(ReceiptError::Corrupt);
                    }
                    if !names.insert(planned.name.as_str()) {
                        return Err(ReceiptError::Corrupt);
                    }
                }
            }
            None if record.state == ReceiptStatus::Pending => {
                return Err(ReceiptError::Corrupt);
            }
            None => {}
        }
        if record
            .duplicate_disposition
            .as_deref()
            .is_some_and(|disposition| disposition != DEDUPLICATED_DISPOSITION)
        {
            return Err(ReceiptError::Corrupt);
        }
        if record.blocked_reason.as_ref().is_some_and(String::is_empty) {
            return Err(ReceiptError::Corrupt);
        }
        validate_delivery_ledger(file, record)?;
    }
    if file
        .degraded
        .as_ref()
        .is_some_and(|degraded| degraded.reason.is_empty())
    {
        return Err(ReceiptError::Corrupt);
    }
    Ok(())
}

/// Converts crash-interrupted attempts into explicit `uncertain` outcomes and
/// finalizes receipts whose planned deliveries are all final. A crash after a
/// send but before its outcome is recorded can never be treated as a provably
/// non-dispatched attempt, so it is never automatically retried.
fn reconcile_interrupted(file: &mut ReceiptFile) -> bool {
    let now = now_millis();
    let mut changed = false;
    let mut interrupted = 0_u64;
    for receipt in file.receipts.values_mut() {
        if receipt.state != ReceiptStatus::Pending {
            continue;
        }
        for delivery in receipt.deliveries.values_mut() {
            if delivery.state == DeliveryState::Attempting {
                delivery.state = DeliveryState::Uncertain;
                delivery.last_error_class = Some("interrupted_before_outcome".to_owned());
                delivery.next_retry_at_ms = None;
                delivery.updated_at_ms = now;
                interrupted += 1;
                changed = true;
            }
        }
        if let Some(outcome) = receipt_outcome(&file.subscription_id, receipt) {
            receipt.state = ReceiptStatus::Handled;
            receipt.event = None;
            receipt.handled_at_ms = Some(now);
            receipt.outcome = Some(outcome);
            receipt.blocked_reason = None;
            changed = true;
        }
    }
    if interrupted > 0 {
        tracing::warn!(
            count = interrupted,
            "recovered interrupted durable deliveries as uncertain"
        );
    }
    changed
}

fn validate_delivery_ledger(
    file: &ReceiptFile,
    record: &ReceiptRecord,
) -> Result<(), ReceiptError> {
    if record.deliveries.is_empty() {
        return Ok(());
    }
    let plan = record.handler_plan.as_ref().ok_or(ReceiptError::Corrupt)?;
    let mut planned = BTreeMap::new();
    for planned_handler in &plan.handlers {
        if planned
            .insert(
                planned_handler.name.as_str(),
                planned_handler.action_fingerprint.as_str(),
            )
            .is_some()
        {
            return Err(ReceiptError::Corrupt);
        }
    }
    if record.deliveries.len() != plan.handlers.len() {
        return Err(ReceiptError::Corrupt);
    }
    for (key, delivery) in &record.deliveries {
        if key != &delivery.delivery_id || delivery.handler_name.is_empty() {
            return Err(ReceiptError::Corrupt);
        }
        if !is_lowercase_sha256(&delivery.action_fingerprint) {
            return Err(ReceiptError::Corrupt);
        }
        let expected = delivery_id_for(
            &file.subscription_id,
            &record.message_id,
            &delivery.handler_name,
            &delivery.action_fingerprint,
        );
        if &expected != key {
            return Err(ReceiptError::Corrupt);
        }
        if planned.get(delivery.handler_name.as_str())
            != Some(&delivery.action_fingerprint.as_str())
        {
            return Err(ReceiptError::Corrupt);
        }
        if delivery.attempts > 1_000 {
            return Err(ReceiptError::Corrupt);
        }
        if delivery
            .last_error_class
            .as_deref()
            .is_some_and(|class| !is_safe_diagnostic(class))
        {
            return Err(ReceiptError::Corrupt);
        }
        if delivery
            .terminal_reason
            .as_deref()
            .is_some_and(|reason| !is_safe_diagnostic(reason))
        {
            return Err(ReceiptError::Corrupt);
        }
        if delivery
            .last_status_code
            .is_some_and(|code| !(100..=599).contains(&code))
        {
            return Err(ReceiptError::Corrupt);
        }
        validate_delivery_state(delivery)?;
    }
    Ok(())
}

fn validate_delivery_state(delivery: &DeliveryRecord) -> Result<(), ReceiptError> {
    let consistent = match delivery.state {
        DeliveryState::Pending => {
            delivery.attempts == 0
                && delivery.next_retry_at_ms.is_none()
                && delivery.accepted_at_ms.is_none()
                && delivery.terminal_at_ms.is_none()
                && delivery.terminal_reason.is_none()
        }
        DeliveryState::Attempting => {
            delivery.attempts > 0
                && delivery.next_retry_at_ms.is_none()
                && delivery.accepted_at_ms.is_none()
                && delivery.terminal_at_ms.is_none()
                && delivery.terminal_reason.is_none()
        }
        DeliveryState::RetryWait => {
            delivery.attempts > 0
                && delivery.next_retry_at_ms.is_some()
                && delivery.accepted_at_ms.is_none()
                && delivery.terminal_at_ms.is_none()
                && delivery.terminal_reason.is_none()
        }
        DeliveryState::Accepted => {
            delivery.accepted_at_ms.is_some()
                && delivery.next_retry_at_ms.is_none()
                && delivery.terminal_at_ms.is_none()
                && delivery.terminal_reason.is_none()
        }
        DeliveryState::Uncertain => {
            delivery.accepted_at_ms.is_none()
                && delivery.next_retry_at_ms.is_none()
                && delivery.terminal_at_ms.is_none()
                && delivery.terminal_reason.is_none()
        }
        DeliveryState::Terminal => {
            delivery.accepted_at_ms.is_none()
                && delivery.next_retry_at_ms.is_none()
                && delivery.terminal_at_ms.is_some()
                && delivery.terminal_reason.is_some()
        }
    };
    if consistent {
        Ok(())
    } else {
        Err(ReceiptError::Corrupt)
    }
}

fn is_safe_diagnostic(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn is_lowercase_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn persist_file(path: &Path, file: &ReceiptFile) -> Result<(), ReceiptError> {
    let payload = serde_json::to_vec(file).map_err(|_| ReceiptError::Corrupt)?;
    atomic_replace(path, &payload)?;
    Ok(())
}

fn atomic_replace(path: &Path, payload: &[u8]) -> std::io::Result<()> {
    let parent = parent_directory(path);
    let filename = path.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "state path has no filename",
        )
    })?;
    let temp_path = loop {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(
            ".{}.{}.{}.tmp",
            filename.to_string_lossy(),
            std::process::id(),
            sequence
        ));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&candidate)
        {
            Ok(mut file) => {
                if let Err(error) = file.write_all(payload).and_then(|()| file.sync_all()) {
                    drop(file);
                    let _ = fs::remove_file(&candidate);
                    return Err(error);
                }
                drop(file);
                break candidate;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    };
    if let Err(error) = fs::rename(&temp_path, path) {
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }
    File::open(parent)?.sync_all()
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    PathBuf::from(name)
}

#[must_use]
pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rite_core::RiteAction;
    use std::collections::BTreeMap;

    fn directory() -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "rite-receipts-{}-{}",
            std::process::id(),
            TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).expect("synthetic receipt directory");
        path
    }

    fn event(body: &str) -> RiteEvent {
        RiteEvent {
            source: "iris".into(),
            event_type: "text".into(),
            action: None,
            timestamp: chrono::DateTime::from_timestamp_millis(1_700_000_000_000).unwrap(),
            severity: rite_core::Severity::Info,
            title: "Synthetic".into(),
            body: Some(body.into()),
            metadata: BTreeMap::new(),
        }
    }

    fn config(path: &Path) -> ReceiptStoreConfig {
        ReceiptStoreConfig {
            path: path.join("receipts.json"),
            max_receipts: MIN_MAX_RECEIPTS,
        }
    }

    fn plan() -> HandlerPlan {
        HandlerPlan {
            config_version: "0".repeat(64),
            handlers: vec![PlannedHandler {
                name: "handler-a".into(),
                action_fingerprint: "1".repeat(64),
            }],
        }
    }

    #[test]
    fn commit_is_atomic_and_duplicate_identity_never_double_receipts() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:http://127.0.0.1:9876").expect("store opens");
        assert_eq!(
            store
                .commit_message("m1", Some("t1"), Some("inc.1"), &event("one"), &plan())
                .expect("commit"),
            CommitOutcome::Accepted
        );
        assert_eq!(store.checkpoint().as_deref(), Some("inc.1"));
        assert_eq!(
            store
                .commit_message("m1", Some("t1"), Some("inc.9"), &event("one"), &plan())
                .expect("duplicate"),
            CommitOutcome::Duplicate
        );
        assert_eq!(store.len(), 1);
        assert_eq!(store.checkpoint().as_deref(), Some("inc.9"));
        drop(store);
        let reopened =
            ReceiptStore::open(&config, "iris:http://127.0.0.1:9876").expect("store reopens");
        assert_eq!(reopened.len(), 1);
        assert_eq!(reopened.pending().len(), 1);
        assert_eq!(reopened.checkpoint().as_deref(), Some("inc.9"));
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn handled_receipts_drop_payload_and_are_pruned_before_pending_records() {
        let dir = directory();
        let config = ReceiptStoreConfig {
            path: dir.join("receipts.json"),
            max_receipts: MIN_MAX_RECEIPTS,
        };
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        for index in 0..MIN_MAX_RECEIPTS {
            let id = format!("m{index}");
            store
                .commit_message(&id, None, None, &event("payload"), &plan())
                .expect("commit");
            if index % 2 == 0 {
                store.mark_handled(&id, "dispatched").expect("handled");
            }
        }
        assert_eq!(store.len(), MIN_MAX_RECEIPTS);
        store
            .commit_message("overflow", None, None, &event("payload"), &plan())
            .expect("capacity admits after pruning one handled record");
        assert_eq!(store.len(), MIN_MAX_RECEIPTS);
        assert_eq!(store.pending().len(), MIN_MAX_RECEIPTS / 2 + 1);
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn capacity_exhaustion_fails_closed_without_dropping_pending_work() {
        let dir = directory();
        let config = ReceiptStoreConfig {
            path: dir.join("receipts.json"),
            max_receipts: MIN_MAX_RECEIPTS,
        };
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        for index in 0..MIN_MAX_RECEIPTS {
            store
                .commit_message(&format!("p{index}"), None, None, &event("payload"), &plan())
                .expect("pending commit");
        }
        assert!(matches!(
            store.commit_message("overflow", None, None, &event("payload"), &plan()),
            Err(ReceiptError::Capacity)
        ));
        assert_eq!(store.len(), MIN_MAX_RECEIPTS);
        assert_eq!(store.pending().len(), MIN_MAX_RECEIPTS);
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn aborted_attempts_stay_valid_and_never_look_sent() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        store
            .commit_message("m1", None, None, &event("payload"), &plan())
            .expect("commit");
        let delivery_id = store.plan_deliveries("m1").expect("plan")[0]
            .delivery_id
            .clone();
        let first = store
            .begin_delivery_attempt("m1", &delivery_id)
            .expect("attempt")
            .expect("first attempt");
        store
            .abort_delivery_attempt("m1", &delivery_id, first)
            .expect("abort");
        let record = &store.delivery_records("m1")[0];
        assert_eq!(record.state, DeliveryState::Pending);
        assert_eq!(record.attempts, 0);

        let first_again = store
            .begin_delivery_attempt("m1", &delivery_id)
            .expect("attempt")
            .expect("first attempt again");
        store
            .record_delivery_retry(
                "m1",
                &delivery_id,
                first_again,
                now_millis() - 1,
                "connect_failed",
            )
            .expect("retry");
        let second = store
            .begin_delivery_attempt("m1", &delivery_id)
            .expect("retry attempt")
            .expect("retry attempt starts");
        assert_eq!(second, 2);
        store
            .abort_delivery_attempt("m1", &delivery_id, second)
            .expect("retry abort");
        let record = &store.delivery_records("m1")[0];
        assert_eq!(record.state, DeliveryState::RetryWait);
        assert_eq!(record.attempts, 2);
        assert_eq!(
            record.last_error_class.as_deref(),
            Some("dispatch_deferred")
        );
        drop(store);
        let reopened = ReceiptStore::open(&config, "iris:test").expect("state stays valid");
        assert_eq!(
            reopened.delivery_records("m1")[0].state,
            DeliveryState::RetryWait
        );
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn pending_delivery_ledgers_are_never_pruned_for_capacity() {
        let dir = directory();
        let config = ReceiptStoreConfig {
            path: dir.join("receipts.json"),
            max_receipts: MIN_MAX_RECEIPTS,
        };
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        for index in 0..MIN_MAX_RECEIPTS {
            let id = format!("d{index}");
            store
                .commit_message(&id, None, None, &event("payload"), &plan())
                .expect("pending commit");
            store.plan_deliveries(&id).expect("delivery plan");
        }
        assert!(matches!(
            store.commit_message("overflow", None, None, &event("payload"), &plan()),
            Err(ReceiptError::Capacity)
        ));
        assert_eq!(store.len(), MIN_MAX_RECEIPTS);
        assert_eq!(
            store.delivery_health().pending,
            u64::try_from(MIN_MAX_RECEIPTS).expect("capacity fits")
        );
        assert!(
            store
                .pending()
                .iter()
                .all(|receipt| !receipt.message_id.is_empty())
        );
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn corrupt_unsupported_and_mismatched_state_fail_closed() {
        let dir = directory();
        let path = dir.join("receipts.json");
        fs::write(&path, b"not json").expect("corrupt state writes");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("private mode");
        assert!(matches!(
            ReceiptStore::open(
                &ReceiptStoreConfig {
                    path: path.clone(),
                    max_receipts: MIN_MAX_RECEIPTS
                },
                "iris:test"
            ),
            Err(ReceiptError::Corrupt)
        ));

        fs::write(
            &path,
            br#"{"schema_version":99,"subscription_id":"iris:test","receipts":{}}"#,
        )
        .expect("unsupported state writes");
        assert!(matches!(
            ReceiptStore::open(
                &ReceiptStoreConfig {
                    path: path.clone(),
                    max_receipts: MIN_MAX_RECEIPTS
                },
                "iris:test"
            ),
            Err(ReceiptError::UnsupportedSchema)
        ));

        fs::write(
            &path,
            br#"{"schema_version":1,"subscription_id":"iris:other","receipts":{}}"#,
        )
        .expect("mismatched state writes");
        assert!(matches!(
            ReceiptStore::open(
                &ReceiptStoreConfig {
                    path: path.clone(),
                    max_receipts: MIN_MAX_RECEIPTS
                },
                "iris:test"
            ),
            Err(ReceiptError::SubscriptionMismatch)
        ));
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn group_readable_state_is_rejected() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        drop(store);
        fs::set_permissions(&config.path, fs::Permissions::from_mode(0o644))
            .expect("insecure mode");
        assert!(matches!(
            ReceiptStore::open(&config, "iris:test"),
            Err(ReceiptError::InsecurePermissions)
        ));
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn degraded_state_survives_reopen_and_clears_after_recovery() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        store
            .mark_degraded("replay_cursor_expired", None)
            .expect("degraded persists");
        drop(store);
        let store = ReceiptStore::open(&config, "iris:test").expect("store reopens");
        assert_eq!(
            store.degraded().expect("degraded survives").reason,
            "replay_cursor_expired"
        );
        store.clear_degraded(Some(42)).expect("degraded clears");
        assert!(store.degraded().is_none());
        assert!(store.is_baseline_complete());
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn receipt_plan_and_duplicate_disposition_are_durable() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        let plan = plan();
        assert_eq!(
            store
                .commit_message("m1", None, Some("inc.1"), &event("one"), &plan)
                .expect("commit"),
            CommitOutcome::Accepted
        );
        let payload: serde_json::Value =
            serde_json::from_slice(&fs::read(&config.path).expect("state reads"))
                .expect("state JSON parses");
        assert_eq!(
            payload["receipts"]["m1"]["handler_plan"],
            serde_json::json!({
                "config_version": plan.config_version,
                "handlers": [{
                    "name": "handler-a",
                    "action_fingerprint": plan.handlers[0].action_fingerprint,
                }],
            })
        );
        assert_eq!(
            store
                .commit_message("m1", None, Some("inc.1"), &event("one"), &plan)
                .expect("duplicate"),
            CommitOutcome::Duplicate
        );
        let payload: serde_json::Value =
            serde_json::from_slice(&fs::read(&config.path).expect("state reads"))
                .expect("state JSON parses");
        assert_eq!(
            payload["receipts"]["m1"]["duplicate_disposition"],
            DEDUPLICATED_DISPOSITION
        );
        drop(store);
        let reopened = ReceiptStore::open(&config, "iris:test").expect("store reopens");
        let pending = reopened.pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].plan.config_version, plan.config_version);
        assert_eq!(pending[0].plan.handlers[0].name, "handler-a");
        assert_eq!(reopened.blocked_reason("m1"), None);
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn group_or_world_writable_state_directory_is_rejected() {
        for mode in [0o775, 0o777, 0o757] {
            let dir = directory();
            fs::set_permissions(&dir, fs::Permissions::from_mode(mode))
                .expect("insecure directory mode");
            let config = config(&dir);
            assert!(
                matches!(
                    ReceiptStore::open(&config, "iris:test"),
                    Err(ReceiptError::InsecurePermissions)
                ),
                "mode {mode:o} must be rejected"
            );
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
                .expect("directory mode restores");
            fs::remove_dir_all(dir).expect("synthetic directory removed");
        }
    }

    #[test]
    fn pinned_handler_plan_resolves_only_the_committed_configuration() {
        fn handler(url: &str) -> RiteHandler {
            RiteHandler {
                name: "h1".into(),
                source: "iris".into(),
                matcher: BTreeMap::new(),
                action: RiteAction::HttpPost {
                    url: url.parse().expect("synthetic URL"),
                    headers: BTreeMap::new(),
                    body_template: None,
                    body_json: None,
                },
            }
        }
        let handlers = vec![handler("http://127.0.0.1:1/a")];
        let plan = handler_plan(&handlers, &event("one")).expect("plan");
        assert_eq!(plan.handlers.len(), 1);
        assert_eq!(plan.handlers[0].name, "h1");
        assert!(resolve_planned_handlers(&handlers, &plan).is_ok());

        let changed = vec![handler("http://127.0.0.1:1/b")];
        let error =
            resolve_planned_handlers(&changed, &plan).expect_err("changed action must fail closed");
        assert!(error.contains("handler configuration changed"), "{error}");

        let renamed = vec![RiteHandler {
            name: "h2".into(),
            ..handler("http://127.0.0.1:1/a")
        }];
        assert!(resolve_planned_handlers(&renamed, &plan).is_err());
    }

    #[test]
    fn blocked_reason_is_persisted_without_advancing_or_clearing_pending_work() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        store
            .commit_message("m1", None, Some("inc.1"), &event("one"), &plan())
            .expect("commit");
        store
            .mark_blocked("m1", "pinned handler 'h1' action changed")
            .expect("blocked persists");
        assert_eq!(store.pending().len(), 1);
        assert_eq!(store.checkpoint().as_deref(), Some("inc.1"));
        drop(store);
        let reopened = ReceiptStore::open(&config, "iris:test").expect("store reopens");
        assert_eq!(
            reopened.blocked_reason("m1").as_deref(),
            Some("pinned handler 'h1' action changed")
        );
        reopened.mark_handled("m1", "dispatched").expect("handled");
        assert_eq!(reopened.blocked_reason("m1"), None);
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    fn two_handler_plan() -> HandlerPlan {
        HandlerPlan {
            config_version: "0".repeat(64),
            handlers: vec![
                PlannedHandler {
                    name: "handler-a".into(),
                    action_fingerprint: "1".repeat(64),
                },
                PlannedHandler {
                    name: "handler-b".into(),
                    action_fingerprint: "2".repeat(64),
                },
            ],
        }
    }

    #[test]
    fn delivery_ledger_tracks_each_handler_independently() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        store
            .commit_message(
                "m1",
                None,
                Some("inc.1"),
                &event("payload"),
                &two_handler_plan(),
            )
            .expect("commit");
        let planned = store.plan_deliveries("m1").expect("plan");
        assert_eq!(planned.len(), 2);
        assert!(
            planned
                .iter()
                .all(|delivery| delivery.state == DeliveryState::Pending)
        );
        let first_id = planned[0].delivery_id.clone();
        let second_id = planned[1].delivery_id.clone();

        let first_attempt = store
            .begin_delivery_attempt("m1", &first_id)
            .expect("first attempt")
            .expect("first attempt starts");
        assert_eq!(first_attempt, 1);
        assert_eq!(
            store.delivery_records("m1")[0].state,
            DeliveryState::Attempting,
            "attempting must be durable before any send"
        );
        store
            .record_delivery_accepted("m1", &first_id, first_attempt, 204)
            .expect("first accepted");

        let second_attempt = store
            .begin_delivery_attempt("m1", &second_id)
            .expect("second attempt")
            .expect("second attempt starts");
        store
            .record_delivery_retry(
                "m1",
                &second_id,
                second_attempt,
                now_millis() - 1,
                "connect_failed",
            )
            .expect("retry scheduled");
        assert_eq!(
            store.finish_receipt_if_ready("m1").expect("finish check"),
            None,
            "receipt is not complete while a retry is scheduled"
        );

        let replanned = store.plan_deliveries("m1").expect("replan");
        assert_eq!(replanned[0].state, DeliveryState::Accepted);
        assert_eq!(replanned[1].state, DeliveryState::RetryWait);
        assert_eq!(
            store
                .begin_delivery_attempt("m1", &first_id)
                .expect("accepted"),
            None,
            "an accepted sibling is never attempted again"
        );

        let second_retry = store
            .begin_delivery_attempt("m1", &second_id)
            .expect("due retry")
            .expect("due retry starts");
        assert_eq!(second_retry, 2);
        store
            .record_delivery_uncertain(
                "m1",
                &second_id,
                second_retry,
                "timeout_after_dispatch",
                None,
            )
            .expect("uncertain recorded");
        assert_eq!(
            store.finish_receipt_if_ready("m1").expect("finish"),
            Some("uncertain".to_owned())
        );
        assert!(store.pending().is_empty(), "completed receipt is handled");
        let health = store.delivery_health();
        assert_eq!(health.accepted, 1);
        assert_eq!(health.uncertain, 1);
        assert_eq!(health.pending_receipts, 0);

        drop(store);
        let reopened = ReceiptStore::open(&config, "iris:test").expect("store reopens");
        let records = reopened.delivery_records("m1");
        assert_eq!(records[0].state, DeliveryState::Accepted);
        assert_eq!(
            records[1].last_error_class.as_deref(),
            Some("timeout_after_dispatch")
        );
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn reopen_converts_interrupted_attempt_to_uncertain_without_retry() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        store
            .commit_message("m1", None, Some("inc.1"), &event("payload"), &plan())
            .expect("commit");
        let planned = store.plan_deliveries("m1").expect("plan");
        let delivery_id = planned[0].delivery_id.clone();
        assert_eq!(
            store
                .begin_delivery_attempt("m1", &delivery_id)
                .expect("attempt")
                .expect("attempt starts"),
            1
        );
        drop(store);

        let reopened = ReceiptStore::open(&config, "iris:test").expect("store reopens");
        let records = reopened.delivery_records("m1");
        assert_eq!(records[0].state, DeliveryState::Uncertain);
        assert_eq!(
            records[0].last_error_class.as_deref(),
            Some("interrupted_before_outcome")
        );
        assert_eq!(records[0].attempts, 1);
        assert!(
            reopened.pending().is_empty(),
            "interrupted delivery is final and never retried"
        );
        assert_eq!(
            reopened.delivery_health().uncertain,
            1,
            "interrupted attempt remains visible"
        );
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }

    #[test]
    fn delivery_ledger_never_stores_urls_headers_or_credentials() {
        let dir = directory();
        let config = config(&dir);
        let store = ReceiptStore::open(&config, "iris:test").expect("store opens");
        let handlers = vec![RiteHandler {
            name: "secret-handler".into(),
            source: "iris".into(),
            matcher: BTreeMap::new(),
            action: RiteAction::HttpPost {
                url: "http://127.0.0.1:9/secret-destination"
                    .parse()
                    .expect("url"),
                headers: BTreeMap::from([(
                    "authorization".into(),
                    "Bearer synthetic-secret-value".into(),
                )]),
                body_template: None,
                body_json: None,
            },
        }];
        let plan = handler_plan(&handlers, &event("payload")).expect("plan");
        store
            .commit_message("m1", None, Some("inc.1"), &event("payload"), &plan)
            .expect("commit");
        store.plan_deliveries("m1").expect("plan deliveries");
        let payload = fs::read_to_string(&config.path).expect("state reads");
        assert!(!payload.contains("synthetic-secret-value"));
        assert!(!payload.contains("secret-destination"));
        assert!(!payload.contains("authorization"));
        fs::remove_dir_all(dir).expect("synthetic directory removed");
    }
}
