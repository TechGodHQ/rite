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

    fn lock(&self) -> MutexGuard<'_, ReceiptFile> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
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
                for planned in &plan.handlers {
                    if planned.name.is_empty() || !is_lowercase_sha256(&planned.action_fingerprint)
                    {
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

fn now_millis() -> i64 {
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
}
