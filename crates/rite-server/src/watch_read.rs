//! Read-only projection of the committed durable watch snapshot.
//!
//! Generated CLI and HTTP/MCP reads share this module. It reopens the state
//! file through the same fallible decoder the serving coordinator uses and
//! never locks, creates, repairs, arms or evaluates a watch.

use std::path::Path;

use rite_core::RiteWatch;
use rite_core::watch::{
    AttemptPhase, FiringRecord, TerminalOutcome, TerminalResult, WatchFile, WatchRecord,
};
use serde::Serialize;
use serde_json::Value;

use crate::watch_runtime::read_state_file;

/// Failures safe to report from a generated watch read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WatchReadError {
    /// Committed state is missing, unreadable, invalid or incomplete.
    StateUnavailable,
    /// The named watch is not configured.
    NotFound(String),
}

#[derive(Serialize)]
struct WatchList {
    observation_kind: &'static str,
    snapshot_version: Option<u32>,
    snapshot_written_at: Option<i64>,
    watches: Vec<WatchView>,
}

#[derive(Serialize)]
struct WatchEnvelope {
    observation_kind: &'static str,
    snapshot_version: u32,
    snapshot_written_at: i64,
    watch: WatchView,
}

#[derive(Serialize)]
struct WatchView {
    name: String,
    enabled: bool,
    window_secs: u64,
    last_seen: Option<i64>,
    next_deadline: i64,
    last_fired_at: Option<i64>,
    pending: Option<PendingView>,
    last_outcome: Option<OutcomeView>,
    status: &'static str,
}

#[derive(Serialize)]
struct PendingView {
    firing_id: String,
    sequence: u64,
    created_at: i64,
    attempts_reserved: u8,
    uncertain: bool,
    phase: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    eligible_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reserved_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_at: Option<i64>,
}

#[derive(Serialize)]
struct OutcomeView {
    firing_id: String,
    sequence: u64,
    finished_at: i64,
    attempts_reserved: u8,
    result: &'static str,
    uncertain: bool,
}

impl WatchView {
    fn from_record(name: &str, record: &WatchRecord) -> Self {
        let status = if record.pending.is_some() {
            "firing"
        } else if record
            .last_outcome
            .as_ref()
            .is_some_and(|outcome| outcome.uncertain)
        {
            "degraded"
        } else {
            "armed"
        };
        Self {
            name: name.to_owned(),
            enabled: true,
            window_secs: record.window_secs,
            last_seen: record.last_seen_utc_ms,
            next_deadline: record.silence_deadline_utc_ms,
            last_fired_at: record.last_fired_utc_ms,
            pending: record.pending.as_ref().map(PendingView::from_firing),
            last_outcome: record.last_outcome.as_ref().map(OutcomeView::from_outcome),
            status,
        }
    }
}

impl PendingView {
    fn from_firing(firing: &FiringRecord) -> Self {
        let mut view = Self {
            firing_id: firing.id.clone(),
            sequence: firing.sequence,
            created_at: firing.created_at_utc_ms,
            attempts_reserved: firing.attempts_reserved,
            uncertain: firing.uncertain,
            phase: "",
            eligible_at: None,
            reserved_at: None,
            recovery_at: None,
            outcome_at: None,
            retry_at: None,
        };
        match firing.phase {
            AttemptPhase::Ready { eligible_utc_ms } => {
                view.phase = "ready";
                view.eligible_at = Some(eligible_utc_ms);
            }
            AttemptPhase::Attempting {
                reserved_at_utc_ms,
                recovery_at_utc_ms,
            } => {
                view.phase = "attempting";
                view.reserved_at = Some(reserved_at_utc_ms);
                view.recovery_at = Some(recovery_at_utc_ms);
            }
            AttemptPhase::Waiting {
                outcome_at_utc_ms,
                retry_at_utc_ms,
            } => {
                view.phase = "waiting";
                view.outcome_at = Some(outcome_at_utc_ms);
                view.retry_at = Some(retry_at_utc_ms);
            }
        }
        view
    }
}

impl OutcomeView {
    fn from_outcome(outcome: &TerminalOutcome) -> Self {
        let result = match outcome.result {
            TerminalResult::Accepted => "accepted",
            TerminalResult::RetryExhausted => "retry_exhausted",
            TerminalResult::Removed => "removed",
        };
        Self {
            firing_id: outcome.firing_id.clone(),
            sequence: outcome.sequence,
            finished_at: outcome.finished_at_utc_ms,
            attempts_reserved: outcome.attempts_reserved,
            result,
            uncertain: outcome.uncertain,
        }
    }
}

/// Project every configured watch from one committed durable snapshot.
pub(crate) fn list_watches(
    configs: &[RiteWatch],
    state_path: Option<&Path>,
) -> Result<Value, WatchReadError> {
    let Some(file) = load_snapshot(configs, state_path)? else {
        return Ok(serde_json::json!({
            "observation_kind": "durable_snapshot",
            "snapshot_version": null,
            "snapshot_written_at": null,
            "watches": [],
        }));
    };
    let mut watches = Vec::with_capacity(configs.len());
    for config in configs {
        let record = file
            .watches
            .get(&config.name)
            .ok_or(WatchReadError::StateUnavailable)?;
        watches.push(WatchView::from_record(&config.name, record));
    }
    serde_json::to_value(WatchList {
        observation_kind: "durable_snapshot",
        snapshot_version: Some(file.version),
        snapshot_written_at: Some(file.written_at_utc_ms),
        watches,
    })
    .map_err(|_| WatchReadError::StateUnavailable)
}

/// Project one configured watch from one committed durable snapshot.
pub(crate) fn get_watch(
    configs: &[RiteWatch],
    state_path: Option<&Path>,
    name: &str,
) -> Result<Value, WatchReadError> {
    if !configs.iter().any(|watch| watch.name == name) {
        return Err(WatchReadError::NotFound(name.to_owned()));
    }
    let file = load_snapshot(configs, state_path)?.ok_or(WatchReadError::StateUnavailable)?;
    let record = file
        .watches
        .get(name)
        .ok_or(WatchReadError::StateUnavailable)?;
    serde_json::to_value(WatchEnvelope {
        observation_kind: "durable_snapshot",
        snapshot_version: file.version,
        snapshot_written_at: file.written_at_utc_ms,
        watch: WatchView::from_record(name, record),
    })
    .map_err(|_| WatchReadError::StateUnavailable)
}

fn load_snapshot(
    configs: &[RiteWatch],
    state_path: Option<&Path>,
) -> Result<Option<WatchFile>, WatchReadError> {
    if configs.is_empty() {
        return match state_path {
            Some(path) => Ok(read_state_file(path).ok().flatten()),
            None => Ok(None),
        };
    }
    let path = state_path.ok_or(WatchReadError::StateUnavailable)?;
    match read_state_file(path) {
        Ok(Some(file)) => Ok(Some(file)),
        Ok(None) | Err(_) => Err(WatchReadError::StateUnavailable),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
    };

    use serde_json::Value;

    use super::{WatchReadError, get_watch, list_watches};

    static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
    const FIXTURE_CONFIG: &str = include_str!("../../../tests/fixtures/watch-read/watch-read.toml");
    const FIXTURE_STATE: &[u8] =
        include_bytes!("../../../tests/fixtures/watch-read/watch-state.json");

    fn temp_dir() -> PathBuf {
        loop {
            let path = std::env::temp_dir().join(format!(
                "rite-cod483-projection-{}-{}",
                std::process::id(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            ));
            if fs::create_dir(&path).is_ok() {
                return path;
            }
        }
    }

    fn fixture_config() -> crate::RiteConfig {
        crate::load_config(FIXTURE_CONFIG).expect("committed fixture configuration parses")
    }

    fn write_fixture(directory: &Path) -> PathBuf {
        let path = directory.join("watch-state.json");
        fs::write(&path, FIXTURE_STATE).expect("write fixture state");
        path
    }

    fn watch<'a>(list: &'a Value, name: &str) -> &'a Value {
        list["watches"]
            .as_array()
            .expect("watches array")
            .iter()
            .find(|watch| watch["name"] == name)
            .unwrap_or_else(|| panic!("watch {name} is projected"))
    }

    #[test]
    fn projects_every_contract_case_without_events_or_fingerprints() {
        let directory = temp_dir();
        let state_path = write_fixture(&directory);
        let config = fixture_config();
        let list = list_watches(&config.watches, Some(&state_path)).expect("fixture projects");

        assert_eq!(list["observation_kind"], "durable_snapshot");
        assert_eq!(list["snapshot_version"], 1);
        assert_eq!(list["snapshot_written_at"], 1_700_000_900_000_i64);
        assert_eq!(list["watches"].as_array().expect("watches").len(), 8);

        let never_seen = watch(&list, "never-seen");
        assert_eq!(never_seen["enabled"], true);
        assert_eq!(never_seen["window_secs"], 60);
        assert!(never_seen["last_seen"].is_null());
        assert!(never_seen["last_fired_at"].is_null());
        assert!(never_seen["pending"].is_null());
        assert!(never_seen["last_outcome"].is_null());
        assert_eq!(never_seen["next_deadline"], 1_700_000_060_000_i64);
        assert_eq!(never_seen["status"], "armed");

        let overdue = watch(&list, "overdue");
        assert_eq!(overdue["status"], "armed");
        assert_eq!(overdue["next_deadline"], 1_700_000_060_000_i64);

        let firing_ready = watch(&list, "firing-ready");
        assert_eq!(firing_ready["status"], "firing");
        let pending = &firing_ready["pending"];
        assert_eq!(pending["phase"], "ready");
        assert_eq!(pending["firing_id"], "firing-ready:1");
        assert_eq!(pending["sequence"], 1);
        assert_eq!(pending["created_at"], 1_700_000_070_000_i64);
        assert_eq!(pending["attempts_reserved"], 0);
        assert_eq!(pending["uncertain"], false);
        assert_eq!(pending["eligible_at"], 1_700_000_070_000_i64);
        assert!(pending.get("reserved_at").is_none());
        assert!(pending.get("event").is_none());
        assert!(pending.get("action_fingerprint").is_none());

        let firing_attempting = watch(&list, "firing-attempting");
        assert_eq!(firing_attempting["status"], "firing");
        assert_eq!(firing_attempting["pending"]["phase"], "attempting");
        assert_eq!(
            firing_attempting["pending"]["reserved_at"],
            1_700_000_090_000_i64
        );
        assert_eq!(
            firing_attempting["pending"]["recovery_at"],
            1_700_000_105_000_i64
        );

        let retry_wait = watch(&list, "retry-wait");
        assert_eq!(retry_wait["status"], "firing");
        assert_eq!(retry_wait["pending"]["phase"], "waiting");
        assert_eq!(retry_wait["pending"]["outcome_at"], 1_700_000_151_000_i64);
        assert_eq!(retry_wait["pending"]["retry_at"], 1_700_000_156_000_i64);
        assert_eq!(
            retry_wait["last_outcome"]["result"], "accepted",
            "terminal acceptance remains visible while a later firing is pending"
        );

        let accepted = watch(&list, "accepted-duplicate");
        assert_eq!(accepted["status"], "degraded");
        assert_eq!(accepted["last_outcome"]["result"], "accepted");
        assert_eq!(accepted["last_outcome"]["uncertain"], true);
        assert!(accepted["pending"].is_null());

        let exhausted = watch(&list, "exhausted");
        assert_eq!(exhausted["status"], "degraded");
        assert_eq!(exhausted["last_outcome"]["result"], "retry_exhausted");
        assert_eq!(exhausted["last_outcome"]["attempts_reserved"], 3);

        let removed = watch(&list, "removed");
        assert_eq!(removed["status"], "degraded");
        assert_eq!(removed["last_outcome"]["result"], "removed");

        let serialized = list.to_string();
        assert!(
            !serialized.contains("action_fingerprint"),
            "the fingerprint never leaves the durable record"
        );
        assert!(
            !serialized.contains("deadline_exceeded"),
            "the synthetic event never leaves the durable record"
        );
        fs::remove_dir_all(directory).expect("remove fixture directory");
    }

    #[test]
    fn get_watch_returns_one_envelope_and_rejects_unknown_names() {
        let directory = temp_dir();
        let state_path = write_fixture(&directory);
        let config = fixture_config();
        let get = get_watch(&config.watches, Some(&state_path), "retry-wait").expect("watch reads");
        assert_eq!(get["observation_kind"], "durable_snapshot");
        assert_eq!(get["snapshot_version"], 1);
        assert_eq!(get["watch"]["name"], "retry-wait");
        assert_eq!(get["watch"]["pending"]["sequence"], 2);

        assert_eq!(
            get_watch(&config.watches, Some(&state_path), "not-configured"),
            Err(WatchReadError::NotFound("not-configured".to_owned()))
        );
        fs::remove_dir_all(directory).expect("remove fixture directory");
    }

    #[test]
    fn configured_record_missing_from_the_snapshot_is_unavailable() {
        let directory = temp_dir();
        let state_path = write_fixture(&directory);
        let mut config = fixture_config();
        config.watches.push(crate::RiteWatch {
            name: "not-in-state".into(),
            watch_source: vec!["github".into()],
            matcher: std::collections::BTreeMap::from([(
                "event_type".into(),
                rite_core::MatchValue::String("push".into()),
            )]),
            window_secs: 60,
            action: rite_core::RiteAction::HttpPost {
                url: url::Url::parse("http://127.0.0.1:9/watch").expect("synthetic URL"),
                headers: std::collections::BTreeMap::new(),
                body_template: None,
                body_json: None,
            },
        });
        assert_eq!(
            list_watches(&config.watches, Some(&state_path)),
            Err(WatchReadError::StateUnavailable)
        );
        assert_eq!(
            get_watch(&config.watches, Some(&state_path), "not-in-state"),
            Err(WatchReadError::StateUnavailable)
        );
        fs::remove_dir_all(directory).expect("remove fixture directory");
    }

    #[test]
    fn missing_corrupt_and_unsupported_state_are_unavailable() {
        let directory = temp_dir();
        let config = fixture_config();
        assert_eq!(
            list_watches(&config.watches, Some(&directory.join("missing.json"))),
            Err(WatchReadError::StateUnavailable)
        );
        let corrupt = directory.join("corrupt.json");
        fs::write(&corrupt, b"{not json").expect("write corrupt state");
        assert_eq!(
            list_watches(&config.watches, Some(&corrupt)),
            Err(WatchReadError::StateUnavailable)
        );
        let unsupported = directory.join("unsupported.json");
        fs::write(
            &unsupported,
            br#"{"version":99,"high_water_utc_ms":1,"written_at_utc_ms":1,"watches":{}}"#,
        )
        .expect("write unsupported state");
        assert_eq!(
            list_watches(&config.watches, Some(&unsupported)),
            Err(WatchReadError::StateUnavailable)
        );
        assert_eq!(
            list_watches(&config.watches, None),
            Err(WatchReadError::StateUnavailable)
        );
        fs::remove_dir_all(directory).expect("remove fixture directory");
    }

    #[test]
    fn zero_configured_watches_returns_an_empty_list_without_a_snapshot() {
        let config = crate::RiteConfig::default();
        let list = list_watches(&config.watches, None).expect("empty reads succeed");
        assert_eq!(list["observation_kind"], "durable_snapshot");
        assert!(list["snapshot_version"].is_null());
        assert!(list["snapshot_written_at"].is_null());
        assert_eq!(list["watches"], serde_json::json!([]));
        assert_eq!(
            get_watch(&config.watches, None, "anything"),
            Err(WatchReadError::NotFound("anything".to_owned()))
        );
    }

    #[test]
    fn projection_reopens_atomic_replacements_and_never_mutates_the_file() {
        let directory = temp_dir();
        let state_path = write_fixture(&directory);
        let config = fixture_config();

        let first = list_watches(&config.watches, Some(&state_path)).expect("initial read");
        assert_eq!(first["snapshot_written_at"], 1_700_000_900_000_i64);

        let replaced = directory.join("replacement.json");
        let mut replacement: Value = serde_json::from_slice(FIXTURE_STATE).expect("fixture JSON");
        replacement["written_at_utc_ms"] = serde_json::json!(1_700_000_950_000_i64);
        replacement["watches"]["never-seen"]["window_secs"] = serde_json::json!(120_u64);
        replacement["watches"]["never-seen"]["silence_deadline_utc_ms"] =
            serde_json::json!(1_700_000_120_000_i64);
        let replacement_bytes = serde_json::to_vec(&replacement).expect("replacement serializes");
        fs::write(&replaced, &replacement_bytes).expect("write replacement");
        fs::rename(&replaced, &state_path).expect("atomic replacement");
        let before_metadata = fs::metadata(&state_path).expect("replacement metadata");

        let second = list_watches(&config.watches, Some(&state_path)).expect("replacement reads");
        assert_eq!(second["snapshot_written_at"], 1_700_000_950_000_i64);
        assert_eq!(watch(&second, "never-seen")["window_secs"], 120);
        assert_eq!(
            watch(&second, "never-seen")["next_deadline"],
            1_700_000_120_000_i64
        );

        assert_eq!(
            fs::read(&state_path).expect("post-read bytes"),
            replacement_bytes,
            "a read never rewrites the committed file"
        );
        let after_metadata = fs::metadata(&state_path).expect("post-read metadata");
        assert_eq!(
            before_metadata.len(),
            after_metadata.len(),
            "a read never resizes the committed file"
        );
        assert_eq!(
            before_metadata.modified().expect("mtime"),
            after_metadata.modified().expect("mtime"),
            "a read never touches the committed file"
        );
        fs::remove_dir_all(directory).expect("remove fixture directory");
    }
}
