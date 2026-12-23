//! Durable per-handler delivery planning and execution.
//!
//! Durable mode is explicit opt-in through `[sources.iris.receipt_state]`.
//! Every receipt committed by the Iris subscription carries a pinned handler
//! plan; this module turns that plan into one durable delivery record per
//! handler, persists `attempting` before each send, and records an honest
//! bounded outcome afterwards.
//!
//! Retry policy follows the negotiated COD-498/COD-502 contract:
//! - a connect-class failure proves the request never reached the receiving
//!   boundary, so a bounded, capped-backoff retry is safe;
//! - a non-success HTTP response, a post-dispatch timeout, any other transport
//!   error after dispatch, and an interrupted `attempting` record are
//!   `uncertain` and are never automatically retried without a receiving
//!   idempotency contract (none exists);
//! - invalid action construction and exhausted safe retries are `terminal`.
//!
//! Accepted siblings are never re-run: replay consults the per-handler ledger
//! before every attempt.

use std::time::Duration;

use rite_core::{RiteAction, RiteHandler};

use crate::receipts::{
    self, DeliveryRecord, DeliveryState, ReceiptStore, resolve_planned_handlers,
};

/// Bounded execution policy for durable deliveries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryPolicy {
    /// Explicit per-request timeout.
    pub request_timeout: Duration,
    /// Maximum started attempts per handler delivery.
    pub max_attempts: u32,
    /// Base delay for the first safe retry.
    pub base_backoff_ms: u64,
    /// Cap for exponential safe-retry backoff.
    pub max_backoff_ms: u64,
}

impl Default for DeliveryPolicy {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(10),
            max_attempts: 5,
            base_backoff_ms: 500,
            max_backoff_ms: 60_000,
        }
    }
}

impl DeliveryPolicy {
    /// Capped exponential delay after `attempts_made` started attempts.
    #[must_use]
    pub fn retry_delay_millis(&self, attempts_made: u32) -> u64 {
        let shift = attempts_made.saturating_sub(1).min(20);
        self.base_backoff_ms
            .saturating_mul(1_u64 << shift)
            .min(self.max_backoff_ms)
    }
}

/// Counts from one durable-dispatch pass for the process-local metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DispatchReport {
    /// Planned handler deliveries selected for this receipt.
    pub matched: usize,
    /// Deliveries positively acknowledged during this pass.
    pub accepted: usize,
    /// Deliveries that scheduled a safe retry during this pass.
    pub retried: usize,
    /// Deliveries that became uncertain during this pass.
    pub uncertain: usize,
    /// Deliveries that became terminal during this pass.
    pub terminal: usize,
    /// Deliveries skipped because they were final, in flight or not yet due.
    pub skipped: usize,
    /// Receipt outcome, when this pass completed the receipt.
    pub receipt_outcome: Option<String>,
    /// Earliest future retry deadline still scheduled for this receipt.
    pub next_retry_at_ms: Option<i64>,
}

/// Plans and executes every non-final handler delivery of one pending receipt.
///
/// The pinned plan is resolved against the current configuration first; any
/// change fails closed and leaves the receipt pending with a secret-free
/// blocked reason. Delivery planning is persisted before the first attempt.
///
/// # Errors
///
/// Returns a secret-free message when the receipt store cannot persist the
/// plan or an outcome. The receipt remains pending and is retried on restart.
pub(crate) async fn dispatch_receipt(
    store: &ReceiptStore,
    handlers: &[RiteHandler],
    client: &reqwest::Client,
    policy: DeliveryPolicy,
    authorize: &(dyn Fn() -> Option<crate::watch_runtime::ActionDispatchPermit> + Sync),
    message_id: &str,
) -> Result<DispatchReport, String> {
    let Some(work) = store.receipt_work(message_id) else {
        return Ok(DispatchReport::default());
    };
    let matched = match resolve_planned_handlers(handlers, &work.plan) {
        Ok(matched) => matched,
        Err(reason) => {
            tracing::error!(
                receipt = %message_id,
                %reason,
                "pinned handler configuration no longer matches; receipt retained"
            );
            store
                .mark_blocked(message_id, &reason)
                .map_err(|error| format!("cannot persist blocked receipt: {error}"))?;
            return Ok(DispatchReport::default());
        }
    };
    let mut report = DispatchReport {
        matched: matched.len(),
        ..DispatchReport::default()
    };
    let deliveries = store
        .plan_deliveries(message_id)
        .map_err(|error| format!("cannot persist delivery plan: {error}"))?;
    if work.plan.handlers.is_empty() {
        let outcome = store
            .finish_receipt_if_ready(message_id)
            .map_err(|error| format!("cannot persist no-match receipt: {error}"))?;
        report.receipt_outcome = outcome;
        return Ok(report);
    }

    for delivery in deliveries {
        if delivery.state.is_final() || delivery.state == DeliveryState::Attempting {
            report.skipped += 1;
            continue;
        }
        let Some(handler) = matched
            .iter()
            .find(|handler| handler.name == delivery.handler_name)
        else {
            // The pinned plan resolved every selected handler above; a missing
            // one is an internal inconsistency, never a reason to send.
            return Err(format!(
                "pinned handler '{}' is missing after plan resolution",
                delivery.handler_name
            ));
        };
        let Some(attempt) = store
            .begin_delivery_attempt(message_id, &delivery.delivery_id)
            .map_err(|error| format!("cannot persist delivery attempt: {error}"))?
        else {
            report.skipped += 1;
            continue;
        };
        let sent = execute_attempt(
            store,
            client,
            policy,
            authorize,
            message_id,
            &delivery,
            attempt,
            handler,
            &work.event,
        )
        .await?;
        if !sent {
            report.skipped += 1;
            break;
        }
        match store
            .delivery_records(message_id)
            .into_iter()
            .find(|record| record.delivery_id == delivery.delivery_id)
            .map(|record| record.state)
        {
            Some(DeliveryState::Accepted) => report.accepted += 1,
            Some(DeliveryState::RetryWait) => report.retried += 1,
            Some(DeliveryState::Uncertain) => report.uncertain += 1,
            Some(DeliveryState::Terminal) => report.terminal += 1,
            _ => report.skipped += 1,
        }
    }

    report.receipt_outcome = store
        .finish_receipt_if_ready(message_id)
        .map_err(|error| format!("cannot persist completed receipt: {error}"))?;
    if let Some(outcome) = &report.receipt_outcome {
        tracing::info!(
            receipt = %message_id,
            outcome = %outcome,
            "durable delivery receipt completed"
        );
    }
    report.next_retry_at_ms = store.retry_deadline(message_id);
    Ok(report)
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_lines)]
async fn execute_attempt(
    store: &ReceiptStore,
    client: &reqwest::Client,
    policy: DeliveryPolicy,
    authorize: &(dyn Fn() -> Option<crate::watch_runtime::ActionDispatchPermit> + Sync),
    message_id: &str,
    delivery: &DeliveryRecord,
    attempt: u32,
    handler: &RiteHandler,
    event: &rite_core::RiteEvent,
) -> Result<bool, String> {
    let RiteAction::HttpPost {
        url,
        headers,
        body_template,
        body_json,
    } = &handler.action;
    let Ok(request) = crate::http_post_request(
        client,
        url,
        headers,
        body_template.as_deref(),
        body_json.as_ref(),
        event,
    ) else {
        // Deterministic action-construction failure: provably not sent.
        store
            .record_delivery_terminal(
                message_id,
                &delivery.delivery_id,
                attempt,
                "action_build_failed",
                "invalid_action",
                None,
            )
            .map_err(|error| format!("cannot persist terminal delivery: {error}"))?;
        return Ok(true);
    };

    let Some(_permit) = authorize() else {
        // Admission denied before send: no remote side effect is possible, so
        // the attempt is returned to pending rather than recorded as uncertain.
        store
            .abort_delivery_attempt(message_id, &delivery.delivery_id, attempt)
            .map_err(|error| format!("cannot abort delivery attempt: {error}"))?;
        return Ok(false);
    };

    match request.timeout(policy.request_timeout).send().await {
        Ok(response) if response.status().is_success() => {
            store
                .record_delivery_accepted(
                    message_id,
                    &delivery.delivery_id,
                    attempt,
                    response.status().as_u16(),
                )
                .map_err(|error| format!("cannot persist accepted delivery: {error}"))?;
        }
        Ok(response) => {
            // A received non-success response proves neither dispatch nor
            // non-dispatch of a remote side effect. Without an approved
            // receiving idempotency contract it is explicitly uncertain.
            store
                .record_delivery_uncertain(
                    message_id,
                    &delivery.delivery_id,
                    attempt,
                    "http_failure_status",
                    Some(response.status().as_u16()),
                )
                .map_err(|error| format!("cannot persist uncertain delivery: {error}"))?;
        }
        Err(error) if error.is_builder() => {
            store
                .record_delivery_terminal(
                    message_id,
                    &delivery.delivery_id,
                    attempt,
                    "action_build_failed",
                    "invalid_action",
                    None,
                )
                .map_err(|error| format!("cannot persist terminal delivery: {error}"))?;
        }
        Err(error) if error.is_connect() => {
            if attempt >= policy.max_attempts {
                store
                    .record_delivery_terminal(
                        message_id,
                        &delivery.delivery_id,
                        attempt,
                        "attempts_exhausted",
                        "connect_failed",
                        None,
                    )
                    .map_err(|error| format!("cannot persist terminal delivery: {error}"))?;
            } else {
                let delay = policy.retry_delay_millis(attempt);
                let next_retry_at_ms =
                    receipts::now_millis().saturating_add(i64::try_from(delay).unwrap_or(i64::MAX));
                store
                    .record_delivery_retry(
                        message_id,
                        &delivery.delivery_id,
                        attempt,
                        next_retry_at_ms,
                        "connect_failed",
                    )
                    .map_err(|error| format!("cannot persist retry schedule: {error}"))?;
            }
        }
        Err(error) if error.is_timeout() => {
            store
                .record_delivery_uncertain(
                    message_id,
                    &delivery.delivery_id,
                    attempt,
                    "timeout_after_dispatch",
                    None,
                )
                .map_err(|error| format!("cannot persist uncertain delivery: {error}"))?;
        }
        Err(_) => {
            store
                .record_delivery_uncertain(
                    message_id,
                    &delivery.delivery_id,
                    attempt,
                    "transport_after_dispatch",
                    None,
                )
                .map_err(|error| format!("cannot persist uncertain delivery: {error}"))?;
        }
    }
    Ok(true)
}
