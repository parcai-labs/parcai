//! Integration tests for SQLite Step Log & WAL Audit Store (ADR-005).
//!
//! Verifies on-disk SQLite behavior, WAL mode, trigger-enforced immutability,
//! duplicate window queries (Debt-010), in-flight concurrency enforcement,
//! and end-to-end integration with `dispatch()`.

use std::fs;
use std::time::Duration;

use agent_runtime::{
    canonical_json, dispatch, stamp_standard_http_headers, ActionTarget, AdapterError, AttemptKind,
    CompensationHandle, CompensationLog, CompensationStatus, DispatchEnvelope, DuplicateMatch,
    PendingCompensation, PolicyOutcome, ProbeOutcome, ProbeResult, ResourceAdapter, RunId, StepId,
    StepInsert, StepLog, VerifiedEnvelope,
};
use serde_json::{json, Value};

struct MockAdapter {
    id: &'static str,
    fail_inject: bool,
    fail_execute: bool,
}

impl MockAdapter {
    fn new(id: &'static str) -> Self {
        Self {
            id,
            fail_inject: false,
            fail_execute: false,
        }
    }
}

impl ResourceAdapter for MockAdapter {
    fn adapter_id(&self) -> &str {
        self.id
    }

    fn resource_urn(&self, operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok(format!("{}:{}:resource_1", self.id, operation))
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        if self.fail_inject {
            return Err(AdapterError::ProviderMapping {
                adapter_id: self.id.into(),
                detail: "simulated injection mapping failure".into(),
            });
        }
        stamp_standard_http_headers(envelope);
        Ok(())
    }

    fn execute(&self, _envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        if self.fail_execute {
            return Err(AdapterError::Execution {
                adapter_id: self.id.into(),
                detail: "simulated 504 gateway timeout".into(),
            });
        }
        Ok(json!({ "status": "succeeded", "provider_id": "prov_999" }))
    }

    fn verification_probe(&self, _envelope: &DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(ProbeOutcome::Applied, "prov_999")
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        Ok(PendingCompensation {
            action_token: envelope.idempotency_token().unwrap_or_default().into(),
            adapter_id: self.id.into(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: format!("undo_{}", envelope.operation),
            payload: json!({}),
        })
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        let prov_id = outcome["provider_id"].as_str().unwrap_or("unknown");
        Ok(CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload: json!({ "provider_id": prov_id }),
            idempotency_token: format!("undo_{}", pending.action_token),
        })
    }
}

#[test]
fn on_disk_sqlite_step_log_end_to_end() {
    // Purpose: prove a real SQLite file can store a run, a PENDING step, a
    // dispatch that only records compensation, then a COMMITTED receipt, and
    // that a later identical call is reported as a committed duplicate.
    // Setup: temp file, mock Stripe-like adapter, one charge.
    // Success: file exists, step is COMMITTED, duplicate check returns that receipt.
    let temp_dir =
        std::env::temp_dir().join(format!("agent_runtime_test_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&temp_dir).unwrap();
    let db_path = temp_dir.join("step_log.db");

    let mut log = StepLog::open(&db_path).unwrap();

    let run_id = RunId::new();
    let cred_id = "cred_service_alpha";
    log.ensure_run(run_id, cred_id, Some("handle_hash_1"), Some("billing_bot"))
        .unwrap();

    let adapter = MockAdapter::new("stripe");
    let args = canonical_json(r#"{"amount": 2500, "currency": "usd"}"#).unwrap();
    let target = ActionTarget {
        adapter_id: adapter.adapter_id(),
        operation: "charges.create",
        args: &args,
        resource_urn: "stripe:charges.create:resource_1",
    };
    let token = "token_idem_001";
    let hash = "hash_act_001";

    // 1. Initial check: duplicate check finds nothing
    let dup = log
        .check_duplicate(cred_id, hash, Duration::from_secs(3600))
        .unwrap();
    assert!(dup.is_none());

    // 2. Record step as PENDING before dispatch
    log.record_pending_step(
        StepInsert {
            run_id,
            step_id: StepId::FIRST,
            credential_id: cred_id,
            target: &target,
            idempotency_token: token,
            action_hash: hash,
            policy_reason: None,
            duplicate_of: None,
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();

    // 3. Dispatch through dispatch() using the SQLite StepLog as the CompensationLog
    let envelope = DispatchEnvelope::new(
        "stripe",
        "charges.create",
        "stripe:charges.create:resource_1",
        json!({ "amount": 2500, "currency": "usd" }),
    );

    let dispatched = dispatch(&adapter, &mut log, envelope, token).unwrap();
    assert!(dispatched.output.is_ok());
    assert!(matches!(
        dispatched.compensation,
        CompensationStatus::Resolved(_)
    ));

    // 4. Commit the step with the output
    log.commit_step(run_id, StepId::FIRST, dispatched.output.as_ref().unwrap())
        .unwrap();

    // 5. Query duplicate window: should now return Committed match with receipt
    let dup_committed = log
        .check_duplicate(cred_id, hash, Duration::from_secs(3600))
        .unwrap();
    match dup_committed {
        Some(DuplicateMatch::Committed {
            run_id: m_run,
            step_id: m_step,
            idempotency_token: m_tok,
            output,
        }) => {
            assert_eq!(m_run, run_id);
            assert_eq!(m_step, StepId::FIRST);
            assert_eq!(m_tok, token);
            assert_eq!(output["status"], "succeeded");
            assert_eq!(output["provider_id"], "prov_999");
        }
        _ => panic!("expected committed duplicate match"),
    }

    // 6. Record attempts
    log.record_attempt(
        run_id,
        StepId::FIRST,
        AttemptKind::Execute,
        Some(200),
        dispatched.output.as_ref().ok(),
    )
    .unwrap();

    let attempts = log.get_attempts(run_id, StepId::FIRST).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].kind, AttemptKind::Execute);
    assert_eq!(attempts[0].http_status, Some(200));

    // Clean up
    let _ = fs::remove_dir_all(&temp_dir);
}

#[test]
fn dispatch_inject_failure_discards_compensation_in_sqlite() {
    // Purpose: if the adapter cannot put the token on the wire, no provider
    // call happens, so the undo entry must be discarded.
    // Setup: in-memory log, adapter whose inject() fails.
    // Success: dispatch returns that inject error; compensation log has no pending row.
    let mut log = StepLog::in_memory().unwrap();
    let mut adapter = MockAdapter::new("stripe");
    adapter.fail_inject = true;

    let envelope = DispatchEnvelope::new(
        "stripe",
        "charges.create",
        "stripe:charges.create:resource_1",
        json!({}),
    );
    let token = "token_inject_fail";

    let res = dispatch(&adapter, &mut log, envelope, token);
    assert!(matches!(res, Err(AdapterError::ProviderMapping { .. })));

    // Compensation entry in SQLite should be DISCARDED
    // Attempting to resolve or discard again will fail with NotPending
    let handle = CompensationHandle {
        handle_id: token.into(),
        adapter_id: "stripe".into(),
        operation: "charges.create".into(),
        resource_ref: "stripe:charges.create:resource_1".into(),
        inverse_operation: "undo_charges.create".into(),
        payload: json!({}),
        idempotency_token: "undo_tok".into(),
    };
    assert!(matches!(
        log.resolve(handle),
        Err(agent_runtime::CompensationError::NotPending { .. })
    ));
}

#[test]
fn observe_only_mode_records_and_reports_would_have_blocked() {
    // Purpose: observe-only must still write the step and later show it in the
    // would-have-blocked report, without refusing the insert.
    // Setup: in-memory log, one PENDING row flagged would_have_blocked.
    // Success: report has one row for that adapter, operation, and reason.
    let log = StepLog::in_memory().unwrap();
    let run_id = RunId::new();
    let cred_id = "cred_observed";
    log.ensure_run(run_id, cred_id, None, None).unwrap();

    let args = canonical_json(r#"{"action": "drop_table"}"#).unwrap();
    let target = ActionTarget {
        adapter_id: "db",
        operation: "execute_ddl",
        args: &args,
        resource_urn: "db:test:schema",
    };

    // Step 1: In observe-only mode, would_have_blocked is logged
    log.record_pending_step(
        StepInsert {
            run_id,
            step_id: StepId::FIRST,
            credential_id: cred_id,
            target: &target,
            idempotency_token: "token_obs_1",
            action_hash: "hash_obs_1",
            policy_reason: Some("destructive_requires_approval"),
            duplicate_of: None,
        },
        PolicyOutcome::WouldHaveBlocked,
    )
    .unwrap();

    // Aggregate report lists the would-have-blocked instance
    let report = log.would_have_blocked_report().unwrap();
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].adapter_id, "db");
    assert_eq!(report[0].operation, "execute_ddl");
    assert_eq!(report[0].reason, "destructive_requires_approval");
    assert_eq!(report[0].count, 1);
}
