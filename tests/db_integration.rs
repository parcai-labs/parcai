//! Integration tests for SQLite Step Log & WAL Audit Store (ADR-005).
//!
//! Verifies on-disk SQLite behavior, WAL mode, trigger-enforced immutability,
//! duplicate window queries (Debt-010), in-flight concurrency enforcement,
//! and end-to-end integration with `dispatch()`.

use std::cell::RefCell;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use parcai::{
    canonical_json, dispatch, stamp_standard_http_headers, ActionTarget, AdapterError, AttemptKind,
    CompensationHandle, CompensationLog, CompensationStatus, DbError, DispatchEnvelope,
    DuplicateMatch, FilamentId, IrreversibleCompensation, OperatorResolution, ParcaiDb,
    PendingCompensation, PolicyOutcome, ProbeOutcome, ProbeResult, ResourceAdapter, StepId,
    StepInsert, StepStatus, VerifiedEnvelope,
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
    let temp_dir = std::env::temp_dir().join(format!("parcai_test_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&temp_dir).unwrap();
    let db_path = temp_dir.join("step_log.db");

    let mut log = ParcaiDb::open(&db_path).unwrap();

    let filament_id = FilamentId::new();
    let cred_id = "cred_service_alpha";
    log.ensure_filament(
        filament_id,
        cred_id,
        Some("handle_hash_1"),
        Some("billing_bot"),
    )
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
            filament_id,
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

    // 3. Dispatch through dispatch() using the SQLite ParcaiDb as the CompensationLog
    let envelope = DispatchEnvelope::new(
        "stripe",
        "charges.create",
        "stripe:charges.create:resource_1",
        json!({ "amount": 2500, "currency": "usd" }),
    );

    let dispatched = dispatch(&adapter, &mut log, envelope, token, None).unwrap();
    assert!(dispatched.output.is_ok());
    assert!(matches!(
        dispatched.compensation,
        CompensationStatus::Resolved(_)
    ));

    // 4. Commit the step with the output
    log.commit_step(
        filament_id,
        StepId::FIRST,
        dispatched.output.as_ref().unwrap(),
    )
    .unwrap();

    // 5. Query duplicate window: should now return Committed match with receipt
    let dup_committed = log
        .check_duplicate(cred_id, hash, Duration::from_secs(3600))
        .unwrap();
    match dup_committed {
        Some(DuplicateMatch::Committed {
            filament_id: m_run,
            step_id: m_step,
            idempotency_token: m_tok,
            output,
        }) => {
            assert_eq!(m_run, filament_id);
            assert_eq!(m_step, StepId::FIRST);
            assert_eq!(m_tok, token);
            assert_eq!(output["status"], "succeeded");
            assert_eq!(output["provider_id"], "prov_999");
        }
        _ => panic!("expected committed duplicate match"),
    }

    // 6. Record attempts
    log.record_attempt(
        filament_id,
        StepId::FIRST,
        AttemptKind::Execute,
        Some(200),
        dispatched.output.as_ref().ok(),
    )
    .unwrap();

    let attempts = log.get_attempts(filament_id, StepId::FIRST).unwrap();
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
    let mut log = ParcaiDb::in_memory().unwrap();
    let mut adapter = MockAdapter::new("stripe");
    adapter.fail_inject = true;

    let envelope = DispatchEnvelope::new(
        "stripe",
        "charges.create",
        "stripe:charges.create:resource_1",
        json!({}),
    );
    let token = "token_inject_fail";

    let res = dispatch(&adapter, &mut log, envelope, token, None);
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
        Err(parcai::CompensationError::NotPending { .. })
    ));
}

#[test]
fn observe_only_mode_records_and_reports_would_have_blocked() {
    // Purpose: observe-only must still write the step and later show it in the
    // would-have-blocked report, without refusing the insert.
    // Setup: in-memory log, one PENDING row flagged would_have_blocked.
    // Success: report has one row for that adapter, operation, and reason.
    let log = ParcaiDb::in_memory().unwrap();
    let filament_id = FilamentId::new();
    let cred_id = "cred_observed";
    log.ensure_filament(filament_id, cred_id, None, None)
        .unwrap();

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
            filament_id,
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

/// Opens the same SQLite file during execute() so we can see the step row
/// while dispatch still holds the other connection.
struct ExecuteSeesPendingAdapter {
    db_path: PathBuf,
    filament_id: FilamentId,
    step_id: StepId,
    status_during_execute: RefCell<Option<StepStatus>>,
}

impl ResourceAdapter for ExecuteSeesPendingAdapter {
    fn adapter_id(&self) -> &str {
        "stripe"
    }

    fn resource_urn(&self, _operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok("stripe:charges.create:resource_1".into())
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        stamp_standard_http_headers(envelope);
        Ok(())
    }

    fn execute(&self, _envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let reader = ParcaiDb::open(&self.db_path).expect("second connection to the WAL file");
        let status = reader
            .get_step(self.filament_id, self.step_id)
            .expect("step lookup")
            .map(|row| row.status);
        *self.status_during_execute.borrow_mut() = status;
        Ok(json!({ "provider_id": "ch_live" }))
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(ProbeOutcome::Applied, envelope.resource_ref.clone())
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        Ok(PendingCompensation {
            action_token: envelope.idempotency_token().unwrap_or_default().into(),
            adapter_id: self.adapter_id().into(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: "undo_charges.create".into(),
            payload: json!({}),
        })
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        Ok(CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload: json!({ "provider_id": outcome["provider_id"] }),
            idempotency_token: format!("undo_{}", pending.action_token),
        })
    }
}

#[test]
fn dispatch_writes_pending_before_execute_then_committed() {
    // Purpose: dispatch, not the test, must write the WAL step. The provider
    // call (execute) may run only after that row is PENDING. After a successful
    // provider call the same row must be COMMITTED.
    // Setup: on-disk SQLite so execute() can open a second connection and read
    // the row. The test does not call record_pending_step or commit_step.
    // Success: during execute the row is PENDING; after dispatch it is COMMITTED.
    let temp_dir = std::env::temp_dir().join(format!("parcai_tdd_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&temp_dir).unwrap();
    let db_path = temp_dir.join("step_log.db");

    let mut log = ParcaiDb::open(&db_path).unwrap();
    let filament_id = FilamentId::new();
    let cred_id = "cred_tdd";
    log.ensure_filament(filament_id, cred_id, None, None)
        .unwrap();

    let adapter = ExecuteSeesPendingAdapter {
        db_path: db_path.clone(),
        filament_id,
        step_id: StepId::FIRST,
        status_during_execute: RefCell::new(None),
    };
    let args = canonical_json(r#"{"amount": 2500, "currency": "usd"}"#).unwrap();
    let target = ActionTarget {
        adapter_id: adapter.adapter_id(),
        operation: "charges.create",
        args: &args,
        resource_urn: "stripe:charges.create:resource_1",
    };
    let token = "token_tdd_001";
    let hash = "hash_tdd_001";

    let envelope = DispatchEnvelope::new(
        "stripe",
        "charges.create",
        "stripe:charges.create:resource_1",
        json!({ "amount": 2500, "currency": "usd" }),
    );

    let dispatched = dispatch(
        &adapter,
        &mut log,
        envelope,
        token,
        Some((
            StepInsert {
                filament_id,
                step_id: StepId::FIRST,
                credential_id: cred_id,
                target: &target,
                idempotency_token: token,
                action_hash: hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .unwrap();
    assert!(dispatched.output.is_ok());

    assert_eq!(
        *adapter.status_during_execute.borrow(),
        Some(StepStatus::Pending),
        "execute must see a PENDING step row; dispatch is supposed to write it before provider I/O"
    );

    let after = log.get_step(filament_id, StepId::FIRST).unwrap().unwrap();
    assert_eq!(after.status, StepStatus::Committed);
    assert_eq!(after.idempotency_token, token);
    assert_eq!(after.action_hash, hash);
    assert_eq!(after.credential_id, cred_id);
    assert_eq!(after.resource_urn, target.resource_urn);
}

/// Scripted provider for the lost-response loop. The test never calls probe
/// or execute itself; `dispatch` must.
struct LostResponseAdapter {
    script: LostResponseScript,
    executes: RefCell<Vec<String>>,
    probes: RefCell<u32>,
    applied: RefCell<Option<Value>>,
}

enum LostResponseScript {
    /// First execute applies the charge, then the response is dropped.
    AppliedThenDrop,
    /// First execute never applies. A later execute with the same token succeeds.
    AbsentThenSucceed,
    /// Both executes fail without applying; both probes confirm absence.
    AlwaysAbsent,
    /// Execute fails and the probe cannot tell whether it applied.
    ProbeIndeterminate,
}

impl LostResponseAdapter {
    fn new(script: LostResponseScript) -> Self {
        Self {
            script,
            executes: RefCell::new(Vec::new()),
            probes: RefCell::new(0),
            applied: RefCell::new(None),
        }
    }
}

impl ResourceAdapter for LostResponseAdapter {
    fn adapter_id(&self) -> &str {
        "stripe"
    }

    fn resource_urn(&self, _operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok("stripe:charges.create:resource_1".into())
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        stamp_standard_http_headers(envelope);
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let token = envelope
            .envelope()
            .idempotency_token()
            .expect("runtime stamps the token before execute")
            .to_string();
        self.executes.borrow_mut().push(token.clone());
        let dropped = Err(AdapterError::Execution {
            adapter_id: self.adapter_id().into(),
            detail: "connection reset after send".into(),
        });
        match self.script {
            LostResponseScript::AppliedThenDrop => {
                let state = json!({ "id": format!("ch_{token}") });
                *self.applied.borrow_mut() = Some(state);
                dropped
            }
            LostResponseScript::AbsentThenSucceed => {
                if self.executes.borrow().len() == 1 {
                    dropped
                } else {
                    let state = json!({ "id": format!("ch_{token}") });
                    *self.applied.borrow_mut() = Some(state.clone());
                    Ok(state)
                }
            }
            LostResponseScript::AlwaysAbsent | LostResponseScript::ProbeIndeterminate => dropped,
        }
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        *self.probes.borrow_mut() += 1;
        let resource_ref = envelope.resource_ref.clone();
        match self.script {
            LostResponseScript::AppliedThenDrop => {
                let state = self
                    .applied
                    .borrow()
                    .clone()
                    .expect("probe runs after the dropped execute applied");
                ProbeResult {
                    outcome: ProbeOutcome::Applied,
                    resource_ref,
                    provider_state: state,
                    detail: String::new(),
                }
            }
            LostResponseScript::AbsentThenSucceed | LostResponseScript::AlwaysAbsent => {
                ProbeResult::new(ProbeOutcome::Absent, resource_ref)
            }
            LostResponseScript::ProbeIndeterminate => ProbeResult {
                outcome: ProbeOutcome::Indeterminate,
                resource_ref,
                provider_state: Value::Null,
                detail: "provider lookup timed out".into(),
            },
        }
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        Ok(PendingCompensation {
            action_token: envelope.idempotency_token().unwrap_or_default().into(),
            adapter_id: self.adapter_id().into(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: "undo_charges.create".into(),
            payload: json!({}),
        })
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        let id = outcome["id"]
            .as_str()
            .ok_or_else(|| AdapterError::CompensationUnresolved {
                adapter_id: self.adapter_id().into(),
                operation: pending.operation.clone(),
                detail: "outcome has no id".into(),
            })?;
        Ok(CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload: json!({ "id": id }),
            idempotency_token: format!("undo_{}", pending.action_token),
        })
    }
}

#[test]
fn a_sever_is_its_own_append_only_row_and_is_not_a_step() {
    // Sever lives in the runtime database but not in the steps table (owner
    // 2026-11-06), so unwind and step numbering never see it. Setup: a filament
    // with no steps, severed, then the file reopened. Success: it reads as
    // severed after reopening, its step count is still 0, a second filament is
    // not severed, and the sever row can be neither deleted nor edited.
    let dir = std::env::temp_dir().join(format!("parcai_sever_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    let severed = FilamentId::new();
    let other = FilamentId::new();
    {
        let log = ParcaiDb::open(&db_path).unwrap();
        log.ensure_filament(severed, "cred", None, None).unwrap();
        log.ensure_filament(other, "cred", None, None).unwrap();
        log.record_sever(severed).unwrap();
    }

    let log = ParcaiDb::open(&db_path).unwrap();
    assert!(log.is_severed(severed).unwrap());
    assert!(!log.is_severed(other).unwrap());
    assert_eq!(log.last_step(severed).unwrap(), 0);

    let raw = rusqlite::Connection::open(parcai::db::filament_file(&db_path, severed)).unwrap();
    assert!(raw.execute("DELETE FROM filament_controls", []).is_err());
    assert!(raw
        .execute("UPDATE filament_controls SET kind = 'mend'", [])
        .is_err());
    fs::remove_dir_all(dir).unwrap();
}

fn insert<'a>(
    filament_id: FilamentId,
    target: &'a ActionTarget<'a>,
    token: &'a str,
    hash: &'a str,
) -> StepInsert<'a> {
    StepInsert {
        filament_id,
        step_id: StepId::FIRST,
        credential_id: "cred_split",
        target,
        idempotency_token: token,
        action_hash: hash,
        policy_reason: None,
        duplicate_of: None,
    }
}

fn split_target(args: &parcai::CanonicalArgs) -> ActionTarget<'_> {
    ActionTarget {
        adapter_id: "aws",
        operation: "provision_aws_ec2",
        args,
        resource_urn: "aws:ec2:instance",
    }
}

fn count(path: &std::path::Path, sql: &str) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

#[test]
fn each_filament_has_its_own_file_and_the_registry_spans_them() {
    // ADR-005 as amended 2026-11-05 and owner 2026-11-06: each filament has
    // its own SQLite file beside PARCAI_DB, and PARCAI_DB is a shared
    // registry. Setup: filaments A and B record the same action under one
    // credential, then B's file is moved away. Success: each step is in its
    // own filament file and not in the registry; while A's identical call is
    // PENDING, B's is refused as in flight; after A commits, the duplicate
    // lookup returns A's receipt; `filaments` and the step dump span both; and with
    // B's file gone, A's step, compensation, and unwind reads still work.
    let dir = std::env::temp_dir().join(format!("parcai_split_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    let a = FilamentId::new();
    let b = FilamentId::new();
    let args = canonical_json(r#"{"instance_type":"t3.micro"}"#).unwrap();
    let target = split_target(&args);

    let mut log = ParcaiDb::open(&db_path).unwrap();
    log.ensure_filament(a, "cred_split", None, Some("a"))
        .unwrap();
    log.ensure_filament(b, "cred_split", None, Some("b"))
        .unwrap();
    log.record_pending_step(
        insert(a, &target, "token_a", "hash_same"),
        PolicyOutcome::Allowed,
    )
    .unwrap();
    assert!(matches!(
        log.record_pending_step(
            insert(b, &target, "token_b", "hash_same"),
            PolicyOutcome::Allowed
        ),
        Err(DbError::ConcurrentInFlight { .. })
    ));
    log.record_pending(&PendingCompensation {
        action_token: "token_a".into(),
        adapter_id: "aws".into(),
        operation: "provision_aws_ec2".into(),
        resource_ref: "i-a".into(),
        inverse_operation: "terminate_instances".into(),
        payload: json!({}),
    })
    .unwrap();
    log.commit_step(a, StepId::FIRST, &json!({"instance_id": "i-a"}))
        .unwrap();
    log.record_pending_step(
        insert(b, &target, "token_b", "hash_b"),
        PolicyOutcome::Allowed,
    )
    .unwrap();
    log.commit_step(b, StepId::FIRST, &json!({"instance_id": "i-b"}))
        .unwrap();

    match log
        .check_duplicate("cred_split", "hash_same", Duration::from_secs(3600))
        .unwrap()
    {
        Some(DuplicateMatch::Committed {
            filament_id,
            output,
            ..
        }) => {
            assert_eq!(filament_id, a);
            assert_eq!(output["instance_id"], "i-a");
        }
        other => panic!("expected A's committed receipt, got {other:?}"),
    }
    drop(log);

    let file_a = parcai::db::filament_file(&db_path, a);
    let file_b = parcai::db::filament_file(&db_path, b);
    assert_eq!(file_a, dir.join("filaments").join(format!("{a}.db")));
    assert_eq!(count(&file_a, "SELECT COUNT(*) FROM steps"), 1);
    assert_eq!(
        count(
            &file_a,
            &format!("SELECT COUNT(*) FROM steps WHERE filament_id = '{a}'")
        ),
        1
    );
    assert_eq!(count(&file_b, "SELECT COUNT(*) FROM steps"), 1);
    assert_eq!(count(&db_path, "SELECT COUNT(*) FROM steps"), 0);

    let log = ParcaiDb::open_readonly(&db_path).unwrap();
    assert_eq!(log.list_filaments().unwrap().len(), 2);
    assert_eq!(log.dump_steps().unwrap().len(), 2);
    drop(log);

    fs::rename(&file_b, dir.join("b.moved")).unwrap();
    let mut log = ParcaiDb::open(&db_path).unwrap();
    assert!(log.get_step(a, StepId::FIRST).unwrap().is_some());
    log.resolve(CompensationHandle {
        handle_id: "token_a".into(),
        adapter_id: "aws".into(),
        operation: "provision_aws_ec2".into(),
        resource_ref: "aws:ec2:instance/i-a".into(),
        inverse_operation: "terminate_instances".into(),
        payload: json!({"InstanceId": "i-a"}),
        idempotency_token: "undo_a".into(),
    })
    .unwrap();
    assert_eq!(log.unwind_rows(a, None).unwrap().len(), 1);
    log.mark_compensated("token_a").unwrap();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_registry_index_is_repaired_from_the_filament_files_on_open() {
    // Owner 2026-11-06: the filament file is the source of truth and the
    // registry index is a cache. Setup: a step committed in its filament file
    // while the index still says PENDING (a crash between the two writes),
    // and an index row whose step was never written. Success: after reopening,
    // the first reads as a committed duplicate, and the orphan no longer
    // blocks the same action as in flight.
    let dir = std::env::temp_dir().join(format!("parcai_repair_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    let a = FilamentId::new();
    let args = canonical_json(r#"{"instance_type":"t3.micro"}"#).unwrap();
    let target = split_target(&args);
    {
        let log = ParcaiDb::open(&db_path).unwrap();
        log.ensure_filament(a, "cred_split", None, None).unwrap();
        log.record_pending_step(
            insert(a, &target, "token_a", "hash_a"),
            PolicyOutcome::Allowed,
        )
        .unwrap();
    }
    let file_a = parcai::db::filament_file(&db_path, a);
    rusqlite::Connection::open(&file_a)
        .unwrap()
        .execute(
            "UPDATE steps SET status = 'COMMITTED', output_json = '{\"instance_id\":\"i-a\"}' WHERE step_id = 1",
            [],
        )
        .unwrap();
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute(
            "INSERT INTO action_index (credential_id, action_hash, filament_id, step_id, idempotency_token, status, policy_outcome, created_at)
             VALUES ('cred_split', 'hash_orphan', ?1, 2, 'token_orphan', 'PENDING', 'allowed', strftime('%s','now'))",
            [a.to_string()],
        )
        .unwrap();

    let log = ParcaiDb::open(&db_path).unwrap();
    assert!(matches!(
        log.check_duplicate("cred_split", "hash_a", Duration::from_secs(3600))
            .unwrap(),
        Some(DuplicateMatch::Committed { .. })
    ));
    let next = StepId::new(2).unwrap();
    log.record_pending_step(
        StepInsert {
            step_id: next,
            ..insert(a, &target, "token_next", "hash_orphan")
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_old_single_file_database_is_refused() {
    // Owner 2026-11-06: no migration from the single-file layout. Setup: a
    // PARCAI_DB written in the old layout (a steps table and no format mark).
    // Success: opening it fails with a message that says to move it aside.
    let dir = std::env::temp_dir().join(format!("parcai_old_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE filaments (filament_id TEXT PRIMARY KEY);
             CREATE TABLE steps (filament_id TEXT, step_id INTEGER);",
        )
        .unwrap();
    let error = match ParcaiDb::open(&db_path) {
        Ok(_) => panic!("old layout must be refused"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains("move it aside"), "{error}");
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unwinding_is_a_committed_state_in_the_filament_file() {
    // ADR-007, owner 2026-11-05: the unwind guard is a committed IDLE or
    // UNWINDING row in the filament's own file, so a second process cannot
    // start a second walk. Setup: two separate connections to one PARCAI_DB
    // and one filament. Success: a new filament is IDLE; the first connection
    // moves it to UNWINDING; the second connection sees UNWINDING, cannot
    // begin, and `filaments` shows UNWINDING; after finish it is IDLE and can begin
    // again. The row is in the filament file.
    let dir = std::env::temp_dir().join(format!("parcai_state_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    let first = ParcaiDb::open(&db_path).unwrap();
    let filament_id = FilamentId::new();
    first
        .ensure_filament(filament_id, "cred_state", None, None)
        .unwrap();
    let second = ParcaiDb::open(&db_path).unwrap();

    assert!(!second.is_unwinding(filament_id).unwrap());
    assert!(first.begin_unwind(filament_id).unwrap());
    assert!(second.is_unwinding(filament_id).unwrap());
    assert!(!second.begin_unwind(filament_id).unwrap());
    let listed = ParcaiDb::open_readonly(&db_path)
        .unwrap()
        .list_filaments()
        .unwrap();
    assert_eq!(listed[0].state, "UNWINDING");
    assert_eq!(
        count(
            &parcai::db::filament_file(&db_path, filament_id),
            "SELECT COUNT(*) FROM filament_state WHERE state = 'UNWINDING'"
        ),
        1
    );

    first.finish_unwind(filament_id).unwrap();
    assert!(!second.is_unwinding(filament_id).unwrap());
    assert!(second.begin_unwind(filament_id).unwrap());
    drop((first, second));
    fs::remove_dir_all(dir).unwrap();
}

fn open_lost_response_log(label: &str) -> (ParcaiDb, FilamentId) {
    let temp_dir = std::env::temp_dir().join(format!("parcai_{label}_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&temp_dir).unwrap();
    let log = ParcaiDb::open(temp_dir.join("step_log.db")).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "cred_lost", None, None)
        .unwrap();
    (log, filament_id)
}

fn dispatch_lost_response(
    adapter: &LostResponseAdapter,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    token: &str,
) -> parcai::Dispatched {
    let args = canonical_json(r#"{"amount": 2500, "currency": "usd"}"#).unwrap();
    let target = ActionTarget {
        adapter_id: "stripe",
        operation: "charges.create",
        args: &args,
        resource_urn: "stripe:charges.create:resource_1",
    };
    let envelope = DispatchEnvelope::new(
        "stripe",
        "charges.create",
        "stripe:charges.create:resource_1",
        json!({ "amount": 2500, "currency": "usd" }),
    );
    dispatch(
        adapter,
        log,
        envelope,
        token,
        Some((
            StepInsert {
                filament_id,
                step_id: StepId::FIRST,
                credential_id: "cred_lost",
                target: &target,
                idempotency_token: token,
                action_hash: "hash_lost",
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .expect("lost-response recovery stays inside dispatch")
}

#[test]
fn lost_response_applied_is_committed_without_a_second_execute() {
    // Protects Feature 1 lost-response reconciliation and Section 2.3: after a
    // dropped execute, dispatch probes by the idempotency token before any
    // retry. If the provider already applied the action, the runtime commits
    // that result and does not send it again. The transport error is not the
    // tool result, so the harness does not spend a model call replanning it.
    // Setup: execute applies the charge, then reports a connection reset. The
    // test does not call verification_probe.
    // Success: one execute, attempts EXECUTE then PROBE, step COMMITTED with
    // the probe's provider state, compensation resolved from that state.
    let (mut log, filament_id) = open_lost_response_log("applied");
    let adapter = LostResponseAdapter::new(LostResponseScript::AppliedThenDrop);
    let token = "token_lost_applied";

    let dispatched = dispatch_lost_response(&adapter, &mut log, filament_id, token);

    assert_eq!(
        adapter.executes.borrow().as_slice(),
        &[token.to_string()],
        "a probe that finds the action applied must not execute again"
    );
    assert_eq!(*adapter.probes.borrow(), 1);
    assert_eq!(
        dispatched.output.as_ref().expect("reconciled result"),
        &json!({ "id": format!("ch_{token}") })
    );
    let CompensationStatus::Resolved(handle) = &dispatched.compensation else {
        panic!("expected resolved undo, got {:?}", dispatched.compensation);
    };
    assert_eq!(handle.payload, json!({ "id": format!("ch_{token}") }));

    let step = log.get_step(filament_id, StepId::FIRST).unwrap().unwrap();
    assert_eq!(step.status, StepStatus::Committed);
    assert_eq!(step.idempotency_token, token);
    let attempts = log.get_attempts(filament_id, StepId::FIRST).unwrap();
    assert_eq!(
        attempts.iter().map(|row| row.kind).collect::<Vec<_>>(),
        vec![AttemptKind::Execute, AttemptKind::Probe]
    );
}

#[test]
fn lost_response_absent_is_retried_once_with_the_same_token() {
    // Protects the ghost retry: when the probe says the dropped execute never
    // applied, dispatch sends that same step again with the stored idempotency
    // token. It does not mint a new token and it does not ask the model to retry.
    // Setup: the first execute reports a connection reset and leaves no charge.
    // The probe reports absent. The second execute succeeds.
    // Success: both executes carry the original token, attempts are EXECUTE,
    // PROBE, EXECUTE, and the one step is COMMITTED from the retry response.
    let (mut log, filament_id) = open_lost_response_log("absent");
    let adapter = LostResponseAdapter::new(LostResponseScript::AbsentThenSucceed);
    let token = "token_lost_absent";

    let dispatched = dispatch_lost_response(&adapter, &mut log, filament_id, token);

    assert_eq!(
        adapter.executes.borrow().as_slice(),
        &[token.to_string(), token.to_string()],
        "the ghost retry must reuse the stored idempotency token"
    );
    assert_eq!(*adapter.probes.borrow(), 1);
    assert_eq!(
        dispatched.output.as_ref().expect("retry result"),
        &json!({ "id": format!("ch_{token}") })
    );
    assert!(matches!(
        dispatched.compensation,
        CompensationStatus::Resolved(_)
    ));

    let step = log.get_step(filament_id, StepId::FIRST).unwrap().unwrap();
    assert_eq!(step.status, StepStatus::Committed);
    let attempts = log.get_attempts(filament_id, StepId::FIRST).unwrap();
    assert_eq!(
        attempts.iter().map(|row| row.kind).collect::<Vec<_>>(),
        vec![
            AttemptKind::Execute,
            AttemptKind::Probe,
            AttemptKind::Execute
        ]
    );
}

#[test]
fn lost_response_double_absent_fails_and_discards_compensation() {
    // Protects ADR-003 lost-response recovery and Debt-005 compensation timing.
    // Setup: both sends fail without applying, and both probes confirm absence.
    // Success: stop after one same-token retry, audit each send/probe, persist
    // FAILED and DISCARDED, and leave no compensation to roll back.
    let temp_dir =
        std::env::temp_dir().join(format!("parcai_double_absent_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&temp_dir).unwrap();
    let db_path = temp_dir.join("step_log.db");
    let mut log = ParcaiDb::open(&db_path).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "cred_lost", None, None)
        .unwrap();
    let adapter = LostResponseAdapter::new(LostResponseScript::AlwaysAbsent);
    let token = "token_double_absent";

    let dispatched = dispatch_lost_response(&adapter, &mut log, filament_id, token);

    assert_eq!(
        adapter.executes.borrow().as_slice(),
        &[token.to_string(), token.to_string()]
    );
    assert_eq!(*adapter.probes.borrow(), 2);
    assert!(matches!(
        dispatched.output,
        Err(AdapterError::Execution { .. })
    ));
    let CompensationStatus::Discarded(pending) = dispatched.compensation else {
        panic!("expected discarded compensation");
    };
    assert_eq!(pending.action_token, token);

    drop(log);
    let log = ParcaiDb::open(&db_path).unwrap();
    let step = log.get_step(filament_id, StepId::FIRST).unwrap().unwrap();
    assert_eq!(step.status, StepStatus::Failed);
    assert_eq!(step.idempotency_token, token);
    let attempts = log.get_attempts(filament_id, StepId::FIRST).unwrap();
    assert_eq!(
        attempts.iter().map(|row| row.kind).collect::<Vec<_>>(),
        vec![
            AttemptKind::Execute,
            AttemptKind::Probe,
            AttemptKind::Execute,
            AttemptKind::Probe,
        ]
    );
    let reader =
        rusqlite::Connection::open(parcai::db::filament_file(&db_path, filament_id)).unwrap();
    let status: String = reader
        .query_row(
            "SELECT status FROM compensations WHERE action_token = ?1",
            [token],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status, "DISCARDED");
    drop(reader);
    drop(log);
    fs::remove_dir_all(temp_dir).unwrap();
}

#[test]
fn lost_response_indeterminate_probe_does_not_retry() {
    // Protects "retry only when it is safe" (Section 2.3). If the probe cannot
    // tell applied from absent, dispatch must not send the mutation again.
    // Setup: execute reports a connection reset and the probe stays indeterminate.
    // Success: one execute, one probe, the step is UNKNOWN (the attempt ended
    // and the write may or may not have landed), and the undo stays pending.
    let (mut log, filament_id) = open_lost_response_log("indeterminate");
    let adapter = LostResponseAdapter::new(LostResponseScript::ProbeIndeterminate);
    let token = "token_lost_unknown";

    let dispatched = dispatch_lost_response(&adapter, &mut log, filament_id, token);

    assert_eq!(adapter.executes.borrow().len(), 1);
    assert_eq!(*adapter.probes.borrow(), 1);
    assert!(matches!(
        dispatched.output,
        Err(AdapterError::Execution { .. })
    ));
    assert!(matches!(
        dispatched.compensation,
        CompensationStatus::Pending(_)
    ));

    let step = log.get_step(filament_id, StepId::FIRST).unwrap().unwrap();
    assert_eq!(step.status, StepStatus::Unknown);
    let attempts = log.get_attempts(filament_id, StepId::FIRST).unwrap();
    assert_eq!(
        attempts.iter().map(|row| row.kind).collect::<Vec<_>>(),
        vec![AttemptKind::Execute, AttemptKind::Probe]
    );
}

#[test]
fn resolve_closes_only_a_pending_step() {
    // Owner 2026-11-10: `parcai resolve` closes an UNKNOWN step only. Setup:
    // two pending steps with undos. Success: resolve refuses them while they
    // are still PENDING; after sever --now marks them UNKNOWN, --failed and
    // --committed each close their step, and a second resolve is rejected.
    let temp_dir = std::env::temp_dir().join(format!("parcai_resolve_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&temp_dir).unwrap();
    let db_path = temp_dir.join("step_log.db");
    let mut log = ParcaiDb::open(&db_path).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "cred", None, None)
        .unwrap();

    let args = canonical_json(r#"{"amount": 1}"#).unwrap();
    let target = ActionTarget {
        adapter_id: "stripe",
        operation: "charges.create",
        args: &args,
        resource_urn: "stripe:charge/1",
    };
    for (step, token, hash) in [(1u64, "token-1", "hash-1"), (2, "token-2", "hash-2")] {
        log.record_pending_step(
            StepInsert {
                filament_id,
                step_id: StepId::new(step).unwrap(),
                credential_id: "cred",
                target: &target,
                idempotency_token: token,
                action_hash: hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )
        .unwrap();
    }
    log.record_pending(&PendingCompensation {
        action_token: "token-1".into(),
        adapter_id: "stripe".into(),
        operation: "charges.create".into(),
        resource_ref: "stripe:charge/1".into(),
        inverse_operation: "refund".into(),
        payload: json!({ "amount": 1 }),
    })
    .unwrap();
    log.record_pending(&PendingCompensation {
        action_token: "token-2".into(),
        adapter_id: "stripe".into(),
        operation: "charges.create".into(),
        resource_ref: "stripe:charge/1".into(),
        inverse_operation: "refund".into(),
        payload: json!({ "amount": 1 }),
    })
    .unwrap();

    assert_eq!(log.pending_step_ids(filament_id).unwrap(), vec![1, 2]);
    let still_running = log
        .resolve_step(
            filament_id,
            StepId::new(1).unwrap(),
            OperatorResolution::Failed,
        )
        .unwrap_err();
    assert!(
        still_running.to_string().contains("PENDING"),
        "{still_running}"
    );
    assert_eq!(log.mark_pending_unknown(filament_id).unwrap(), vec![1, 2]);

    log.resolve_step(
        filament_id,
        StepId::new(1).unwrap(),
        OperatorResolution::Failed,
    )
    .unwrap();
    assert_eq!(
        log.get_step(filament_id, StepId::new(1).unwrap())
            .unwrap()
            .unwrap()
            .status,
        StepStatus::Failed
    );
    assert_eq!(
        compensation_status(&db_path, filament_id, "token-1"),
        "DISCARDED"
    );

    log.resolve_step(
        filament_id,
        StepId::new(2).unwrap(),
        OperatorResolution::Committed,
    )
    .unwrap();
    assert_eq!(
        log.get_step(filament_id, StepId::new(2).unwrap())
            .unwrap()
            .unwrap()
            .status,
        StepStatus::Committed
    );
    assert_eq!(
        compensation_status(&db_path, filament_id, "token-2"),
        "RESOLVED"
    );
    assert!(log.pending_step_ids(filament_id).unwrap().is_empty());

    let again = log
        .resolve_step(
            filament_id,
            StepId::new(2).unwrap(),
            OperatorResolution::Failed,
        )
        .unwrap_err();
    assert!(again.to_string().contains("COMMITTED"), "{again}");
    let missing = log
        .resolve_step(
            filament_id,
            StepId::new(9).unwrap(),
            OperatorResolution::Failed,
        )
        .unwrap_err();
    assert!(missing.to_string().contains("not found"), "{missing}");

    drop(log);
    fs::remove_dir_all(temp_dir).unwrap();
}

#[test]
fn a_pending_jira_undo_with_no_done_transition_settles_as_a_pivot() {
    // Tombstone Undo: a Jira create whose workflow has no move into Done
    // cannot be closed. The row starts pending, because the issue does not
    // exist yet. Setup: one committed step and its pending close. Success:
    // settling that row makes it irreversible, and the unwind walk sees the
    // Pivot. A second settle of the same mark is a no-op.
    let dir = std::env::temp_dir().join(format!("parcai_jira_pivot_{}", uuid::Uuid::now_v7()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    let filament_id = FilamentId::new();
    let args = canonical_json(r#"{"project":"PROJ"}"#).unwrap();
    let target = ActionTarget {
        adapter_id: "mcp.atlassian.com",
        operation: "createJiraIssue",
        args: &args,
        resource_urn: "jira:PROJ",
    };
    let mut log = ParcaiDb::open(&db_path).unwrap();
    log.ensure_filament(filament_id, "cred", None, None)
        .unwrap();
    log.record_pending_step(
        StepInsert {
            filament_id,
            step_id: StepId::FIRST,
            credential_id: "cred",
            target: &target,
            idempotency_token: "tok-jira-open",
            action_hash: "hash-jira",
            policy_reason: None,
            duplicate_of: None,
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();
    log.record_pending(&PendingCompensation {
        action_token: "tok-jira-open".into(),
        adapter_id: "mcp.atlassian.com".into(),
        operation: "createJiraIssue".into(),
        resource_ref: "jira:PROJ".into(),
        inverse_operation: "transitionJiraIssue".into(),
        payload: json!({}),
    })
    .unwrap();
    log.commit_step(filament_id, StepId::FIRST, &json!({"key": "PROJ-2"}))
        .unwrap();
    let mark = IrreversibleCompensation {
        action_token: "tok-jira-open".into(),
        adapter_id: "mcp.atlassian.com".into(),
        operation: "createJiraIssue".into(),
        resource_ref: "jira:PROJ".into(),
    };
    log.settle_irreversible(&mark).unwrap();
    log.settle_irreversible(&mark).unwrap();
    let rows = log.unwind_rows(filament_id, None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "IRREVERSIBLE");
    assert!(rows[0].handle.is_none());
    drop(log);
    assert_eq!(
        compensation_status(&db_path, filament_id, "tok-jira-open"),
        "IRREVERSIBLE"
    );
    fs::remove_dir_all(dir).unwrap();
}

fn compensation_status(database: &std::path::Path, filament_id: FilamentId, token: &str) -> String {
    let reader =
        rusqlite::Connection::open(parcai::db::filament_file(database, filament_id)).unwrap();
    reader
        .query_row(
            "SELECT status FROM compensations WHERE action_token = ?1",
            [token],
            |row| row.get(0),
        )
        .unwrap()
}
