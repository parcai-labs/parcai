//! Chosen rewind undoes committed steps newest-first.

use std::cell::RefCell;

use parcai::unwind::spawn_unwind;
use parcai::{
    canonical_json, dispatch, unwind_filament, AbortOutcome, ActionTarget, AdapterError,
    CompensationHandle, DispatchEnvelope, FilamentId, ParcaiDb, PendingCompensation, PivotPass,
    PolicyOutcome, ProbeOutcome, ProbeResult, ResourceAdapter, StepId, StepInsert, StepStatus,
    UnwindRequest, VerifiedEnvelope,
};
use serde_json::{json, Value};

struct WorldAdapter {
    ec2: RefCell<Vec<String>>,
    dns: RefCell<Vec<String>>,
    undos: RefCell<Vec<String>>,
    probe: RefCell<parcai::ProbeOutcome>,
}

impl WorldAdapter {
    fn new() -> Self {
        Self {
            ec2: RefCell::new(Vec::new()),
            dns: RefCell::new(Vec::new()),
            undos: RefCell::new(Vec::new()),
            probe: RefCell::new(parcai::ProbeOutcome::Absent),
        }
    }
}

impl ResourceAdapter for WorldAdapter {
    fn adapter_id(&self) -> &str {
        "demo"
    }

    fn resource_urn(&self, operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok(format!("demo:{operation}"))
    }

    fn inject_idempotency_token(
        &self,
        _envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let envelope = envelope.envelope();
        match envelope.operation.as_str() {
            "provision_aws_ec2" => {
                let id = format!("i-{}", self.ec2.borrow().len() + 1);
                self.ec2.borrow_mut().push(id.clone());
                Ok(json!({"id": id}))
            }
            "create_dns_record" => {
                let id = format!("dns-{}", self.dns.borrow().len() + 1);
                self.dns.borrow_mut().push(id.clone());
                Ok(json!({"id": id}))
            }
            "terminate_instances" => {
                let id = envelope.payload["id"].as_str().unwrap_or("").to_string();
                self.ec2.borrow_mut().retain(|item| item != &id);
                self.undos.borrow_mut().push("terminate_instances".into());
                Ok(json!({"terminated": id}))
            }
            "delete_dns_record" => {
                let id = envelope.payload["id"].as_str().unwrap_or("").to_string();
                self.dns.borrow_mut().retain(|item| item != &id);
                self.undos.borrow_mut().push("delete_dns_record".into());
                Ok(json!({"deleted": id}))
            }
            "send_email" => Ok(json!({"sent": true})),
            other => Err(AdapterError::Execution {
                adapter_id: "demo".into(),
                detail: other.into(),
            }),
        }
    }

    fn verification_probe(&self, envelope: &parcai::DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(*self.probe.borrow(), envelope.resource_ref.clone())
    }

    fn register_compensation(
        &self,
        envelope: &parcai::DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        let inverse = match envelope.operation.as_str() {
            "provision_aws_ec2" => "terminate_instances",
            "create_dns_record" => "delete_dns_record",
            _ => {
                return Err(AdapterError::Irreversible {
                    adapter_id: "demo".into(),
                    operation: envelope.operation.clone(),
                })
            }
        };
        Ok(PendingCompensation {
            action_token: envelope.idempotency_token().unwrap_or_default().into(),
            adapter_id: "demo".into(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: inverse.into(),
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
            payload: json!({"id": outcome["id"]}),
            idempotency_token: format!("undo-{}", pending.action_token),
        })
    }
}

fn commit(
    log: &mut ParcaiDb,
    adapter: &WorldAdapter,
    filament_id: FilamentId,
    step: u64,
    operation: &str,
) {
    let step_id = StepId::new(step).unwrap();
    let token = format!("step-{step}");
    let args = canonical_json("{}").unwrap();
    let urn = format!("demo:{operation}");
    let target = ActionTarget {
        adapter_id: "demo",
        operation,
        args: &args,
        resource_urn: &urn,
    };
    dispatch(
        adapter,
        log,
        DispatchEnvelope::new("demo", operation, urn.clone(), json!({})),
        token.clone(),
        Some((
            StepInsert {
                filament_id,
                step_id,
                credential_id: "demo",
                target: &target,
                idempotency_token: &token,
                action_hash: &format!("hash-{step}"),
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .unwrap();
}

#[test]
fn unwind_before_the_first_step_undoes_dns_then_the_instance() {
    // Protects ADR-007 case 2. A rewind to before step 1 undoes every committed
    // side effect, newest first. Setup: an instance, then a DNS record.
    // Success: the DNS record is deleted before the instance is terminated,
    // and both are gone.
    let dir = std::env::temp_dir().join(format!("rewind-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut log = ParcaiDb::open(dir.join("steps.db")).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    let adapter = WorldAdapter::new();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "create_dns_record");

    let report =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();

    assert_eq!(
        report
            .undone
            .iter()
            .map(|handle| handle.inverse_operation.as_str())
            .collect::<Vec<_>>(),
        vec!["delete_dns_record", "terminate_instances"]
    );
    assert!(adapter.ec2.borrow().is_empty());
    assert!(adapter.dns.borrow().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn irreversible_call_leaves_a_row_the_rewind_can_see() {
    // Protects the rewind halt. A Pivot has no inverse, but the step log must
    // name it or a later rewind cannot stop there. Setup: one send_email.
    // Success: the provider accepted the send, and compensations has one
    // IRREVERSIBLE row for that call.
    let dir = std::env::temp_dir().join(format!("pivot-row-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("steps.db");
    let mut log = ParcaiDb::open(&db).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    let adapter = WorldAdapter::new();
    commit(&mut log, &adapter, filament_id, 1, "send_email");

    let status: String = rusqlite::Connection::open(parcai::db::filament_file(&db, filament_id))
        .unwrap()
        .query_row(
            "SELECT status FROM compensations WHERE action_token = 'step-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status, "IRREVERSIBLE");
    std::fs::remove_dir_all(dir).unwrap();
}

fn open_log(label: &str) -> (std::path::PathBuf, ParcaiDb, FilamentId, WorldAdapter) {
    let dir = std::env::temp_dir().join(format!("{label}-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let log = ParcaiDb::open(dir.join("steps.db")).unwrap();
    let filament_id = FilamentId::new();
    let adapter = WorldAdapter::new();
    (dir, log, filament_id, adapter)
}

fn inverses(report: &parcai::UnwindReport) -> Vec<&str> {
    report
        .undone
        .iter()
        .map(|handle| handle.inverse_operation.as_str())
        .collect()
}

#[test]
fn unwind_refuses_to_walk_past_a_pending_step() {
    // A PENDING step is still in flight. Setup: a committed instance, then a
    // step left PENDING, then a committed DNS record. Success: the unwind
    // fails before any inverse, names sever --now, and leaves both resources.
    let (dir, mut log, filament_id, adapter) = open_log("pending-halt");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    let args = canonical_json("{}").unwrap();
    let target = ActionTarget {
        adapter_id: "demo",
        operation: "send_email",
        args: &args,
        resource_urn: "demo:send_email",
    };
    log.record_pending_step(
        StepInsert {
            filament_id,
            step_id: StepId::new(2).unwrap(),
            credential_id: "demo",
            target: &target,
            idempotency_token: "step-2",
            action_hash: "hash-2",
            policy_reason: None,
            duplicate_of: None,
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");

    let plan = parcai::plan_unwind(&log, filament_id, None, PivotPass::Halt).unwrap_err();
    assert!(plan.contains("Step 2 is PENDING (in flight)."), "{plan}");
    assert!(plan.contains("parcai sever"), "{plan}");
    assert!(plan.contains("--now"), "{plan}");

    let error =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap_err();
    let error = format!("{error:?}");
    assert!(error.contains("Step 2 is PENDING (in flight)."), "{error}");
    assert_eq!(adapter.ec2.borrow().len(), 1);
    assert_eq!(adapter.dns.borrow().len(), 1);
    assert!(!log.is_unwinding(filament_id).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unwind_stops_at_an_unknown_step_even_with_force() {
    // An UNKNOWN step is probed. This probe cannot tell. Setup: a committed
    // instance, then a step marked UNKNOWN, probe indeterminate. Success:
    // force-all undoes nothing, and the report points at parcai resolve.
    let (dir, mut log, filament_id, adapter) = open_log("unknown-halt");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    let args = canonical_json("{}").unwrap();
    let target = ActionTarget {
        adapter_id: "demo",
        operation: "send_email",
        args: &args,
        resource_urn: "demo:send_email",
    };
    log.record_pending_step(
        StepInsert {
            filament_id,
            step_id: StepId::new(2).unwrap(),
            credential_id: "demo",
            target: &target,
            idempotency_token: "step-2",
            action_hash: "hash-2",
            policy_reason: None,
            duplicate_of: None,
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();
    assert_eq!(log.mark_pending_unknown(filament_id).unwrap(), vec![2]);
    *adapter.probe.borrow_mut() = parcai::ProbeOutcome::Indeterminate;

    let plan = parcai::plan_unwind(&log, filament_id, None, PivotPass::ForceAll).unwrap();
    assert!(plan.message.contains("parcai resolve"), "{}", plan.message);
    let report = unwind_filament(
        &adapter,
        &mut log,
        filament_id,
        UnwindRequest {
            keep_through: None,
            pivots: PivotPass::ForceAll,
        },
    )
    .unwrap();
    assert!(inverses(&report).is_empty());
    assert_eq!(report.halted_at, Some(2));
    assert!(
        report
            .notice
            .as_deref()
            .unwrap_or("")
            .contains("parcai resolve"),
        "{:?}",
        report.notice
    );
    assert_eq!(adapter.ec2.borrow().len(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unwind_probe_absent_fails_the_unknown_step_and_continues() {
    // An UNKNOWN step whose probe says the call is not there is a failure.
    // Setup: a committed instance, then an UNKNOWN email, probe absent.
    // Success: the email step is FAILED, and the instance is undone.
    let (dir, mut log, filament_id, adapter) = open_log("unknown-absent");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    leave_unknown(&mut log, filament_id, 2, "send_email");
    *adapter.probe.borrow_mut() = ProbeOutcome::Absent;

    let report =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();
    assert_eq!(inverses(&report), vec!["terminate_instances"]);
    assert!(adapter.ec2.borrow().is_empty());
    assert_eq!(step_status(&log, filament_id, 2), StepStatus::Failed);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unwind_probe_applied_commits_a_pivot_and_stops() {
    // An UNKNOWN Pivot that the probe finds applied is committed and stops
    // the walk. Setup: a committed instance, then an UNKNOWN email, probe
    // applied. Success: the email is COMMITTED, its compensation is
    // IRREVERSIBLE, and the instance stays.
    let (dir, mut log, filament_id, adapter) = open_log("unknown-applied");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    leave_unknown(&mut log, filament_id, 2, "send_email");
    *adapter.probe.borrow_mut() = ProbeOutcome::Applied;

    let report =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();
    assert!(inverses(&report).is_empty());
    assert_eq!(report.halted_at, Some(2));
    assert_eq!(adapter.ec2.borrow().len(), 1);
    assert_eq!(step_status(&log, filament_id, 2), StepStatus::Committed);
    let status: String = rusqlite::Connection::open(parcai::db::filament_file(
        &dir.join("steps.db"),
        filament_id,
    ))
    .unwrap()
    .query_row(
        "SELECT status FROM compensations WHERE action_token = 'step-2'",
        [],
        |row| row.get(0),
    )
    .unwrap();
    assert_eq!(status, "IRREVERSIBLE");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unwind_probe_applied_undoes_an_invertible_unknown_step() {
    // An UNKNOWN invertible step that the probe finds applied is committed
    // and undone, then the walk continues. Setup: a committed instance, then
    // an UNKNOWN DNS record, probe applied. Success: the DNS inverse runs,
    // then the instance is terminated.
    let (dir, mut log, filament_id, adapter) = open_log("unknown-undo");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    leave_unknown(&mut log, filament_id, 2, "create_dns_record");
    *adapter.probe.borrow_mut() = ProbeOutcome::Applied;

    let report =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();
    assert_eq!(
        inverses(&report),
        vec!["delete_dns_record", "terminate_instances"]
    );
    assert!(adapter.ec2.borrow().is_empty());
    assert_eq!(step_status(&log, filament_id, 2), StepStatus::Committed);
    std::fs::remove_dir_all(dir).unwrap();
}

fn leave_unknown(log: &mut ParcaiDb, filament_id: FilamentId, step: u64, operation: &str) {
    let args = canonical_json("{}").unwrap();
    let urn = format!("demo:{operation}");
    let target = ActionTarget {
        adapter_id: "demo",
        operation,
        args: &args,
        resource_urn: &urn,
    };
    let token = format!("step-{step}");
    log.record_pending_step(
        StepInsert {
            filament_id,
            step_id: StepId::new(step).unwrap(),
            credential_id: "demo",
            target: &target,
            idempotency_token: &token,
            action_hash: &format!("hash-{step}"),
            policy_reason: None,
            duplicate_of: None,
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();
    assert_eq!(log.mark_pending_unknown(filament_id).unwrap(), vec![step]);
}

fn step_status(log: &ParcaiDb, filament_id: FilamentId, step: u64) -> StepStatus {
    log.get_step(filament_id, StepId::new(step).unwrap())
        .unwrap()
        .unwrap()
        .status
}

#[test]
fn unwind_stops_at_the_first_pivot_and_leaves_older_steps() {
    // Protects ADR-007: a chosen rewind halts at a Pivot. Setup: an instance,
    // then an email with no inverse, then a DNS record. Success: only the DNS
    // record is undone. The email and the instance stay, and the report names
    // the email's step.
    let (dir, mut log, filament_id, adapter) = open_log("halt");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "send_email");
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");

    let report =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();

    assert_eq!(inverses(&report), vec!["delete_dns_record"]);
    assert_eq!(report.halted_at, Some(2));
    assert_eq!(adapter.ec2.borrow().len(), 1);
    assert!(adapter.dns.borrow().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn force_all_passes_every_pivot_without_inventing_an_undo() {
    // Protects --force-all. Same three steps as the halt test. Success: the
    // DNS record and the instance are undone, the email is not, and its row
    // records the bypass.
    let (dir, mut log, filament_id, adapter) = open_log("force");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "send_email");
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");

    let report = unwind_filament(
        &adapter,
        &mut log,
        filament_id,
        UnwindRequest {
            keep_through: None,
            pivots: PivotPass::ForceAll,
        },
    )
    .unwrap();

    assert_eq!(
        inverses(&report),
        vec!["delete_dns_record", "terminate_instances"]
    );
    assert_eq!(report.halted_at, None);
    let bypassed: Option<i64> = rusqlite::Connection::open(parcai::db::filament_file(
        &dir.join("steps.db"),
        filament_id,
    ))
    .unwrap()
    .query_row(
        "SELECT bypassed_at FROM compensations WHERE action_token = 'step-2'",
        [],
        |row| row.get(0),
    )
    .unwrap();
    assert!(bypassed.is_some());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn force_all_undoes_every_compensatable_step() {
    // Protects parcai unwind --force-all. Same three steps as the halt test.
    // Success: the DNS record and the instance are gone, and no undo was
    // invented for the email.
    let (dir, mut log, filament_id, adapter) = open_log("teardown");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "send_email");
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");

    let report =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::force_all()).unwrap();

    assert_eq!(
        inverses(&report),
        vec!["delete_dns_record", "terminate_instances"]
    );
    assert!(adapter.ec2.borrow().is_empty());
    assert_eq!(
        adapter
            .undos
            .borrow()
            .iter()
            .filter(|name| name.as_str() == "send_email")
            .count(),
        0
    );
    std::fs::remove_dir_all(dir).unwrap();
}

/// Sends inverses only. Each inverse waits until the test opens the gate,
/// and fails if `fail` is set. It can move to the walk's thread.
struct GatedInverses {
    gate: std::sync::mpsc::Receiver<()>,
    sent: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    fail: bool,
    /// Told each time an inverse starts, before it waits at the gate.
    entered: Option<std::sync::mpsc::Sender<()>>,
}

impl ResourceAdapter for GatedInverses {
    fn adapter_id(&self) -> &str {
        "demo"
    }

    fn resource_urn(&self, operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok(format!("demo:{operation}"))
    }

    fn inject_idempotency_token(
        &self,
        _envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        if let Some(entered) = &self.entered {
            let _ = entered.send(());
        }
        let _ = self.gate.recv();
        if self.fail {
            return Err(AdapterError::Execution {
                adapter_id: "demo".into(),
                detail: "inverse refused".into(),
            });
        }
        let operation = envelope.envelope().operation.clone();
        self.sent.lock().unwrap().push(operation);
        Ok(json!({}))
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(ProbeOutcome::Absent, envelope.resource_ref.clone())
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        Err(AdapterError::Irreversible {
            adapter_id: "demo".into(),
            operation: envelope.operation.clone(),
        })
    }

    fn resolve_compensation(
        &self,
        _pending: &PendingCompensation,
        _outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        unreachable!("inverses are not compensated")
    }
}

#[test]
fn unwind_returns_once_unwinding_is_committed_and_finishes_in_the_background() {
    // ADR-007, owner 2026-11-05: from the operator's side unwind is
    // asynchronous. The command commits UNWINDING in the filament file and
    // returns; the walk continues. A second unwind that sees UNWINDING does
    // not start another walk. Setup: an instance and a DNS record, then an
    // unwind whose inverses wait at a gate. Success: the call returns while
    // nothing has been undone and the file says UNWINDING; a second unwind
    // from another connection is refused; after the gate opens the walk
    // undoes DNS then the instance, and the file is IDLE again.
    let (dir, mut log, filament_id, adapter) = open_log("spawn");
    let db = dir.join("steps.db");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "create_dns_record");
    drop(log);

    let (open_gate, gate) = std::sync::mpsc::channel();
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let walk = spawn_unwind(
        GatedInverses {
            gate,
            sent: sent.clone(),
            fail: false,
            entered: None,
        },
        ParcaiDb::open(&db).unwrap(),
        filament_id,
        UnwindRequest::keep(None),
    )
    .unwrap();

    let reader = ParcaiDb::open(&db).unwrap();
    assert!(reader.is_unwinding(filament_id).unwrap());
    assert!(sent.lock().unwrap().is_empty());
    let (_never, idle_gate) = std::sync::mpsc::channel();
    let second = spawn_unwind(
        GatedInverses {
            gate: idle_gate,
            sent: sent.clone(),
            fail: false,
            entered: None,
        },
        ParcaiDb::open(&db).unwrap(),
        filament_id,
        UnwindRequest::keep(None),
    );
    let refused = format!("{:?}", second.expect_err("second unwind refused"));
    assert!(refused.contains("UNWINDING"), "{refused}");

    drop(open_gate);
    let report = walk.join().unwrap().unwrap();
    assert_eq!(
        inverses(&report),
        vec!["delete_dns_record", "terminate_instances"]
    );
    assert_eq!(
        *sent.lock().unwrap(),
        vec!["delete_dns_record", "terminate_instances"]
    );
    assert!(!reader.is_unwinding(filament_id).unwrap());
    drop(reader);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_unwind_whose_inverse_fails_leaves_the_filament_unwinding() {
    // ADR-007, owner 2026-11-05: a walk that does not finish leaves the file
    // UNWINDING, and the next unwind does not resume it (resume is a
    // fast-follow). Setup: one instance, then an unwind whose inverse fails.
    // Success: the unwind returns the error, the file still says UNWINDING,
    // and a second unwind is refused before any inverse is sent.
    let (dir, mut log, filament_id, adapter) = open_log("stuck");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    let (open_gate, gate) = std::sync::mpsc::channel();
    drop(open_gate);
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let failing = GatedInverses {
        gate,
        sent: sent.clone(),
        fail: true,
        entered: None,
    };

    let first = unwind_filament(&failing, &mut log, filament_id, UnwindRequest::keep(None));
    assert!(first.is_err());
    assert!(log.is_unwinding(filament_id).unwrap());

    let second = unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None));
    let refused = format!("{:?}", second.expect_err("second unwind refused"));
    assert!(refused.contains("UNWINDING"), "{refused}");
    assert!(adapter.undos.borrow().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_failed_inverse_says_how_to_retry_the_dead_walk() {
    // A failed undo leaves a dead walk, whatever the provider. Setup: one
    // instance whose terminate is refused. Success: the progress file names
    // the abort command and the next unwind, and it does not call the
    // failure drift or tell the developer to restore a DNS record.
    let (dir, mut log, filament_id, adapter) = open_log("retry-line");
    let db = dir.join("steps.db");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    let (open_gate, gate) = std::sync::mpsc::channel();
    drop(open_gate);
    let failing = GatedInverses {
        gate,
        sent: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        fail: true,
        entered: None,
    };

    let failed = unwind_filament(&failing, &mut log, filament_id, UnwindRequest::keep(None));
    assert!(failed.is_err(), "{failed:?}");
    let progress = std::fs::read_to_string(parcai::unwind_progress_path(&db, filament_id)).unwrap();
    assert!(progress.contains("step 1  error"), "{progress}");
    assert!(
        progress.contains(&format!(
            "When the walk is dead, run `parcai unwind {filament_id} --abort`, then run the unwind again."
        )),
        "{progress}"
    );
    assert!(!progress.contains("State drift"), "{progress}");
    assert!(!progress.contains("Put this record back"), "{progress}");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn abort_finishes_the_undo_in_flight_then_stops_before_the_next() {
    // Owner 2026-11-08: `parcai unwind <id> --abort` is a graceful halt. The
    // request is written to the filament file, and the walk reads it only
    // between steps. Setup: an instance, then a DNS record. The unwind is
    // inside the DNS undo when the abort arrives from another connection.
    // Success: the DNS undo finishes and is recorded, the instance is not
    // terminated, the report says aborted, and the file is IDLE. A later
    // unwind is not stopped by the old request and terminates the instance.
    let (dir, mut log, filament_id, adapter) = open_log("abort");
    let db = dir.join("steps.db");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "create_dns_record");
    drop(log);

    let (open_gate, gate) = std::sync::mpsc::channel();
    let (entered, inside) = std::sync::mpsc::channel();
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let walk = spawn_unwind(
        GatedInverses {
            gate,
            sent: sent.clone(),
            fail: false,
            entered: Some(entered),
        },
        ParcaiDb::open(&db).unwrap(),
        filament_id,
        UnwindRequest::keep(None),
    )
    .unwrap();

    inside.recv().unwrap();
    let operator = ParcaiDb::open(&db).unwrap();
    assert_eq!(
        operator.request_abort(filament_id).unwrap(),
        AbortOutcome::Requested
    );
    open_gate.send(()).unwrap();
    let report = walk.join().unwrap().unwrap();

    assert_eq!(inverses(&report), vec!["delete_dns_record"]);
    assert!(report.aborted);
    assert_eq!(*sent.lock().unwrap(), vec!["delete_dns_record"]);
    assert!(!operator.is_unwinding(filament_id).unwrap());

    let (closed, gate) = std::sync::mpsc::channel();
    drop(closed);
    let mut log = ParcaiDb::open(&db).unwrap();
    let again = unwind_filament(
        &GatedInverses {
            gate,
            sent: sent.clone(),
            fail: false,
            entered: None,
        },
        &mut log,
        filament_id,
        UnwindRequest::keep(None),
    )
    .unwrap();
    assert_eq!(inverses(&again), vec!["terminate_instances"]);
    assert!(!again.aborted);
    drop(operator);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn abort_names_a_missing_or_idle_filament_and_resets_a_dead_walk() {
    // Owner 2026-11-08: --abort only acts on a filament that is unwinding.
    // Setup: an id that was never issued, an IDLE filament, and the same
    // filament after an unwind whose inverse failed, which leaves it
    // UNWINDING with no walk running. Success: the first two are refused
    // with their own answers; the dead walk is reset to IDLE.
    let (dir, mut log, filament_id, adapter) = open_log("abort-answers");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");

    assert_eq!(
        log.request_abort(FilamentId::new()).unwrap(),
        AbortOutcome::NoSuchFilament
    );
    assert_eq!(
        log.request_abort(filament_id).unwrap(),
        AbortOutcome::NotUnwinding
    );

    let (closed, gate) = std::sync::mpsc::channel();
    drop(closed);
    let failing = GatedInverses {
        gate,
        sent: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        fail: true,
        entered: None,
    };
    assert!(unwind_filament(&failing, &mut log, filament_id, UnwindRequest::keep(None)).is_err());
    assert!(log.is_unwinding(filament_id).unwrap());

    assert_eq!(
        log.request_abort(filament_id).unwrap(),
        AbortOutcome::ResetDeadWalk
    );
    assert!(!log.is_unwinding(filament_id).unwrap());

    // A walker killed outright (kill -9, out of memory, container restart)
    // leaves its row and UNWINDING behind, but the OS releases its walk lock.
    // Setup: commit UNWINDING without taking the lock. Success: the walk is
    // treated as dead even though this process (which wrote the row) is alive.
    assert!(log.begin_unwind(filament_id).unwrap());
    assert_eq!(
        log.request_abort(filament_id).unwrap(),
        AbortOutcome::ResetDeadWalk
    );
    assert!(!log.is_unwinding(filament_id).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn preview_keeps_the_named_step_and_names_the_undo_range() {
    // The operator confirms the exact steps before any inverse is sent.
    // Setup: instance, DNS, instance, DNS. The command names step 2.
    // Success: steps 3 and 4 are the undo range, step 2 stays, and the line
    // asks for y.
    let (dir, mut log, filament_id, adapter) = open_log("preview-keep");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "create_dns_record");
    commit(&mut log, &adapter, filament_id, 3, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 4, "create_dns_record");

    let plan = parcai::plan_unwind(&log, filament_id, Some(2), PivotPass::Halt).unwrap();

    assert!(plan.confirm);
    assert_eq!(
        plan.message,
        format!(
            "Undo steps 3-4 in {filament_id}: 3 provision_aws_ec2 through 4 create_dns_record. Step 2 create_dns_record stays. Enter 'y' to continue or 'n' to abort:"
        )
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn preview_stops_at_the_newest_pivot_when_no_step_is_named() {
    // A bare filament unwinds from the top and stops at the first Pivot it
    // hits. Setup: instance, email, DNS, a second email, a second DNS record.
    // Success: only step 5 is in the undo line, and the stop is step 4.
    let (dir, mut log, filament_id, adapter) = open_log("preview-open");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "send_email");
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");
    commit(&mut log, &adapter, filament_id, 4, "send_email");
    commit(&mut log, &adapter, filament_id, 5, "create_dns_record");

    let plan = parcai::plan_unwind(&log, filament_id, None, PivotPass::Halt).unwrap();

    assert!(plan.confirm);
    assert_eq!(
        plan.message,
        format!(
            "Undo step 5 in {filament_id}: 5 create_dns_record. Stop at step 4 send_email (no inverse). Steps 1-4 stay. Enter 'y' to continue or 'n' to abort:"
        )
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn preview_for_force_all_names_the_pivots_it_will_leave() {
    // --force-all continues past Pivots and does not invent an undo for them.
    // Setup: instance, email, DNS. The named step is 1.
    // Success: step 3 is the undo, the email is named as a pivot that stays,
    // and step 1 stays.
    let (dir, mut log, filament_id, adapter) = open_log("preview-force");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "send_email");
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");

    let plan = parcai::plan_unwind(&log, filament_id, Some(1), PivotPass::ForceAll).unwrap();

    assert!(plan.confirm);
    assert_eq!(
        plan.message,
        format!(
            "Undo step 3 in {filament_id}, leaving pivots in place (2 send_email). Step 1 provision_aws_ec2 stays. Enter 'y' to continue or 'n' to abort:"
        )
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn preview_says_nothing_when_the_newest_step_is_a_pivot() {
    // A Pivot at the top means the walk stops before any inverse. Setup: one
    // email. Success: the line names that step and does not ask for y.
    let (dir, mut log, filament_id, adapter) = open_log("preview-head");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "send_email");

    let plan = parcai::plan_unwind(&log, filament_id, None, PivotPass::Halt).unwrap();

    assert!(!plan.confirm);
    assert_eq!(
        plan.message,
        "Nothing to undo. Step 1 send_email has no inverse and stops the walk."
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn repeating_unwind_all_walks_down_the_stack_one_pivot_at_a_time() {
    // ADR-007 as amended 2026-11-08: a walk stops at the first Pivot it meets
    // after undoing at least one step, and passes Pivots it meets before that.
    // Setup: instance, email, DNS, email, DNS (emails are Pivots). The same
    // `parcai unwind <id> --all` runs four times. Success: the first call
    // undoes step 5 and stops at 4; the second passes 4, undoes 3, stops at 2;
    // the third passes 2 and undoes the instance; the fourth finds nothing.
    let (dir, mut log, filament_id, adapter) = open_log("chain-all");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "send_email");
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");
    commit(&mut log, &adapter, filament_id, 4, "send_email");
    commit(&mut log, &adapter, filament_id, 5, "create_dns_record");

    let mut all =
        || unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();
    let first = all();
    assert_eq!(inverses(&first), vec!["delete_dns_record"]);
    assert_eq!(first.halted_at, Some(4));
    let second = all();
    assert_eq!(inverses(&second), vec!["delete_dns_record"]);
    assert_eq!(second.halted_at, Some(2));
    let third = all();
    assert_eq!(inverses(&third), vec!["terminate_instances"]);
    assert_eq!(third.halted_at, None);
    let fourth = all();
    assert!(fourth.undone.is_empty());

    assert!(adapter.ec2.borrow().is_empty());
    assert!(adapter.dns.borrow().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn repeating_an_unwind_to_a_step_continues_past_the_pivot_it_stopped_at() {
    // ADR-007 as amended 2026-11-08: the step form uses the same stopping
    // rule. Setup: instance, DNS, email, DNS. `parcai unwind <id> 1` runs
    // twice. Success: the first call undoes step 4 and stops at the email;
    // the second passes the email and undoes step 2; step 1 stays.
    let (dir, mut log, filament_id, adapter) = open_log("chain-step");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "create_dns_record");
    commit(&mut log, &adapter, filament_id, 3, "send_email");
    commit(&mut log, &adapter, filament_id, 4, "create_dns_record");

    let keep_one = UnwindRequest::keep(StepId::new(1));
    let first = unwind_filament(&adapter, &mut log, filament_id, keep_one.clone()).unwrap();
    assert_eq!(first.halted_at, Some(3));
    let second = unwind_filament(&adapter, &mut log, filament_id, keep_one).unwrap();
    assert_eq!(inverses(&second), vec!["delete_dns_record"]);
    assert_eq!(second.halted_at, None);
    assert!(adapter.dns.borrow().is_empty());
    assert_eq!(adapter.ec2.borrow().len(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn preview_names_the_pivot_a_repeated_unwind_passes() {
    // ADR-007 as amended 2026-11-08: passing a Pivot is never silent. Setup:
    // instance, email, DNS, email, DNS, with step 5 already undone. Success:
    // the line for the next --all names step 4 as left in place, undoes step 3,
    // stops at step 2, and asks for y.
    let (dir, mut log, filament_id, adapter) = open_log("preview-pass");
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    commit(&mut log, &adapter, filament_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, filament_id, 2, "send_email");
    commit(&mut log, &adapter, filament_id, 3, "create_dns_record");
    commit(&mut log, &adapter, filament_id, 4, "send_email");
    commit(&mut log, &adapter, filament_id, 5, "create_dns_record");
    unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();

    let plan = parcai::plan_unwind(&log, filament_id, None, PivotPass::Halt).unwrap();

    assert!(plan.confirm);
    assert_eq!(
        plan.message,
        format!(
            "Undo step 3 in {filament_id}, leaving pivots in place (4 send_email). Stop at step 2 send_email (no inverse). Steps 1-2 stay. Enter 'y' to continue or 'n' to abort:"
        )
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_rejected_route53_delete_names_the_stored_record_and_how_to_retry() {
    // Doc §2.13: a Route 53 delete that the provider rejects is state drift.
    // Setup: one CREATE of an A record, and the inverse DELETE returns
    // InvalidChangeBatch. Success: the walk stops, names that record's stored
    // name, type, TTL, and value, and tells the operator to put the record
    // back, abort the dead walk, and run unwind again. The filament stays
    // UNWINDING.
    let dir = std::env::temp_dir().join(format!("drift-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("steps.db");
    let mut log = ParcaiDb::open(&db).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "aws", None, None).unwrap();
    let adapter = DriftDns {
        detail: "InvalidChangeBatch: tried to delete a record whose values do not match".into(),
    };
    let create = json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{\"Changes\":[{\"Action\":\"CREATE\",\"ResourceRecordSet\":{\"Name\":\"app.example.com.\",\"Type\":\"A\",\"TTL\":300,\"ResourceRecords\":[{\"Value\":\"192.0.2.1\"}]}}]}'"});
    let urn = "aws:route53:Z1";
    let token = "tok-dns";
    let args = canonical_json(&create.to_string()).unwrap();
    let target = ActionTarget {
        adapter_id: "aws",
        operation: "call_aws",
        args: &args,
        resource_urn: urn,
    };
    dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new("aws", "call_aws", urn, create),
        token,
        Some((
            StepInsert {
                filament_id,
                step_id: StepId::new(1).unwrap(),
                credential_id: "aws",
                target: &target,
                idempotency_token: token,
                action_hash: "hash-dns",
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .unwrap();

    let failed = unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None));
    assert!(failed.is_err(), "{failed:?}");
    assert!(log.is_unwinding(filament_id).unwrap());
    let progress = std::fs::read_to_string(parcai::unwind_progress_path(&db, filament_id)).unwrap();
    let expected = format!(
        "Unwind halted at step 1: State drift detected on resource {urn}. Upstream state diverged from step snapshot.\n\
         Put this record back: name app.example.com., type A, TTL 300, value 192.0.2.1. Do not delete it yourself.\n\
         When the walk is dead, run `parcai unwind {filament_id} --abort`, then run the unwind again."
    );
    assert!(progress.contains(&expected), "{progress}");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_throttled_route53_delete_does_not_say_the_record_drifted() {
    // A throttle is not drift. Setup: the same CREATE, and the inverse fails
    // with ThrottlingException. Success: the ordinary error, plus how to
    // retry the dead walk, and no restore instructions.
    let dir = std::env::temp_dir().join(format!("throttle-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("steps.db");
    let mut log = ParcaiDb::open(&db).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "aws", None, None).unwrap();
    let adapter = DriftDns {
        detail: "ThrottlingException: rate exceeded".into(),
    };
    let create = json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{\"Changes\":[{\"Action\":\"CREATE\",\"ResourceRecordSet\":{\"Name\":\"app.example.com.\",\"Type\":\"A\",\"TTL\":300,\"ResourceRecords\":[{\"Value\":\"192.0.2.1\"}]}}]}'"});
    let urn = "aws:route53:Z1";
    let token = "tok-dns";
    let args = canonical_json(&create.to_string()).unwrap();
    let target = ActionTarget {
        adapter_id: "aws",
        operation: "call_aws",
        args: &args,
        resource_urn: urn,
    };
    dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new("aws", "call_aws", urn, create),
        token,
        Some((
            StepInsert {
                filament_id,
                step_id: StepId::new(1).unwrap(),
                credential_id: "aws",
                target: &target,
                idempotency_token: token,
                action_hash: "hash-dns",
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .unwrap();

    let failed = unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None));
    assert!(failed.is_err(), "{failed:?}");
    let progress = std::fs::read_to_string(parcai::unwind_progress_path(&db, filament_id)).unwrap();
    assert!(progress.contains("step 1  error"), "{progress}");
    assert!(
        progress.contains(&format!(
            "When the walk is dead, run `parcai unwind {filament_id} --abort`, then run the unwind again."
        )),
        "{progress}"
    );
    assert!(!progress.contains("State drift"), "{progress}");
    assert!(!progress.contains("Put this record back"), "{progress}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// A Route 53 create whose inverse delete fails with `detail`.
struct DriftDns {
    detail: String,
}

impl ResourceAdapter for DriftDns {
    fn adapter_id(&self) -> &str {
        "aws"
    }

    fn resource_urn(&self, _operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok("aws:route53:Z1".into())
    }

    fn inject_idempotency_token(
        &self,
        _envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let text = envelope.envelope().payload.to_string();
        if text.contains("DELETE") {
            return Err(AdapterError::Execution {
                adapter_id: "aws".into(),
                detail: self.detail.clone(),
            });
        }
        Ok(json!({"ChangeInfo": {"Id": "/change/C1"}}))
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(ProbeOutcome::Indeterminate, envelope.resource_ref.clone())
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        if parcai::adapters::aws_cli::classify(&envelope.payload)
            != parcai::adapters::aws_cli::CallClass::CreateRecords
        {
            return Err(AdapterError::Irreversible {
                adapter_id: "aws".into(),
                operation: envelope.operation.clone(),
            });
        }
        Ok(PendingCompensation {
            action_token: envelope.idempotency_token().unwrap_or_default().into(),
            adapter_id: "aws".into(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: "call_aws".into(),
            payload: envelope.payload.clone(),
        })
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        let Some(payload) = parcai::adapters::aws_cli::inverse_arguments(&pending.payload, outcome)
        else {
            return Err(AdapterError::CompensationUnresolved {
                adapter_id: "aws".into(),
                operation: pending.operation.clone(),
                detail: "no delete for this batch".into(),
            });
        };
        Ok(CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload,
            idempotency_token: format!("undo-{}", pending.action_token),
        })
    }
}
