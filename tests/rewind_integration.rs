//! Chosen rewind undoes committed steps newest-first.

use std::cell::RefCell;

use agent_runtime::{
    canonical_json, dispatch, rewind_run, ActionTarget, AdapterError, CompensationHandle,
    DispatchEnvelope, PendingCompensation, PolicyOutcome, ProbeOutcome, ProbeResult,
    ResourceAdapter, RunId, StepId, StepInsert, StepLog, VerifiedEnvelope,
};
use serde_json::{json, Value};

struct WorldAdapter {
    ec2: RefCell<Vec<String>>,
    dns: RefCell<Vec<String>>,
    undos: RefCell<Vec<String>>,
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
            other => Err(AdapterError::Execution {
                adapter_id: "demo".into(),
                detail: other.into(),
            }),
        }
    }

    fn verification_probe(&self, envelope: &agent_runtime::DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(ProbeOutcome::Absent, envelope.resource_ref.clone())
    }

    fn register_compensation(
        &self,
        envelope: &agent_runtime::DispatchEnvelope,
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

fn commit(log: &mut StepLog, adapter: &WorldAdapter, run_id: RunId, step: u64, operation: &str) {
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
                run_id,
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
fn rewind_before_the_first_step_undoes_dns_then_the_instance() {
    // Protects ADR-007 case 2. A rewind to before step 1 undoes every committed
    // side effect, newest first. Setup: an instance, then a DNS record.
    // Success: the DNS record is deleted before the instance is terminated,
    // and both are gone.
    let dir = std::env::temp_dir().join(format!("rewind-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut log = StepLog::open(dir.join("steps.db")).unwrap();
    let run_id = RunId::new();
    log.ensure_run(run_id, "demo", None, None).unwrap();
    let adapter = WorldAdapter {
        ec2: RefCell::new(Vec::new()),
        dns: RefCell::new(Vec::new()),
        undos: RefCell::new(Vec::new()),
    };
    commit(&mut log, &adapter, run_id, 1, "provision_aws_ec2");
    commit(&mut log, &adapter, run_id, 2, "create_dns_record");

    let undone = rewind_run(&adapter, &mut log, run_id, None).unwrap();

    assert_eq!(
        undone
            .iter()
            .map(|handle| handle.inverse_operation.as_str())
            .collect::<Vec<_>>(),
        vec!["delete_dns_record", "terminate_instances"]
    );
    assert!(adapter.ec2.borrow().is_empty());
    assert!(adapter.dns.borrow().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}
