//! Offline AWS adapter coverage. No network and no credentials.
//!
//! The scripted cloud records EC2 and Route 53 calls. A rewind must delete
//! the DNS record before it terminates the instance.

use std::cell::RefCell;

use agent_runtime::adapters::aws::{
    AwsAdapter, AwsCloud, AwsSettings, StartedInstance, CREATE_DNS, PROVISION,
};
use agent_runtime::{
    canonical_json, dispatch, unwind_filament, ActionTarget, AdapterError, DispatchEnvelope,
    FilamentId, ParcaiDb, PolicyOutcome, ProbeOutcome, ResourceAdapter, StepId, StepInsert,
    UnwindRequest,
};
use serde_json::{json, Value};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Call {
    Run {
        instance_type: String,
        token: String,
    },
    Terminate {
        id: String,
    },
    Upsert {
        name: String,
        value: String,
    },
    Delete {
        name: String,
        value: String,
    },
}

struct Scripted {
    calls: RefCell<Vec<Call>>,
    instances: RefCell<Vec<(String, String, String)>>,
    records: RefCell<Vec<String>>,
}

impl Scripted {
    fn new() -> Self {
        Self {
            calls: RefCell::new(Vec::new()),
            instances: RefCell::new(Vec::new()),
            records: RefCell::new(Vec::new()),
        }
    }
}

impl AwsCloud for Scripted {
    fn run_instances(
        &self,
        instance_type: &str,
        _image_id: &str,
        client_token: &str,
        _subnet_id: Option<&str>,
    ) -> Result<StartedInstance, AdapterError> {
        let n = self.instances.borrow().len() + 1;
        let id = format!("i-{n}");
        let private_ip = format!("10.0.0.{n}");
        self.instances
            .borrow_mut()
            .push((client_token.into(), id.clone(), private_ip.clone()));
        self.calls.borrow_mut().push(Call::Run {
            instance_type: instance_type.into(),
            token: client_token.into(),
        });
        Ok(StartedInstance { id, private_ip })
    }

    fn terminate_instances(&self, instance_id: &str) -> Result<(), AdapterError> {
        self.instances
            .borrow_mut()
            .retain(|(_, id, _)| id != instance_id);
        self.calls.borrow_mut().push(Call::Terminate {
            id: instance_id.into(),
        });
        Ok(())
    }

    fn instance_for_token(
        &self,
        client_token: &str,
    ) -> Result<Option<StartedInstance>, AdapterError> {
        Ok(self
            .instances
            .borrow()
            .iter()
            .find_map(|(token, id, private_ip)| {
                (token == client_token).then(|| StartedInstance {
                    id: id.clone(),
                    private_ip: private_ip.clone(),
                })
            }))
    }

    fn upsert_record(
        &self,
        _hosted_zone_id: &str,
        name: &str,
        _record_type: &str,
        _value: &str,
    ) -> Result<(), AdapterError> {
        self.records.borrow_mut().push(name.into());
        self.calls.borrow_mut().push(Call::Upsert {
            name: name.into(),
            value: _value.into(),
        });
        Ok(())
    }

    fn delete_record(
        &self,
        _hosted_zone_id: &str,
        name: &str,
        _record_type: &str,
        value: &str,
    ) -> Result<(), AdapterError> {
        self.records.borrow_mut().retain(|item| item != name);
        self.calls.borrow_mut().push(Call::Delete {
            name: name.into(),
            value: value.into(),
        });
        Ok(())
    }

    fn record_exists(
        &self,
        _hosted_zone_id: &str,
        name: &str,
        _record_type: &str,
    ) -> Result<bool, AdapterError> {
        Ok(self.records.borrow().iter().any(|item| item == name))
    }
}

fn settings() -> AwsSettings {
    AwsSettings {
        region: "us-east-1".into(),
        image_id: "ami-test".into(),
        hosted_zone_id: "ZTEST".into(),
        subnet_id: None,
    }
}

fn commit(
    log: &mut ParcaiDb,
    adapter: &AwsAdapter<Scripted>,
    filament_id: FilamentId,
    step: u64,
    operation: &str,
    payload: Value,
) {
    let step_id = StepId::new(step).unwrap();
    let token = format!("step-{step}");
    let raw = payload.to_string();
    let args = canonical_json(&raw).unwrap();
    let urn = adapter.resource_urn(operation, &payload).unwrap();
    let target = ActionTarget {
        adapter_id: "aws",
        operation,
        args: &args,
        resource_urn: &urn,
    };
    dispatch(
        adapter,
        log,
        DispatchEnvelope::new("aws", operation, urn.clone(), payload),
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
fn unwind_deletes_the_dns_record_before_the_instance() {
    // Protects the AWS undo contract for the time-travel demo. Setup: a scripted
    // cloud, one instance, then one DNS record. Success: rewind calls delete
    // then terminate, and both resources are gone. No AWS account is contacted.
    let dir = std::env::temp_dir().join(format!("aws-adapter-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut log = ParcaiDb::open(dir.join("steps.db")).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "demo", None, None)
        .unwrap();
    let adapter = AwsAdapter::new(settings(), Scripted::new());
    commit(
        &mut log,
        &adapter,
        filament_id,
        1,
        PROVISION,
        json!({"instance_type": "t3.micro"}),
    );
    let private_ip = adapter.cloud().instances.borrow()[0].2.clone();
    commit(
        &mut log,
        &adapter,
        filament_id,
        2,
        CREATE_DNS,
        json!({"name": "app.example.com", "type": "A", "value": private_ip}),
    );

    let report =
        unwind_filament(&adapter, &mut log, filament_id, UnwindRequest::keep(None)).unwrap();
    let names: Vec<&str> = report
        .undone
        .iter()
        .map(|handle| handle.inverse_operation.as_str())
        .collect();
    assert_eq!(names, vec!["delete_dns_record", "terminate_instances"]);
    assert!(adapter.cloud().instances.borrow().is_empty());
    assert!(adapter.cloud().records.borrow().is_empty());
    assert!(matches!(
        adapter.cloud().calls.borrow()[2],
        Call::Delete { ref value, .. } if value == "10.0.0.1"
    ));
    assert!(matches!(
        adapter.cloud().calls.borrow()[3],
        Call::Terminate { .. }
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn probe_finds_an_instance_by_the_client_token() {
    // A dropped RunInstances response is reconciled by the client token, not by
    // guessing an instance id. Setup: the scripted cloud already has that token.
    // Success: the probe is Applied and carries the instance id.
    let adapter = AwsAdapter::new(settings(), Scripted::new());
    adapter
        .cloud()
        .run_instances("t3.micro", "ami-test", "tok-1", None)
        .unwrap();
    let envelope = agent_runtime::stamp_idempotency_token(
        DispatchEnvelope::new("aws", PROVISION, "aws:us-east-1:ec2", json!({})),
        "tok-1",
    )
    .unwrap();
    let probe = adapter.verification_probe(&envelope);
    assert_eq!(probe.outcome, ProbeOutcome::Applied);
    assert_eq!(probe.provider_state["id"], "i-1");
    assert_eq!(probe.provider_state["private_ip"], "10.0.0.1");
}
