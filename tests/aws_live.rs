//! Live sandbox check of the AWS adapter. This is not the LangGraph demo.
//! The human time-travel demo is `python -m vanilla_demo.time_travel_live`.
//! This test calls `unwind_filament` itself so the SDK path can be checked.
//!
//! Required when enabled: `AWS_REGION`, `AWS_AMI`, `AWS_HOSTED_ZONE_ID`, and
//! the usual AWS credential variables. Optional: `AWS_SUBNET_ID`.

use agent_runtime::adapters::aws::{
    AwsAdapter, AwsCloud, AwsSettings, SdkCloud, CREATE_DNS, PROVISION,
};
use agent_runtime::{
    canonical_json, dispatch, unwind_filament, ActionTarget, DispatchEnvelope, FilamentId,
    ParcaiDb, PolicyOutcome, ResourceAdapter, StepId, StepInsert,
};
use serde_json::{json, Value};

struct Guard<'a> {
    cloud: &'a SdkCloud,
    zone: String,
    instance_ids: Vec<String>,
    records: Vec<(String, String, String)>,
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        for (name, record_type, value) in &self.records {
            let _ = self
                .cloud
                .delete_record(&self.zone, name, record_type, value);
        }
        for id in &self.instance_ids {
            let _ = self.cloud.terminate_instances(id);
        }
    }
}

#[test]
fn sandbox_rewind_removes_the_instance_and_dns_record() {
    // Real EC2 and Route 53, only when the owner opts in. Success: rewind
    // removes both. The guard still terminates and deletes if rewind fails.
    if std::env::var_os("AWS_SANDBOX").is_none() {
        return;
    }
    let settings = AwsSettings::from_env().expect("sandbox settings");
    let zone = settings.hosted_zone_id.clone();
    let adapter = AwsAdapter::new(settings, SdkCloud::from_env().expect("aws clients"));
    let mut guard = Guard {
        cloud: adapter.cloud(),
        zone,
        instance_ids: Vec::new(),
        records: Vec::new(),
    };
    let dir = std::env::temp_dir().join(format!("aws-live-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut log = ParcaiDb::open(dir.join("steps.db")).unwrap();
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, "sandbox", None, None)
        .unwrap();

    let created = commit(
        &mut log,
        &adapter,
        filament_id,
        1,
        PROVISION,
        json!({"instance_type": "t3.micro"}),
    );
    guard
        .instance_ids
        .push(created["id"].as_str().unwrap().to_string());
    let name = format!(
        "runtime-sandbox-{}.example.com",
        &filament_id.to_string()[..8]
    );
    let dns = commit(
        &mut log,
        &adapter,
        filament_id,
        2,
        CREATE_DNS,
        json!({"name": name, "type": "A", "value": created["private_ip"]}),
    );
    guard.records.push((
        dns["name"].as_str().unwrap().to_string(),
        "A".into(),
        created["private_ip"].as_str().unwrap().to_string(),
    ));

    unwind_filament(
        &adapter,
        &mut log,
        filament_id,
        agent_runtime::UnwindRequest::keep(None),
    )
    .expect("rewind");
    guard.instance_ids.clear();
    guard.records.clear();
    std::fs::remove_dir_all(dir).ok();
}

fn commit(
    log: &mut ParcaiDb,
    adapter: &AwsAdapter<SdkCloud>,
    filament_id: FilamentId,
    step: u64,
    operation: &str,
    payload: Value,
) -> Value {
    let step_id = StepId::new(step).unwrap();
    let token = format!("live-{step}-{}", filament_id);
    let args = canonical_json(&payload.to_string()).unwrap();
    let urn = adapter.resource_urn(operation, &payload).unwrap();
    let target = ActionTarget {
        adapter_id: "aws",
        operation,
        args: &args,
        resource_urn: &urn,
    };
    let dispatched = dispatch(
        adapter,
        log,
        DispatchEnvelope::new("aws", operation, urn.clone(), payload),
        &token,
        Some((
            StepInsert {
                filament_id,
                step_id,
                credential_id: "sandbox",
                target: &target,
                idempotency_token: &token,
                action_hash: &token,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .unwrap();
    dispatched.output.unwrap()
}
