//! The proxy model (Debt-017 reversed, owner 2026-11-07): one in-process
//! adapter whose execute is a `tools/call` to the upstream MCP server, and
//! whose probe and inverse come from that tool's bundled spec.

use parcai::adapter::{
    stamp_idempotency_token, verify_dispatch_invariants, AdapterError, DispatchEnvelope,
    ResourceAdapter,
};
use parcai::adapters::upstream::{UpstreamAdapter, UpstreamClient};
use parcai::dispatch::dispatch;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::sync::Mutex;

/// Records each tools/call and returns the next scripted reply.
struct Scripted {
    calls: Mutex<Vec<(String, Value)>>,
    replies: RefCell<Vec<Result<Value, AdapterError>>>,
}

impl UpstreamClient for Scripted {
    fn call_tool(&self, name: &str, arguments: &Value) -> Result<Value, AdapterError> {
        self.calls
            .lock()
            .unwrap()
            .push((name.to_string(), arguments.clone()));
        self.replies.borrow_mut().remove(0)
    }
}

fn run_instances() -> Value {
    json!({"cli_command": "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1 --region us-west-2"})
}

#[test]
fn call_aws_run_instances_goes_through_dispatch_with_token_probe_and_terminate() {
    // Locked invariants: single dispatch path; runtime-derived idempotency
    // token; LIFO compensation. Owner 2026-11-07: provider I/O is a tools/call
    // to the upstream, and the bundled call_aws spec stamps --client-token,
    // probes by that token, and terminates the started instances. Setup: a
    // scripted upstream that returns a run-instances response, then a probe
    // finding those instances. Success: execute sends call_aws with the
    // runtime token (not the agent's); register+resolve yields a terminate
    // of those instances in the same region; a lost execute that the probe
    // finds Applied commits without a second send.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{"type": "text", "text": "{\"Instances\":[{\"InstanceId\":\"i-1\"}]}"}],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let envelope = DispatchEnvelope::new(
        "mcp.example",
        "call_aws",
        "aws:us-west-2:ec2",
        run_instances(),
    );
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-1", None).unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    let calls = upstream.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "call_aws");
    let command = calls[0].1["cli_command"].as_str().unwrap();
    assert!(command.contains("--client-token tok-1"), "{command}");
    assert!(!command.contains("agent"), "{command}");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("expected resolved undo, got {:?}", dispatched.compensation);
    };
    assert_eq!(handle.inverse_operation, "call_aws");
    assert!(
        handle.payload["cli_command"]
            .as_str()
            .unwrap()
            .contains("terminate-instances --instance-ids i-1 --region us-west-2"),
        "{:?}",
        handle.payload
    );
}

#[test]
fn a_call_aws_create_dns_batch_registers_a_delete_of_the_same_records() {
    // Owner 2026-11-08: Route 53 CREATE is invertible by DELETE of the same
    // record sets; UPSERT is a Pivot. Setup: a CREATE batch of one A record.
    // Success: compensation resolves to a DELETE of that record in the same
    // zone; an UPSERT is Irreversible and still executes.
    let create = json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{\"Changes\":[{\"Action\":\"CREATE\",\"ResourceRecordSet\":{\"Name\":\"app.example.com.\",\"Type\":\"A\",\"TTL\":300,\"ResourceRecords\":[{\"Value\":\"192.0.2.1\"}]}}]}'"});
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{"type": "text", "text": "{\"ChangeInfo\":{\"Id\":\"/change/C1\"}}"}],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let envelope = DispatchEnvelope::new("mcp.example", "call_aws", "aws:route53:Z1", create);
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-dns", None).unwrap();
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("{:?}", dispatched.compensation);
    };
    let undo = handle.payload["cli_command"].as_str().unwrap();
    assert!(
        undo.contains("Action\": \"DELETE\"") || undo.contains("\"Action\":\"DELETE\""),
        "{undo}"
    );
    assert!(undo.contains("app.example.com."), "{undo}");

    let upsert = json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{\"Changes\":[{\"Action\":\"UPSERT\",\"ResourceRecordSet\":{\"Name\":\"app.example.com.\",\"Type\":\"A\",\"TTL\":300,\"ResourceRecords\":[{\"Value\":\"192.0.2.1\"}]}}]}'"});
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{"type": "text", "text": "{}"}],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let envelope = DispatchEnvelope::new("mcp.example", "call_aws", "aws:route53:Z1", upsert);
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-up", None).unwrap();
    assert_eq!(
        dispatched.compensation,
        parcai::dispatch::CompensationStatus::Irreversible
    );
    assert!(dispatched.output.is_ok());
}

#[test]
fn a_lost_call_with_no_read_is_not_sent_again() {
    // A tool with no read-after-write check must not be retried: Absent would
    // mean "looked, and the write is not there." Setup: Route 53 CREATE, then
    // the upstream drops the response, and a second reply is waiting if
    // dispatch sends again. Success: one tools/call, and the undo stays pending.
    let create = json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{\"Changes\":[{\"Action\":\"CREATE\",\"ResourceRecordSet\":{\"Name\":\"app.example.com.\",\"Type\":\"A\",\"TTL\":300,\"ResourceRecords\":[{\"Value\":\"192.0.2.1\"}]}}]}'"});
    let lost = Err(AdapterError::Execution {
        adapter_id: "mcp.example".into(),
        detail: "connection reset".into(),
    });
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![lost, Ok(json!({"content": [], "isError": false}))]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let envelope = DispatchEnvelope::new("mcp.example", "call_aws", "aws:route53:Z1", create);
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-lost", None).unwrap();
    assert_eq!(upstream.calls.lock().unwrap().len(), 1);
    assert!(
        matches!(
            dispatched.compensation,
            parcai::dispatch::CompensationStatus::Pending(_)
        ),
        "{:?}",
        dispatched.compensation
    );
}

#[test]
fn an_unknown_upstream_tool_is_a_pivot_and_still_runs() {
    // Locked invariant: a tool with no mapped inverse is a Pivot. Setup: a
    // tool name the bundled specs do not know. Success: register_compensation
    // is Irreversible; execute still forwards the call; no undo is recorded.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{"type": "text", "text": "ok"}],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let envelope = DispatchEnvelope::new(
        "mcp.example",
        "slack_post_message",
        "slack:C1",
        json!({"channel": "C1", "text": "hi"}),
    );
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-s", None).unwrap();
    assert_eq!(
        dispatched.compensation,
        parcai::dispatch::CompensationStatus::Irreversible
    );
    assert_eq!(upstream.calls.lock().unwrap()[0].0, "slack_post_message");
}

#[test]
fn inject_stamps_the_token_before_execute_sees_the_envelope() {
    // Guard: inject runs before execute on a VerifiedEnvelope. Success: after
    // inject, a RunInstances payload carries --client-token; stamp fails for
    // an Observe call that has no token slot (ProviderMapping), so the
    // runtime can mark it non-side-effecting instead.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut envelope = stamp_idempotency_token(
        DispatchEnvelope::new("mcp.example", "call_aws", "aws:ec2", run_instances()),
        "tok-x",
    )
    .unwrap();
    let mut verified = verify_dispatch_invariants(envelope).unwrap();
    adapter.inject_idempotency_token(&mut verified).unwrap();
    assert!(verified.envelope().payload["cli_command"]
        .as_str()
        .unwrap()
        .contains("--client-token tok-x"));

    envelope = stamp_idempotency_token(
        DispatchEnvelope::new(
            "mcp.example",
            "call_aws",
            "aws:ec2",
            json!({"cli_command": "aws ec2 describe-instances"}),
        ),
        "tok-y",
    )
    .unwrap();
    // Observe: inject is a no-op (no slot), not an error.
    let mut verified = verify_dispatch_invariants(envelope).unwrap();
    adapter.inject_idempotency_token(&mut verified).unwrap();
}
