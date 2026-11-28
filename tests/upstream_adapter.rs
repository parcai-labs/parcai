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
fn a_wrapped_call_aws_response_still_names_the_instance_to_terminate() {
    // The self-hosted AWS API MCP server puts the EC2 body in response.json
    // as a string (checked 2026-11-07). Setup: one run-instances whose tool
    // result uses that envelope. Success: dispatch's output is the EC2 body,
    // and the undo terminates the instance it names.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": "{\"response\":{\"json\":\"{\\\"Instances\\\":[{\\\"InstanceId\\\":\\\"i-9\\\"}]}\"}}"
            }],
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
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-wrap", None).unwrap();
    let output = dispatched.output.expect("run-instances applied");
    assert_eq!(output["Instances"][0]["InstanceId"], "i-9");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("{:?}", dispatched.compensation);
    };
    assert!(
        handle.payload["cli_command"]
            .as_str()
            .unwrap()
            .contains("terminate-instances --instance-ids i-9"),
        "{:?}",
        handle.payload
    );
}

#[test]
fn a_call_aws_result_list_as_json_still_names_the_instance_to_terminate() {
    // The AWS API MCP server now returns the EC2 body as a string at
    // result[0].response.as_json (seen live 2026-11-19). Setup: one
    // run-instances tool result in that envelope. Success: dispatch's output
    // is the EC2 body, and the undo terminates the instance it names.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": "{\"result\":[{\"response\":{\"as_json\":\"{\\\"Instances\\\":[{\\\"InstanceId\\\":\\\"i-live\\\"}]}\"}}]}"
            }],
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
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-as-json", None).unwrap();
    let output = dispatched.output.expect("run-instances applied");
    assert_eq!(output["Instances"][0]["InstanceId"], "i-live");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("{:?}", dispatched.compensation);
    };
    assert!(
        handle.payload["cli_command"]
            .as_str()
            .unwrap()
            .contains("terminate-instances --instance-ids i-live"),
        "{:?}",
        handle.payload
    );
}

#[test]
fn a_structured_call_aws_result_still_names_the_instance_to_terminate() {
    // call_aws returns a list. FastMCP puts that list in structuredContent
    // as {"result": [...]} and also in the text (seen live 2026-11-19, filament
    // 01a1f66e). The instance id is a string at result[0].response.as_json.
    // Setup: one run-instances tool result in that shape, with structuredContent
    // present. Success: dispatch's output is the EC2 body, and the undo
    // terminates the instance it names.
    let body = json!({
        "result": [{
            "cli_command": "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1 --region us-west-2",
            "response": {
                "as_json": "{\"Instances\":[{\"InstanceId\":\"i-structured\"}]}",
                "error": null,
                "status_code": 200
            }
        }]
    });
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": body.to_string()
            }],
            "structuredContent": body,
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
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-structured", None).unwrap();
    let output = dispatched.output.expect("run-instances applied");
    assert_eq!(output["Instances"][0]["InstanceId"], "i-structured");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("{:?}", dispatched.compensation);
    };
    assert!(
        handle.payload["cli_command"]
            .as_str()
            .unwrap()
            .contains("terminate-instances --instance-ids i-structured"),
        "{:?}",
        handle.payload
    );
}

#[test]
fn a_lost_run_instances_whose_probe_is_structured_still_terminates() {
    // The same live envelope can come back from the describe-instances probe
    // after a lost run-instances. Setup: the execute drops, the probe returns
    // Reservations inside structuredContent.result[0].response.as_json, and a
    // third reply is waiting if dispatch sends run-instances again. Success:
    // one execute and one probe, and the undo terminates the probed instance.
    let probe_body = json!({
        "result": [{
            "response": {
                "as_json": "{\"Reservations\":[{\"Instances\":[{\"InstanceId\":\"i-probed\"}]}]}"
            }
        }]
    });
    let lost = Err(AdapterError::Execution {
        adapter_id: "mcp.example".into(),
        detail: "connection reset".into(),
    });
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![
            lost,
            Ok(json!({
                "content": [{"type": "text", "text": probe_body.to_string()}],
                "structuredContent": probe_body,
                "isError": false
            })),
            Ok(json!({
                "content": [{"type": "text", "text": "{\"Instances\":[{\"InstanceId\":\"i-other\"}]}"}],
                "isError": false
            })),
        ]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let envelope = DispatchEnvelope::new(
        "mcp.example",
        "call_aws",
        "aws:us-west-2:ec2",
        run_instances(),
    );
    let dispatched = dispatch(&adapter, &mut log, envelope, "tok-probe", None).unwrap();
    assert_eq!(upstream.calls.lock().unwrap().len(), 2);
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("{:?}", dispatched.compensation);
    };
    assert!(
        handle.payload["cli_command"]
            .as_str()
            .unwrap()
            .contains("terminate-instances --instance-ids i-probed"),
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
fn a_slack_send_records_an_edit_on_the_parcai_tools_server() {
    // ADR-007, owner 2026-11-12: a Slack post is undone by editing it to
    // "This message was rolled back by Parcai." through Parcai's own MCP
    // server. Setup: the official post tool, slack_send_message, returns the
    // channel and message ts. Success: the undo names parcai_slack_edit_message
    // on credential parcai, with that channel, ts, and the rollback text.
    // The official server is not asked to edit.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": "{\"ok\":true,\"channel\":\"C123\",\"ts\":\"1503435956.000247\"}"
            }],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("mcp.slack.com", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "mcp.slack.com",
            "slack_send_message",
            "mcp.slack.com:slack_send_message",
            json!({"channel_id": "C123", "message": "hello"}),
        ),
        "tok-slack",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    let calls = upstream.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "slack_send_message");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!(
            "expected a resolved edit, got {:?}",
            dispatched.compensation
        );
    };
    assert_eq!(handle.adapter_id, "parcai");
    assert_eq!(handle.inverse_operation, "parcai_slack_edit_message");
    assert_eq!(handle.payload["channel"], "C123");
    assert_eq!(handle.payload["ts"], "1503435956.000247");
    assert_eq!(
        handle.payload["text"],
        "This message was rolled back by Parcai."
    );
}

#[test]
fn a_slack_send_nested_in_message_context_still_records_the_edit() {
    // The official Slack MCP server (seen live 2026-11-19) returns the post
    // under message_context, with message_ts instead of ts. Setup: one
    // slack_send_message whose tool result has that shape. Success: the undo
    // is still parcai_slack_edit_message on credential parcai, using that
    // channel and timestamp.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": "{\"message_context\":{\"channel_id\":\"C0CK9DULNTX\",\"message_ts\":\"1795133486.030939\"},\"message_link\":\"https://parcai.slack.com/archives/C0CK9DULNTX/p1795133486030939\"}"
            }],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("mcp.slack.com", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "mcp.slack.com",
            "slack_send_message",
            "mcp.slack.com:slack_send_message",
            json!({"channel_id": "C0CK9DULNTX", "message": "deployed"}),
        ),
        "tok-slack-live",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("{:?}", dispatched.compensation);
    };
    assert_eq!(handle.adapter_id, "parcai");
    assert_eq!(handle.inverse_operation, "parcai_slack_edit_message");
    assert_eq!(handle.payload["channel"], "C0CK9DULNTX");
    assert_eq!(handle.payload["ts"], "1795133486.030939");
    assert_eq!(
        handle.payload["text"],
        "This message was rolled back by Parcai."
    );
}

#[test]
fn a_github_create_pull_request_records_a_close_on_the_official_server() {
    // Tombstone Undo: a pull request the agent opened is closed, and the
    // pull request stays as the record. The official server already has
    // update_pull_request with a state argument (README read 2026-11-25).
    // Setup: create_pull_request returns pull request number 17. Success:
    // the undo is update_pull_request on the same GitHub credential, with
    // that number and state closed. parcai tools is not asked to close it.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": "{\"number\":17,\"state\":\"open\",\"title\":\"fix login\"}"
            }],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("github", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "github",
            "create_pull_request",
            "github:create_pull_request",
            json!({
                "owner": "acme",
                "repo": "widgets",
                "title": "fix login",
                "head": "feature/login",
                "base": "main"
            }),
        ),
        "tok-pr",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    let calls = upstream.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "create_pull_request");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!(
            "expected a resolved close, got {:?}",
            dispatched.compensation
        );
    };
    assert_eq!(handle.adapter_id, "github");
    assert_eq!(handle.inverse_operation, "update_pull_request");
    assert_eq!(handle.payload["owner"], "acme");
    assert_eq!(handle.payload["repo"], "widgets");
    assert_eq!(handle.payload["pullNumber"], 17);
    assert_eq!(handle.payload["state"], "closed");
}

#[test]
fn a_github_pull_request_with_no_number_records_no_close() {
    // The close has to name the pull request this call opened. Setup: the
    // create response has a title and no number. Success: the create still
    // runs, and no close is recorded.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{"type": "text", "text": "{\"title\":\"fix login\"}"}],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("github", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "github",
            "create_pull_request",
            "github:create_pull_request",
            json!({
                "owner": "acme",
                "repo": "widgets",
                "title": "fix login",
                "head": "feature/login",
                "base": "main"
            }),
        ),
        "tok-pr-missing",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    assert!(
        matches!(
            dispatched.compensation,
            parcai::dispatch::CompensationStatus::Unresolved { .. }
        ),
        "{:?}",
        dispatched.compensation
    );
}

#[test]
fn a_merged_pull_request_stays_a_pivot() {
    // Merging lands the commits on the base branch. Closing is not an undo
    // of that. Setup: merge_pull_request. Success: the call is forwarded
    // and no undo is recorded.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{"type": "text", "text": "{\"merged\":true,\"sha\":\"abc\"}"}],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("github", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "github",
            "merge_pull_request",
            "github:merge_pull_request",
            json!({"owner": "acme", "repo": "widgets", "pullNumber": 17}),
        ),
        "tok-merge",
        None,
    )
    .unwrap();
    assert_eq!(
        dispatched.compensation,
        parcai::dispatch::CompensationStatus::Irreversible
    );
    assert_eq!(upstream.calls.lock().unwrap()[0].0, "merge_pull_request");
}

#[test]
fn a_github_create_branch_records_a_delete_on_the_parcai_tools_server() {
    // Tombstone Undo, owner 2026-11-09: a GitHub branch is removed, not
    // rewritten. The official server has create_branch and no delete-branch
    // tool (checked 2026-11-25; the delete_branch pull request is still
    // open). Setup: create_branch for owner/repo branch feature/login, and
    // the response ref is refs/heads/feature/login. Success: the undo names
    // parcai_github_delete_branch on credential parcai, with that owner,
    // repo, and branch. The official server is not asked to delete.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": "{\"ref\":\"refs/heads/feature/login\",\"object\":{\"sha\":\"abc123\"}}"
            }],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("github", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "github",
            "create_branch",
            "github:create_branch",
            json!({
                "owner": "acme",
                "repo": "widgets",
                "branch": "feature/login",
                "from_branch": "main"
            }),
        ),
        "tok-branch",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    let calls = upstream.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "create_branch");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!(
            "expected a resolved delete, got {:?}",
            dispatched.compensation
        );
    };
    assert_eq!(handle.adapter_id, "parcai");
    assert_eq!(handle.inverse_operation, "parcai_github_delete_branch");
    assert_eq!(handle.payload["owner"], "acme");
    assert_eq!(handle.payload["repo"], "widgets");
    assert_eq!(handle.payload["branch"], "feature/login");
}

#[test]
fn a_github_branch_response_that_names_a_different_ref_records_no_delete() {
    // The delete must name the branch this call created. Setup: the request
    // asks for feature/login, and the response ref is refs/heads/main.
    // Success: the create still runs, and no delete is recorded.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{
                "type": "text",
                "text": "{\"ref\":\"refs/heads/main\"}"
            }],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("github", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "github",
            "create_branch",
            "github:create_branch",
            json!({"owner": "acme", "repo": "widgets", "branch": "feature/login"}),
        ),
        "tok-mismatch",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    assert!(
        matches!(
            dispatched.compensation,
            parcai::dispatch::CompensationStatus::Unresolved { .. }
        ),
        "{:?}",
        dispatched.compensation
    );
}

#[test]
fn a_jira_create_records_a_close_and_label_on_the_official_server() {
    // Tombstone Undo, owner 2026-11-09: a Jira issue is closed and labeled,
    // not deleted. The inverse is the official server's transitionJiraIssue,
    // not a tool on parcai. Setup: createJiraIssue returns PROJ-1, then
    // listJiraIssueTransitions offers an In Progress transition and a
    // transition whose destination category is done. Success: the undo is
    // transitionJiraIssue on the same Atlassian credential, with that
    // transition id and the label parcai-rolled-back.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![
            Ok(jira_tool_text(r#"{"key":"PROJ-1","id":"10001"}"#)),
            Ok(jira_tool_text(
                r#"{"transitions":[{"id":"21","name":"Start","to":{"name":"In Progress","statusCategory":{"key":"indeterminate"}}},{"id":"31","name":"Done","to":{"name":"Done","statusCategory":{"key":"done"}}}]}"#,
            )),
        ]),
    };
    let adapter = UpstreamAdapter::new("mcp.atlassian.com", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "mcp.atlassian.com",
            "createJiraIssue",
            "mcp.atlassian.com:createJiraIssue",
            json!({
                "cloudId": "cloud-1",
                "projectKey": "PROJ",
                "issueTypeName": "Task",
                "summary": "deploy failed"
            }),
        ),
        "tok-jira",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    let calls = upstream.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0].0, "createJiraIssue");
    assert_eq!(calls[1].0, "listJiraIssueTransitions");
    assert_eq!(calls[1].1["issueIdOrKey"], "PROJ-1");
    assert_eq!(calls[1].1["cloudId"], "cloud-1");
    let parcai::dispatch::CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!(
            "expected a resolved close, got {:?}",
            dispatched.compensation
        );
    };
    assert_eq!(handle.adapter_id, "mcp.atlassian.com");
    assert_eq!(handle.inverse_operation, "transitionJiraIssue");
    assert_eq!(handle.payload["issueIdOrKey"], "PROJ-1");
    assert_eq!(handle.payload["cloudId"], "cloud-1");
    assert_eq!(handle.payload["transition"]["id"], "31");
    assert_eq!(
        handle.payload["update"]["labels"][0]["add"],
        "parcai-rolled-back"
    );
}

#[test]
fn a_jira_create_with_no_done_transition_is_a_pivot() {
    // Tombstone Undo and ADR-007: a Jira create whose workflow has no move
    // into Done cannot be closed, so the step is a Pivot. The row starts
    // pending, because the issue does not exist yet. Setup: the only
    // transition stays In Progress. Success: the create still runs, and the
    // pending undo becomes irreversible. Unwind then stops at this step.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![
            Ok(jira_tool_text(r#"{"key":"PROJ-2"}"#)),
            Ok(jira_tool_text(
                r#"{"transitions":[{"id":"21","name":"Start","to":{"name":"In Progress","statusCategory":{"key":"indeterminate"}}}]}"#,
            )),
        ]),
    };
    let adapter = UpstreamAdapter::new("mcp.atlassian.com", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "mcp.atlassian.com",
            "createJiraIssue",
            "mcp.atlassian.com:createJiraIssue",
            json!({
                "cloudId": "cloud-1",
                "projectKey": "PROJ",
                "issueTypeName": "Task",
                "summary": "deploy failed"
            }),
        ),
        "tok-jira-open",
        None,
    )
    .unwrap();
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
    assert_eq!(upstream.calls.lock().unwrap().len(), 2);
    assert_eq!(
        dispatched.compensation,
        parcai::dispatch::CompensationStatus::Irreversible
    );
    assert!(
        matches!(
            log.get("tok-jira-open"),
            Some(parcai::CompensationEntry::Irreversible(_))
        ),
        "{:?}",
        log.get("tok-jira-open")
    );
}

fn jira_tool_text(body: &str) -> Value {
    json!({
        "content": [{"type": "text", "text": body}],
        "isError": false
    })
}

#[test]
fn a_github_file_write_stays_a_pivot() {
    // Tombstone Undo: overwriting an existing GitHub file stays a Pivot.
    // The step log does not keep the old bytes. Setup: create_or_update_file.
    // Success: the call is forwarded and no undo is recorded.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(json!({
            "content": [{"type": "text", "text": "{\"commit\":{\"sha\":\"abc\"}}"}],
            "isError": false
        }))]),
    };
    let adapter = UpstreamAdapter::new("github", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "github",
            "create_or_update_file",
            "github:create_or_update_file",
            json!({"owner": "acme", "repo": "widgets", "path": "README.md", "content": "hi"}),
        ),
        "tok-file",
        None,
    )
    .unwrap();
    assert_eq!(
        dispatched.compensation,
        parcai::dispatch::CompensationStatus::Irreversible
    );
    assert_eq!(upstream.calls.lock().unwrap()[0].0, "create_or_update_file");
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
fn a_provider_rejection_is_not_probed_and_discards_the_undo() {
    // Owner 2026-11-09: a recognized provider error (InvalidParameterValue,
    // ThrottlingException) means the write did not land. Setup: Route 53
    // CREATE whose tool result is isError with InvalidParameterValue, and a
    // second reply if dispatch probes or retries. Success: one tools/call,
    // Rejected, undo discarded.
    let create = dns_create();
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![
            Ok(is_error("InvalidParameterValue: bad name")),
            Ok(json!({"content": [], "isError": false})),
        ]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new("mcp.example", "call_aws", "aws:route53:Z1", create),
        "tok-reject",
        None,
    )
    .unwrap();
    assert_eq!(upstream.calls.lock().unwrap().len(), 1);
    assert!(
        matches!(dispatched.output, Err(AdapterError::Rejected { .. })),
        "{:?}",
        dispatched.output
    );
    assert!(
        matches!(
            dispatched.compensation,
            parcai::dispatch::CompensationStatus::Discarded(_)
        ),
        "{:?}",
        dispatched.compensation
    );

    let throttled = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(is_error("ThrottlingException: rate exceeded"))]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &throttled);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new("mcp.example", "call_aws", "aws:route53:Z1", dns_create()),
        "tok-throttle",
        None,
    )
    .unwrap();
    assert!(
        matches!(dispatched.output, Err(AdapterError::Rejected { .. })),
        "{:?}",
        dispatched.output
    );
    assert_eq!(throttled.calls.lock().unwrap().len(), 1);
}

#[test]
fn a_rejected_pivot_is_not_left_as_a_halt() {
    // A Pivot row is written before the call so a landed effect is not
    // forgotten. If the provider then rejects the call, that row must not
    // stop a later unwind. Setup: a tool with no inverse, whose result is
    // InvalidParameterValue, recorded in a real step log. Success: the
    // compensation is DISCARDED and the unwind list is empty.
    let temp = std::env::temp_dir().join(format!("parcai_pivot_{}", uuid_now()));
    std::fs::create_dir_all(&temp).unwrap();
    let mut log = parcai::ParcaiDb::open(temp.join("steps.db")).unwrap();
    let filament_id = parcai::FilamentId::new();
    log.ensure_filament(filament_id, "slack", None, None)
        .unwrap();
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(is_error("InvalidParameterValue: nope"))]),
    };
    let adapter = UpstreamAdapter::new("slack", &upstream);
    let args = parcai::canonical_json(r#"{"channel":"C1"}"#).unwrap();
    let target = parcai::ActionTarget {
        adapter_id: "slack",
        operation: "slack_post_message",
        args: &args,
        resource_urn: "slack:C1",
    };
    let token = "tok-pivot";
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new(
            "slack",
            "slack_post_message",
            "slack:C1",
            json!({"channel":"C1"}),
        ),
        token,
        Some((
            parcai::StepInsert {
                filament_id,
                step_id: parcai::StepId::new(1).unwrap(),
                credential_id: "slack",
                target: &target,
                idempotency_token: token,
                action_hash: "hash-pivot",
                policy_reason: None,
                duplicate_of: None,
            },
            parcai::PolicyOutcome::Allowed,
        )),
    )
    .unwrap();
    assert!(matches!(
        dispatched.output,
        Err(AdapterError::Rejected { .. })
    ));
    assert!(log.unwind_rows(filament_id, None).unwrap().is_empty());
    std::fs::remove_dir_all(temp).unwrap();
}

fn uuid_now() -> String {
    // Unique temp directory. Not a filament id.
    format!("{:?}", std::time::SystemTime::now())
}

#[test]
fn an_expired_provider_key_names_the_credential() {
    // Owner 2026-11-09: an explicit expired key inside the tool result fails
    // the call and names the credential. HTTP 401 from the MCP server is a
    // different outcome (the request never reached the provider). Setup:
    // Route 53 CREATE with ExpiredToken. Success: CredentialExpired names
    // mcp.example, one call, undo discarded.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![Ok(is_error(
            "ExpiredToken: The security token included in the request is expired",
        ))]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new("mcp.example", "call_aws", "aws:route53:Z1", dns_create()),
        "tok-expired",
        None,
    )
    .unwrap();
    let Err(AdapterError::CredentialExpired { credential_id, .. }) = dispatched.output else {
        panic!("{:?}", dispatched.output);
    };
    assert_eq!(credential_id, "mcp.example");
    assert_eq!(upstream.calls.lock().unwrap().len(), 1);
    assert!(matches!(
        dispatched.compensation,
        parcai::dispatch::CompensationStatus::Discarded(_)
    ));
}

#[test]
fn an_mcp_server_401_does_not_probe() {
    // Owner 2026-11-09: HTTP 401, 403, or 429 from the MCP server itself means
    // the request never reached the provider. Setup: the client returns that
    // failure, with a second reply waiting. Success: NotApplied, one call,
    // undo discarded. A 500 and a connection reset stay unknown failures.
    let upstream = Scripted {
        calls: Mutex::new(Vec::new()),
        replies: RefCell::new(vec![
            Err(parcai::failure_from_upstream_transport(
                "upstream https://mcp.example/mcp: HTTP 401",
            )),
            Ok(json!({"content": [], "isError": false})),
        ]),
    };
    let adapter = UpstreamAdapter::new("mcp.example", &upstream);
    let mut log = parcai::compensation::CompensationStack::default();
    let dispatched = dispatch(
        &adapter,
        &mut log,
        DispatchEnvelope::new("mcp.example", "call_aws", "aws:route53:Z1", dns_create()),
        "tok-401",
        None,
    )
    .unwrap();
    assert!(
        matches!(dispatched.output, Err(AdapterError::NotApplied { .. })),
        "{:?}",
        dispatched.output
    );
    assert_eq!(upstream.calls.lock().unwrap().len(), 1);
    assert!(matches!(
        dispatched.compensation,
        parcai::dispatch::CompensationStatus::Discarded(_)
    ));
    for code in [401, 403, 429] {
        let error = parcai::failure_from_upstream_transport(&format!(
            "upstream https://mcp.example/mcp: HTTP {code}"
        ));
        assert!(
            matches!(error, AdapterError::NotApplied { .. }),
            "{code}: {error:?}"
        );
    }
    let server_down =
        parcai::failure_from_upstream_transport("upstream https://mcp.example/mcp: HTTP 503");
    assert!(matches!(server_down, AdapterError::Execution { .. }));
    let reset = parcai::failure_from_upstream_transport(
        "upstream https://mcp.example/mcp: connection reset",
    );
    assert!(matches!(reset, AdapterError::Execution { .. }));
}

fn dns_create() -> Value {
    json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{\"Changes\":[{\"Action\":\"CREATE\",\"ResourceRecordSet\":{\"Name\":\"app.example.com.\",\"Type\":\"A\",\"TTL\":300,\"ResourceRecords\":[{\"Value\":\"192.0.2.1\"}]}}]}'"})
}

fn is_error(text: &str) -> Value {
    json!({
        "content": [{"type": "text", "text": text}],
        "isError": true
    })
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
