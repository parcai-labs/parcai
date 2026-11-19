//! `parcai spin` owns `dispatch` (owner 2026-11-07 / 2026-11-09): a tools/call
//! is mediated by the upstream adapter and the step log, not bare-forwarded.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use parcai::adapter::{DispatchEnvelope, ResourceAdapter};
use parcai::adapters::upstream::{UpstreamAdapter, UpstreamClient};
use parcai::db::{ParcaiDb, PolicyOutcome, StepInsert, StepStatus};
use parcai::dispatch::dispatch;
use parcai::hashing::{
    action_hash, canonical_json, idempotency_token, ActionTarget, FilamentId, StepId,
};
use parcai::proxy::{spin_control, Gateway, Proxy};
use parcai::AdapterError;
use serde_json::{json, Value};

fn temp_db() -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = NEXT.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!("parcai-gateway-dispatch-{nanos}-{n}.db"))
}

#[test]
fn a_tools_call_through_spin_records_a_step_and_stamps_the_token() {
    // Owner 2026-11-09: dispatch moves into parcai spin; credential_id is the
    // upstream's name. Setup: one hosted-style upstream that lists call_aws,
    // a temp PARCAI_DB, and a scripted forward that returns a run-instances
    // response and records the request it received. Success: the harness
    // tools/call returns without isError; the forward saw --client-token; the
    // filament file has one COMMITTED step whose credential_id is the upstream
    // host; a compensation row exists for terminate.
    let db_path = temp_db();
    let _ = std::fs::remove_file(&db_path);
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "call_aws", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    proxy.set_credential(0, "mcp.example.com");

    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let seen_forward = std::sync::Arc::clone(&seen);
    let gateway = Gateway::new(
        proxy,
        Box::new(move |_upstream, message| {
            let request: Value = serde_json::from_str(message).unwrap();
            seen_forward.lock().unwrap().push(request.clone());
            let id = request["id"].clone();
            Ok(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{"type": "text", "text": "{\"Instances\":[{\"InstanceId\":\"i-9\"}]}"}],
                    "isError": false
                }
            })
            .to_string())
        }),
    )
    .with_database(&db_path);

    let call = json!({
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": {
            "name": "call_aws",
            "arguments": {
                "cli_command": "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1 --region us-east-1"
            }
        }
    });
    let reply: Value =
        serde_json::from_str(&gateway.handle(&call.to_string(), Some("demo-run")).unwrap())
            .unwrap();
    assert_eq!(reply["result"]["isError"], false, "{reply}");

    let forwarded = seen.lock().unwrap();
    assert_eq!(forwarded.len(), 1, "{forwarded:?}");
    let command = forwarded[0]["params"]["arguments"]["cli_command"]
        .as_str()
        .unwrap();
    assert!(command.contains("--client-token "), "{command}");

    let log = ParcaiDb::open_readonly(&db_path).unwrap();
    let filament_id = log
        .filament_for_label("header:demo-run")
        .unwrap()
        .expect("filament for header label");
    let steps = log.dump_steps().unwrap();
    let mine: Vec<_> = steps
        .into_iter()
        .filter(|step| step.filament_id == filament_id)
        .collect();
    assert_eq!(mine.len(), 1, "{mine:?}");
    assert_eq!(mine[0].status, StepStatus::Committed);
    assert_eq!(mine[0].credential_id, "mcp.example.com");
    assert_eq!(mine[0].operation, "call_aws");

    let _ = std::fs::remove_file(&db_path);
}

#[test]
fn a_read_is_an_observation_linked_to_the_step_before_it() {
    // Owner 2026-11-09: read-only calls are not steps (unwind stays write-only)
    // but are logged as stubs so a later write can be diagnosed. Setup: one
    // run-instances, then a describe-instances on the same filament. Success:
    // steps stays one COMMITTED write; observations has one row whose sequence
    // is 1 and after_step_id is that write; the row stores a digest and size
    // of the result, not the result itself.
    let db_path = temp_db();
    let _ = std::fs::remove_file(&db_path);
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "call_aws", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    proxy.set_credential(0, "mcp.example.com");
    let gateway = Gateway::new(
        proxy,
        Box::new(|_upstream, message| {
            let request: Value = serde_json::from_str(message).unwrap();
            let command = request["params"]["arguments"]["cli_command"]
                .as_str()
                .unwrap_or("");
            let body = if command.contains("describe-instances") {
                "{\"Reservations\":[{\"Instances\":[{\"InstanceId\":\"i-9\"}]}]}"
            } else {
                "{\"Instances\":[{\"InstanceId\":\"i-9\"}]}"
            };
            Ok(json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {"content": [{"type": "text", "text": body}], "isError": false}
            })
            .to_string())
        }),
    )
    .with_database(&db_path);

    let call = |id: i64, command: &str| {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {"name": "call_aws", "arguments": {"cli_command": command}}
        })
        .to_string()
    };
    gateway
        .handle(
            &call(
                1,
                "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1",
            ),
            Some("demo-run"),
        )
        .unwrap();
    let read = gateway
        .handle(
            &call(2, "aws ec2 describe-instances --instance-ids i-9"),
            Some("demo-run"),
        )
        .unwrap();
    let read: Value = serde_json::from_str(&read).unwrap();
    assert_eq!(read["result"]["isError"], false, "{read}");

    let log = ParcaiDb::open_readonly(&db_path).unwrap();
    let steps: Vec<_> = log
        .dump_steps()
        .unwrap()
        .into_iter()
        .filter(|step| step.status == StepStatus::Committed)
        .collect();
    assert_eq!(steps.len(), 1, "{steps:?}");
    let observations = log.dump_observations().unwrap();
    assert_eq!(observations.len(), 1, "{observations:?}");
    assert_eq!(observations[0].seq, 1);
    assert_eq!(observations[0].after_step_id, steps[0].step_id.get());
    assert_eq!(observations[0].tool_name, "call_aws");
    assert!(observations[0].args_json.contains("describe-instances"));
    assert_eq!(observations[0].status, "ok");
    assert_eq!(observations[0].result_sha256.len(), 64);
    assert!(observations[0].result_bytes > 0);
    assert!(!format!("{observations:?}").contains("Reservations"));
    let _ = std::fs::remove_file(&db_path);
}

#[test]
fn sever_on_the_spin_socket_refuses_later_calls_on_a_named_filament() {
    // Owner 2026-11-02 / 2026-11-11: sever refuses later tool calls and undoes
    // nothing, and it must work with only parcai spin running (mcp-server is
    // being retired). Setup: one write on the filament named by the
    // X-Parcai-Filament header, then `sever <filament_id>` on spin's control
    // socket, then a second write on the same header. Success: the sever
    // reply is ok and severed; the step log says severed; the second call is
    // refused and never reaches the upstream; the first step stays COMMITTED.
    // A sever for a filament that is not in the step log is refused.
    let db_path = temp_db();
    let _ = std::fs::remove_file(&db_path);
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "call_aws", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    proxy.set_credential(0, "mcp.example.com");
    let forwarded = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&forwarded);
    let gateway = Gateway::new(
        proxy,
        Box::new(move |_upstream, message| {
            counter.fetch_add(1, Ordering::SeqCst);
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {
                    "content": [{"type": "text", "text": "{\"Instances\":[{\"InstanceId\":\"i-9\"}]}"}],
                    "isError": false
                }
            })
            .to_string())
        }),
    )
    .with_database(&db_path);
    let call = |id: i64| {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {
                "name": "call_aws",
                "arguments": {"cli_command": "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1"}
            }
        })
        .to_string()
    };
    gateway.handle(&call(1), Some("demo-run")).unwrap();
    let filament_id = ParcaiDb::open_readonly(&db_path)
        .unwrap()
        .filament_for_label("header:demo-run")
        .unwrap()
        .expect("filament for header label");

    let stop = AtomicBool::new(false);
    let reply: Value = serde_json::from_str(&spin_control(
        &format!("sever {filament_id}"),
        &gateway,
        &stop,
    ))
    .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["severed"], true, "{reply}");
    assert!(ParcaiDb::open_readonly(&db_path)
        .unwrap()
        .is_severed(filament_id)
        .unwrap());

    let refused: Value =
        serde_json::from_str(&gateway.handle(&call(2), Some("demo-run")).unwrap()).unwrap();
    assert!(refused.get("error").is_some(), "{refused}");
    assert_eq!(forwarded.load(Ordering::SeqCst), 1);
    let steps = ParcaiDb::open_readonly(&db_path)
        .unwrap()
        .dump_steps()
        .unwrap();
    assert_eq!(steps.len(), 1, "{steps:?}");
    assert_eq!(steps[0].status, StepStatus::Committed);

    let stranger = parcai::FilamentId::new();
    let reply: Value =
        serde_json::from_str(&spin_control(&format!("sever {stranger}"), &gateway, &stop)).unwrap();
    assert_eq!(reply["ok"], false, "{reply}");
    let _ = std::fs::remove_file(&db_path);
}

#[test]
fn unwind_on_the_spin_socket_undoes_a_write_through_the_upstream() {
    // Owner 2026-11-11 / 2026-11-13: unwind moves onto parcai spin's control
    // socket (mcp-server is being retired). Setup: one run-instances through
    // the gateway, then a JSON `unwind` line on spin_control with --all /
    // halt. Success: the reply is ok and names the inverse; the upstream saw
    // a terminate-instances call_aws; the compensation is marked done; the
    // filament is IDLE again.
    let db_path = temp_db();
    let _ = std::fs::remove_file(&db_path);
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "call_aws", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    proxy.set_credential(0, "mcp.example.com");
    let seen = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let seen_forward = Arc::clone(&seen);
    let gateway = Gateway::new(
        proxy,
        Box::new(move |_upstream, message| {
            let request: Value = serde_json::from_str(message).unwrap();
            seen_forward.lock().unwrap().push(request.clone());
            let command = request["params"]["arguments"]["cli_command"]
                .as_str()
                .unwrap_or("");
            let body = if command.contains("terminate-instances") {
                "{\"TerminatingInstances\":[{\"InstanceId\":\"i-9\"}]}"
            } else {
                "{\"Instances\":[{\"InstanceId\":\"i-9\"}]}"
            };
            Ok(json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {
                    "content": [{"type": "text", "text": body}],
                    "isError": false
                }
            })
            .to_string())
        }),
    )
    .with_database(&db_path);

    let call = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "call_aws",
            "arguments": {
                "cli_command": "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1 --region us-east-1"
            }
        }
    });
    gateway.handle(&call.to_string(), Some("demo-run")).unwrap();
    let filament_id = ParcaiDb::open_readonly(&db_path)
        .unwrap()
        .filament_for_label("header:demo-run")
        .unwrap()
        .expect("filament for header label");

    let stop = AtomicBool::new(false);
    let line = json!({
        "cmd": "unwind",
        "filament_id": filament_id.to_string(),
        "keep_step": Value::Null,
        "pivots": "halt"
    })
    .to_string();
    let reply: Value = serde_json::from_str(&spin_control(&line, &gateway, &stop)).unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["started"], true, "{reply}");

    let report_path = parcai::proxy::unwind_report_path(&db_path, filament_id);
    let report = wait_for_report(&report_path);
    assert_eq!(report["ok"], true, "{report}");
    let undone = report["undone"].as_array().expect("undone list");
    assert_eq!(undone.len(), 1, "{report}");
    assert_eq!(undone[0], "call_aws");

    let forwarded = seen.lock().unwrap();
    assert_eq!(forwarded.len(), 2, "{forwarded:?}");
    let terminate = forwarded[1]["params"]["arguments"]["cli_command"]
        .as_str()
        .unwrap_or("");
    assert!(
        terminate.contains("terminate-instances") && terminate.contains("i-9"),
        "{terminate}"
    );
    let progress = std::fs::read_to_string(parcai::unwind_progress_path(&db_path, filament_id))
        .unwrap_or_default();
    assert!(
        progress.contains("undo")
            && progress.contains("terminate-instances")
            && progress.contains("ok"),
        "{progress}"
    );

    let log = ParcaiDb::open_readonly(&db_path).unwrap();
    assert!(!log.is_unwinding(filament_id).unwrap());
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(&report_path);
}

#[test]
fn unwind_sends_each_inverse_to_the_upstream_that_made_the_write() {
    // ADR-007, owner 2026-11-18: one filament may write through any number of
    // upstreams, and unwind still walks newest-first. Setup: three upstreams
    // and four committed run-instances, with the first upstream used again as
    // the newest step. The writes go through dispatch, the same record spin
    // makes; the tool router still keeps one name per tool, so this test does
    // not send them through the harness. Success: unwind on the spin socket
    // sends four terminate-instances calls, newest step first, each to the
    // upstream index that owns that credential, and the filament is IDLE.
    let db_path = temp_db();
    let _ = std::fs::remove_file(&db_path);
    let accounts = ["acct-a.example", "acct-b.example", "acct-c.example"];
    let mut proxy = Proxy::new();
    for (index, account) in accounts.iter().enumerate() {
        proxy.set_credential(index, *account);
    }
    let seen = Arc::new(std::sync::Mutex::new(Vec::<(usize, String)>::new()));
    let seen_forward = Arc::clone(&seen);
    let gateway = Gateway::new(
        proxy,
        Box::new(move |upstream, message| {
            let request: Value = serde_json::from_str(message).unwrap();
            let command = request["params"]["arguments"]["cli_command"]
                .as_str()
                .unwrap_or("")
                .to_string();
            seen_forward.lock().unwrap().push((upstream, command));
            Ok(json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {
                    "content": [{"type": "text", "text": "{\"TerminatingInstances\":[]}"}],
                    "isError": false
                }
            })
            .to_string())
        }),
    )
    .with_database(&db_path);

    let filament_id = FilamentId::new();
    {
        let mut log = ParcaiDb::open(&db_path).unwrap();
        log.ensure_filament(filament_id, accounts[0], None, Some("multi"))
            .unwrap();
        // Newest step is acct-a again, so the walk is not "one call per upstream".
        let plan = [
            (accounts[0], "i-1"),
            (accounts[1], "i-2"),
            (accounts[2], "i-3"),
            (accounts[0], "i-4"),
        ];
        for (account, instance) in plan {
            commit_instance(&mut log, filament_id, account, instance);
        }
    }

    let stop = AtomicBool::new(false);
    let line = json!({
        "cmd": "unwind",
        "filament_id": filament_id.to_string(),
        "keep_step": Value::Null,
        "pivots": "halt"
    })
    .to_string();
    let reply: Value = serde_json::from_str(&spin_control(&line, &gateway, &stop)).unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["started"], true, "{reply}");

    let report_path = parcai::proxy::unwind_report_path(&db_path, filament_id);
    let report = wait_for_report(&report_path);
    assert_eq!(report["ok"], true, "{report}");
    assert_eq!(
        report["undone"].as_array().map(Vec::len),
        Some(4),
        "{report}"
    );

    let forwarded = seen.lock().unwrap();
    let got: Vec<(usize, &str)> = forwarded
        .iter()
        .map(|(upstream, command)| (*upstream, command.as_str()))
        .collect();
    assert_eq!(got.len(), 4, "{got:?}");
    // Newest first: i-4 on acct-a, i-3 on acct-c, i-2 on acct-b, i-1 on acct-a.
    let expect = [(0, "i-4"), (2, "i-3"), (1, "i-2"), (0, "i-1")];
    for ((upstream, command), (want_upstream, instance)) in got.iter().zip(expect) {
        assert_eq!(*upstream, want_upstream, "{command}");
        assert!(
            command.contains("terminate-instances") && command.contains(instance),
            "{command}"
        );
    }
    assert!(!ParcaiDb::open_readonly(&db_path)
        .unwrap()
        .is_unwinding(filament_id)
        .unwrap());
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(&report_path);
}

#[test]
fn unwind_refuses_before_any_inverse_when_one_upstream_is_missing() {
    // The walk must not undo the upstreams it can reach and then stop.
    // Setup: writes on three credentials, and parcai spin only has the first
    // two configured. Success: the reply names the missing credential, no
    // inverse is sent, and the filament stays IDLE.
    let db_path = temp_db();
    let _ = std::fs::remove_file(&db_path);
    let accounts = ["acct-a.example", "acct-b.example", "acct-c.example"];
    let mut proxy = Proxy::new();
    proxy.set_credential(0, accounts[0]);
    proxy.set_credential(1, accounts[1]);
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_forward = Arc::clone(&seen);
    let gateway = Gateway::new(
        proxy,
        Box::new(move |_upstream, message| {
            seen_forward.fetch_add(1, Ordering::SeqCst);
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {"content": [{"type": "text", "text": "{}"}], "isError": false}
            })
            .to_string())
        }),
    )
    .with_database(&db_path);

    let filament_id = FilamentId::new();
    {
        let mut log = ParcaiDb::open(&db_path).unwrap();
        log.ensure_filament(filament_id, accounts[0], None, Some("multi"))
            .unwrap();
        for (account, instance) in accounts.iter().zip(["i-1", "i-2", "i-3"]) {
            commit_instance(&mut log, filament_id, account, instance);
        }
    }

    let stop = AtomicBool::new(false);
    let line = json!({
        "cmd": "unwind",
        "filament_id": filament_id.to_string(),
        "keep_step": Value::Null,
        "pivots": "halt"
    })
    .to_string();
    let reply: Value = serde_json::from_str(&spin_control(&line, &gateway, &stop)).unwrap();
    assert_eq!(reply["ok"], false, "{reply}");
    let error = reply["error"].as_str().unwrap_or("");
    assert!(
        error.contains("no upstream configured for credential acct-c.example"),
        "{reply}"
    );
    assert_eq!(seen.load(Ordering::SeqCst), 0);
    assert!(!ParcaiDb::open_readonly(&db_path)
        .unwrap()
        .is_unwinding(filament_id)
        .unwrap());
    let _ = std::fs::remove_file(&db_path);
}

#[test]
fn unwind_sends_a_slack_edit_to_the_parcai_tools_server() {
    // ADR-007, owner 2026-11-12: the Slack inverse is not sent back to Slack's
    // official server. Setup: a committed slack_send_message on mcp.slack.com,
    // and parcai spin configured with that host plus the local tools credential
    // parcai. Success: unwind calls parcai_slack_edit_message on the parcai
    // upstream only, with the channel, ts, and rollback text.
    let db_path = temp_db();
    let _ = std::fs::remove_file(&db_path);
    let mut proxy = Proxy::new();
    proxy.set_credential(0, "mcp.slack.com");
    proxy.set_credential(1, "parcai");
    let seen = Arc::new(std::sync::Mutex::new(Vec::<(usize, String, Value)>::new()));
    let seen_forward = Arc::clone(&seen);
    let gateway = Gateway::new(
        proxy,
        Box::new(move |upstream, message| {
            let request: Value = serde_json::from_str(message).unwrap();
            let name = request["params"]["name"].as_str().unwrap_or("").to_string();
            let arguments = request["params"]["arguments"].clone();
            seen_forward
                .lock()
                .unwrap()
                .push((upstream, name, arguments));
            Ok(json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {"content": [{"type": "text", "text": "{}"}], "isError": false}
            })
            .to_string())
        }),
    )
    .with_database(&db_path);

    let filament_id = FilamentId::new();
    {
        let mut log = ParcaiDb::open(&db_path).unwrap();
        log.ensure_filament(filament_id, "mcp.slack.com", None, Some("slack"))
            .unwrap();
        commit_slack_post(&mut log, filament_id);
    }

    let stop = AtomicBool::new(false);
    let line = json!({
        "cmd": "unwind",
        "filament_id": filament_id.to_string(),
        "keep_step": Value::Null,
        "pivots": "halt"
    })
    .to_string();
    let reply: Value = serde_json::from_str(&spin_control(&line, &gateway, &stop)).unwrap();
    assert_eq!(reply["ok"], true, "{reply}");

    let report_path = parcai::proxy::unwind_report_path(&db_path, filament_id);
    let report = wait_for_report(&report_path);
    assert_eq!(report["ok"], true, "{report}");

    let forwarded = seen.lock().unwrap();
    assert_eq!(forwarded.len(), 1, "{forwarded:?}");
    assert_eq!(
        forwarded[0].0, 1,
        "edit went to upstream {:?}",
        forwarded[0].0
    );
    assert_eq!(forwarded[0].1, "parcai_slack_edit_message");
    assert_eq!(forwarded[0].2["channel"], "C123");
    assert_eq!(forwarded[0].2["ts"], "1503435956.000247");
    assert_eq!(
        forwarded[0].2["text"],
        "This message was rolled back by Parcai."
    );
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(&report_path);
}

/// One slack_send_message, recorded the way `parcai spin` records a write.
fn commit_slack_post(log: &mut ParcaiDb, filament_id: FilamentId) {
    struct Body;
    impl UpstreamClient for Body {
        fn call_tool(&self, _name: &str, _arguments: &Value) -> Result<Value, AdapterError> {
            Ok(json!({
                "content": [{
                    "type": "text",
                    "text": "{\"ok\":true,\"channel\":\"C123\",\"ts\":\"1503435956.000247\"}"
                }],
                "isError": false
            }))
        }
    }
    let credential = "mcp.slack.com";
    let adapter = UpstreamAdapter::new(credential, &Body);
    let payload = json!({"channel_id": "C123", "message": "hello"});
    let urn = adapter
        .resource_urn("slack_send_message", &payload)
        .unwrap();
    let canonical = canonical_json(&payload.to_string()).unwrap();
    let step_id = StepId::new(log.last_step(filament_id).unwrap() + 1).unwrap();
    let target = ActionTarget {
        adapter_id: credential,
        operation: "slack_send_message",
        args: &canonical,
        resource_urn: &urn,
    };
    let token = idempotency_token(filament_id, step_id, &target);
    let hash = action_hash(credential, &target);
    let envelope = DispatchEnvelope::new(credential, "slack_send_message", urn.clone(), payload);
    let dispatched = dispatch(
        &adapter,
        log,
        envelope,
        token.clone(),
        Some((
            StepInsert {
                filament_id,
                step_id,
                credential_id: credential,
                target: &target,
                idempotency_token: &token,
                action_hash: &hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .unwrap_or_else(|error| panic!("{error:?}"));
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
}

/// One run-instances, recorded the way `parcai spin` records a write.
fn commit_instance(log: &mut ParcaiDb, filament_id: FilamentId, credential: &str, instance: &str) {
    struct Body(String);
    impl UpstreamClient for Body {
        fn call_tool(&self, _name: &str, _arguments: &Value) -> Result<Value, AdapterError> {
            Ok(json!({
                "content": [{"type": "text", "text": self.0}],
                "isError": false
            }))
        }
    }
    let body = Body(format!(
        r#"{{"Instances":[{{"InstanceId":"{instance}"}}]}}"#
    ));
    let adapter = UpstreamAdapter::new(credential, &body);
    let payload = json!({
        "cli_command": "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1 --region us-east-1"
    });
    let urn = adapter.resource_urn("call_aws", &payload).unwrap();
    let canonical = canonical_json(&payload.to_string()).unwrap();
    let step_id = StepId::new(log.last_step(filament_id).unwrap() + 1).unwrap();
    let target = ActionTarget {
        adapter_id: credential,
        operation: "call_aws",
        args: &canonical,
        resource_urn: &urn,
    };
    let token = idempotency_token(filament_id, step_id, &target);
    let hash = action_hash(credential, &target);
    let envelope = DispatchEnvelope::new(credential, "call_aws", urn.clone(), payload);
    let dispatched = dispatch(
        &adapter,
        log,
        envelope,
        token.clone(),
        Some((
            StepInsert {
                filament_id,
                step_id,
                credential_id: credential,
                target: &target,
                idempotency_token: &token,
                action_hash: &hash,
                policy_reason: None,
                duplicate_of: None,
            },
            PolicyOutcome::Allowed,
        )),
    )
    .unwrap_or_else(|error| panic!("{error:?}"));
    assert!(dispatched.output.is_ok(), "{:?}", dispatched.output);
}

fn wait_for_report(path: &std::path::Path) -> Value {
    for _ in 0..100 {
        if let Ok(text) = std::fs::read_to_string(path) {
            return serde_json::from_str(&text).unwrap_or_else(|_| json!({"raw": text}));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    panic!("unwind report was not written at {}", path.display());
}
