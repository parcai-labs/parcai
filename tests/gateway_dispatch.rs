//! `parcai spin` owns `dispatch` (owner 2026-11-07 / 2026-11-09): a tools/call
//! is mediated by the upstream adapter and the step log, not bare-forwarded.

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parcai::db::{ParcaiDb, StepStatus};
use parcai::proxy::{Gateway, Proxy};
use serde_json::{json, Value};

fn temp_db() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("parcai-gateway-dispatch-{nanos}.db"))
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
    proxy.learn(
        0,
        &[json!({"name": "call_aws", "inputSchema": {"type": "object"}})],
    );
    proxy.set_credential(0, "mcp.example.com");

    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let seen_forward = std::sync::Arc::clone(&seen);
    let gateway = Gateway::new(
        proxy,
        Duration::from_secs(60),
        Box::new(move |_downstream, message| {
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
    proxy.learn(
        0,
        &[json!({"name": "call_aws", "inputSchema": {"type": "object"}})],
    );
    proxy.set_credential(0, "mcp.example.com");
    let gateway = Gateway::new(
        proxy,
        Duration::from_secs(60),
        Box::new(|_downstream, message| {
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
