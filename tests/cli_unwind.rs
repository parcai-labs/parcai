//! `parcai unwind` from the operator's terminal when only `parcai spin` runs.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use parcai::db::{ParcaiDb, PolicyOutcome, StepInsert};
use parcai::proxy::spin_socket_path;
use parcai::{
    canonical_json, ActionTarget, CompensationHandle, CompensationLog, FilamentId,
    PendingCompensation, StepId,
};
use serde_json::json;

fn temp_dir() -> std::path::PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = NEXT.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("pcu-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn seed_undoable_step(database: &std::path::Path) -> FilamentId {
    let filament_id = FilamentId::new();
    let mut log = ParcaiDb::open(database).unwrap();
    log.ensure_filament(filament_id, "mcp.example.com", None, Some("header:demo"))
        .unwrap();
    let args = canonical_json("{}").unwrap();
    let target = ActionTarget {
        adapter_id: "mcp.example.com",
        operation: "call_aws",
        args: &args,
        resource_urn: "mcp.example.com:ec2:us-east-1",
    };
    log.record_pending_step(
        StepInsert {
            filament_id,
            step_id: StepId::FIRST,
            credential_id: "mcp.example.com",
            target: &target,
            idempotency_token: "tok-1",
            action_hash: "hash-1",
            policy_reason: None,
            duplicate_of: None,
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();
    log.record_pending(&PendingCompensation {
        action_token: "tok-1".into(),
        adapter_id: "mcp.example.com".into(),
        operation: "call_aws".into(),
        resource_ref: "mcp.example.com:ec2:us-east-1".into(),
        inverse_operation: "call_aws".into(),
        payload: json!({}),
    })
    .unwrap();
    log.resolve(CompensationHandle {
        handle_id: "tok-1".into(),
        adapter_id: "mcp.example.com".into(),
        operation: "call_aws".into(),
        resource_ref: "mcp.example.com:ec2:us-east-1".into(),
        inverse_operation: "call_aws".into(),
        payload: json!({"cli_command": "aws ec2 terminate-instances --instance-ids i-9"}),
        idempotency_token: "undo-tok-1".into(),
    })
    .unwrap();
    log.commit_step(filament_id, StepId::FIRST, &json!({"ok": true}))
        .unwrap();
    filament_id
}

#[test]
fn unwind_sends_json_to_parcai_spin() {
    // Owner 2026-11-13: unwind requires parcai spin, same as sever. Setup: a
    // filament with one undoable step in PARCAI_DB, a stand-in spin socket
    // that answers an unwind JSON line with ok, and the operator types `y`.
    // Success: exit 0, spin received a JSON cmd=unwind for that filament, and
    // stdout shows spin's reply.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);

    let listener = UnixListener::bind(spin_socket_path(&database)).unwrap();
    let spin = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        let mut writer = &stream;
        writeln!(
            writer,
            "{{\"ok\":true,\"undone\":[\"call_aws\"],\"halted_at\":null,\"aborted\":false,\"notice\":null}}"
        )
        .unwrap();
        line.trim().to_string()
    });

    let mut child = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["unwind", &filament_id.to_string(), "--all"])
        .env("PARCAI_DB", &database)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"y\n").unwrap();
    let output = child.wait_with_output().unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(stdout.contains("\"undone\""), "{stdout}");
    let sent: serde_json::Value = serde_json::from_str(&spin.join().unwrap()).unwrap();
    assert_eq!(sent["cmd"], "unwind");
    assert_eq!(sent["filament_id"], filament_id.to_string());
    assert_eq!(sent["pivots"], "halt");
    assert!(sent["keep_step"].is_null(), "{sent}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn unwind_without_parcai_spin_says_spin_is_not_running() {
    // Owner 2026-11-13: with spin off there is nothing to compensate through.
    // Setup: an undoable step, no spin socket, operator types `y`.
    // Success: exit 1 and stderr names parcai spin.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);

    let mut child = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["unwind", &filament_id.to_string(), "--all"])
        .env("PARCAI_DB", &database)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"y\n").unwrap();
    let output = child.wait_with_output().unwrap();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("parcai spin is not running") && stderr.contains("unwind"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
