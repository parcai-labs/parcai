//! `parcai unwind` from the operator's terminal when only `parcai spin` runs.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use parcai::db::{ParcaiDb, PolicyOutcome, StepInsert};
use parcai::proxy::{spin_socket_path, unwind_report_path};
use parcai::{
    canonical_json, unwind_progress_path, ActionTarget, CompensationHandle, CompensationLog,
    FilamentId, PendingCompensation, StepId,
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
    // Owner 2026-11-13: unwind requires parcai spin, same as sever. `--detach`
    // returns once the walk has started. Setup: a filament with one undoable
    // step, a stand-in spin socket that answers `started`, and the operator
    // types `y`. Success: exit 0, spin received JSON cmd=unwind, and stdout
    // says the unwind is running.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);

    let listener = UnixListener::bind(spin_socket_path(&database)).unwrap();
    let spin = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        let mut writer = &stream;
        writeln!(writer, "{{\"ok\":true,\"started\":true}}").unwrap();
        line.trim().to_string()
    });

    let mut child = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["unwind", &filament_id.to_string(), "--all", "--detach"])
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
    assert!(
        stdout.contains("Unwind is running in parcai spin"),
        "{stdout}"
    );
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

#[test]
fn typing_d_leaves_a_running_unwind() {
    // Owner 2026-11-13: while the CLI waits, `d` returns the shell and the
    // walk keeps going. Setup: the filament is already UNWINDING, a stand-in
    // spin answers `started`, and stdin is `y` then `d`. Success: exit 0 and
    // stdout says the unwind was left running.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);
    ParcaiDb::open(&database)
        .unwrap()
        .begin_unwind(filament_id)
        .unwrap();
    let listener = UnixListener::bind(spin_socket_path(&database)).unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        writeln!(&stream, "{{\"ok\":true,\"started\":true}}").unwrap();
    });

    let mut child = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["unwind", &filament_id.to_string(), "--all"])
        .env("PARCAI_DB", &database)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"y\nd\n").unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(stdout.contains("Left the unwind running"), "{stdout}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ctrl_c_while_waiting_requests_abort() {
    // Owner 2026-11-13: Ctrl-C aborts the walk, same as --abort. Setup: the
    // filament is UNWINDING and this test holds its walk lock, so the abort
    // is recorded rather than treated as a dead walk. A stand-in spin answers
    // `started`. Success: after SIGINT, stdout says the abort was requested.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);
    let log = ParcaiDb::open(&database).unwrap();
    let _lock = log.lock_walk(filament_id).unwrap().expect("walk lock");
    log.begin_unwind(filament_id).unwrap();
    let listener = UnixListener::bind(spin_socket_path(&database)).unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        writeln!(&stream, "{{\"ok\":true,\"started\":true}}").unwrap();
    });

    let mut child = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["unwind", &filament_id.to_string(), "--all"])
        .env("PARCAI_DB", &database)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"y\n").unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut collected = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 {
            break;
        }
        collected.push_str(&line);
        if collected.contains("Ctrl-C aborts") {
            break;
        }
    }
    assert!(
        collected.contains("Ctrl-C aborts"),
        "never started waiting: {collected}"
    );
    let status = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 {
            break;
        }
        collected.push_str(&line);
        if collected.contains("Abort requested") {
            break;
        }
    }
    let finished = child.wait().unwrap();
    assert!(finished.success(), "{collected}");
    assert!(collected.contains("Abort requested"), "{collected}");
    drop(stdin);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn filaments_shows_a_pivot_halt_after_the_walk() {
    // Owner 2026-11-13: a detached developer looks at `parcai filaments` to see
    // that an unwind stopped. Setup: one filament and a finished report that
    // halted at step 3. Success: the listing says IDLE and names that halt.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);
    std::fs::write(
        unwind_report_path(&database, filament_id),
        r#"{"ok":true,"undone":[],"halted_at":3,"aborted":false,"notice":null}"#,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["filaments"])
        .env("PARCAI_DB", &database)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(
        stdout.contains("IDLE") && stdout.contains("halted at step 3 (Pivot, no undo)"),
        "{stdout}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn filaments_hides_undone_while_an_undo_is_still_waiting() {
    // "unwound" was the last report, so a filament used again still said
    // unwound while new effects were live. Setup: one saved undo that has not
    // run, and a finished unwind report. Success: the unwind column is blank.
    // After that undo runs, the column says unwound.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);
    std::fs::write(
        unwind_report_path(&database, filament_id),
        r#"{"ok":true,"undone":["call_aws"],"halted_at":null,"aborted":false,"notice":null}"#,
    )
    .unwrap();
    let waiting = filaments_stdout(&database);
    let header = waiting.lines().next().expect(&waiting);
    let row = waiting
        .lines()
        .find(|line| line.starts_with(&filament_id.to_string()))
        .expect(&waiting);
    assert!(cell_under(header, row, "unwind").is_empty(), "{waiting}");
    assert!(
        row[header.find("state").expect(&waiting)..].starts_with("IDLE"),
        "{waiting}"
    );

    ParcaiDb::open(&database)
        .unwrap()
        .mark_compensated("tok-1")
        .unwrap();
    let done = filaments_stdout(&database);
    let header = done.lines().next().expect(&done);
    let row = done
        .lines()
        .find(|line| line.starts_with(&filament_id.to_string()))
        .expect(&done);
    assert_eq!(cell_under(header, row, "unwind"), "unwound", "{done}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn trace_says_undone_for_a_step_whose_undo_has_run() {
    // The step row stays COMMITTED after a rollback. The undo is a separate
    // row, so `parcai trace` kept saying Committed. Setup: step 1's undo has
    // run, and step 2's undo is saved and waiting. Success: step 1 says Unwound
    // and step 2 says Committed, each under the status header.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);
    let mut log = ParcaiDb::open(&database).unwrap();
    log.mark_compensated("tok-1").unwrap();
    let args = canonical_json("{}").unwrap();
    let target = ActionTarget {
        adapter_id: "mcp.example.com",
        operation: "slack_send_message",
        args: &args,
        resource_urn: "mcp.slack.com:slack_send_message",
    };
    let step_two = StepId::new(2).unwrap();
    log.record_pending_step(
        StepInsert {
            filament_id,
            step_id: step_two,
            credential_id: "mcp.example.com",
            target: &target,
            idempotency_token: "tok-2",
            action_hash: "hash-2",
            policy_reason: None,
            duplicate_of: None,
        },
        PolicyOutcome::Allowed,
    )
    .unwrap();
    log.record_pending(&PendingCompensation {
        action_token: "tok-2".into(),
        adapter_id: "mcp.example.com".into(),
        operation: "slack_send_message".into(),
        resource_ref: "mcp.slack.com:slack_send_message".into(),
        inverse_operation: "parcai_slack_edit_message".into(),
        payload: json!({}),
    })
    .unwrap();
    log.resolve(CompensationHandle {
        handle_id: "tok-2".into(),
        adapter_id: "mcp.example.com".into(),
        operation: "slack_send_message".into(),
        resource_ref: "mcp.slack.com:slack_send_message".into(),
        inverse_operation: "parcai_slack_edit_message".into(),
        payload: json!({"text": "rolled back"}),
        idempotency_token: "undo-tok-2".into(),
    })
    .unwrap();
    log.commit_step(filament_id, step_two, &json!({"ok": true}))
        .unwrap();
    drop(log);

    let output = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["trace", &filament_id.to_string()])
        .env("PARCAI_DB", &database)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    let header = stdout.lines().next().expect(&stdout);
    let step_one = stdout
        .lines()
        .find(|line| line.split_whitespace().next() == Some("1"))
        .expect(&stdout);
    let step_two = stdout
        .lines()
        .find(|line| line.split_whitespace().next() == Some("2"))
        .expect(&stdout);
    let status_at = header.find("status").expect(&stdout);
    assert!(step_one[status_at..].starts_with("Unwound"), "{stdout}");
    assert!(step_two[status_at..].starts_with("Committed"), "{stdout}");
    let operation_at = header.find("operation").expect(&stdout);
    assert!(
        step_two[operation_at..].starts_with("slack_send_message"),
        "{stdout}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn cell_under<'a>(header: &str, row: &'a str, name: &str) -> &'a str {
    let start = header
        .find(name)
        .unwrap_or_else(|| panic!("{name} missing in {header}"));
    let after = start + name.len();
    let end = header[after..]
        .find(|c: char| !c.is_whitespace())
        .map(|offset| after + offset)
        .unwrap_or(row.len());
    row.get(start..end.min(row.len())).unwrap_or("").trim()
}

fn filaments_stdout(database: &std::path::Path) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["filaments"])
        .env("PARCAI_DB", database)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn trace_follow_prints_lines_from_a_running_unwind() {
    // Owner 2026-11-13: `parcai trace --follow` re-enters a live unwind.
    // Setup: the filament is UNWINDING, then a progress line and a finished
    // report appear. Success: stdout contains the step line and the command exits.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let filament_id = seed_undoable_step(&database);
    ParcaiDb::open(&database)
        .unwrap()
        .begin_unwind(filament_id)
        .unwrap();
    let progress = unwind_progress_path(&database, filament_id);
    let report = unwind_report_path(&database, filament_id);

    let child = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["trace", &filament_id.to_string(), "--follow"])
        .env("PARCAI_DB", &database)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::fs::write(
        &progress,
        "step 1  undo   call_aws -> terminate-instances   urn\n",
    )
    .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    ParcaiDb::open(&database)
        .unwrap()
        .finish_unwind(filament_id)
        .unwrap();
    std::fs::write(
        &report,
        r#"{"ok":true,"undone":["call_aws"],"halted_at":null}"#,
    )
    .unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(stdout.contains("terminate-instances"), "{stdout}");
    let _ = std::fs::remove_dir_all(&dir);
}
