//! `parcai help` from the operator's terminal.

use std::process::Command;

fn parcai(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(args)
        .env_remove("PARCAI_DB")
        .output()
        .unwrap()
}

#[test]
fn help_works_before_any_step_log_is_configured() {
    // Doc §2.12 `parcai help`. Setup: run the real binary with PARCAI_DB unset,
    // as a new operator would. Success: `parcai help` exits 0 and lists unwind;
    // `parcai help unwind` exits 0 and explains --force-all.
    let overview = parcai(&["help"]);
    assert!(overview.status.success());
    assert!(String::from_utf8_lossy(&overview.stdout).contains("unwind"));

    let unwind = parcai(&["help", "unwind"]);
    assert!(unwind.status.success());
    assert!(String::from_utf8_lossy(&unwind.stdout).contains("--force-all"));
}

#[test]
fn an_unknown_command_exits_2_and_points_to_help() {
    // Backlog item: a wrong command prints the error plus a pointer to
    // `parcai help`. Success: exit code 2, and stderr names `parcai help`.
    let output = parcai(&["wind"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("parcai help"));
}
