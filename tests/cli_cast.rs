//! `parcai cast` from the operator's terminal: start a new header-less filament.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use parcai::proxy::spin_socket_path;

fn temp_dir() -> std::path::PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = NEXT.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("pcc-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A stand-in for spin's control socket that answers one line with `reply`
/// and returns the line it received.
fn fake_spin(database: &std::path::Path, reply: &'static str) -> thread::JoinHandle<String> {
    let listener = UnixListener::bind(spin_socket_path(database)).unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        let mut writer = &stream;
        writeln!(writer, "{reply}").unwrap();
        line.trim().to_string()
    })
}

#[test]
fn cast_prints_the_new_filament_id_from_parcai_spin() {
    // Owner 2026-11-13: `parcai cast` starts a new filament for tool calls
    // without X-Parcai-Filament. Setup: a stand-in spin socket that answers
    // `cast` with a filament id. Success: exit 0, spin received exactly
    // `cast`, and stdout names the id and says header-less calls now go to it.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let spin = fake_spin(
        &database,
        r#"{"ok":true,"filament_id":"01a1d72b-213f-7373-950b-e6296a8526f0"}"#,
    );

    let output = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .arg("cast")
        .env("PARCAI_DB", &database)
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert_eq!(
        stdout.trim(),
        "New filament 01a1d72b-213f-7373-950b-e6296a8526f0. Tool calls without X-Parcai-Filament now go to it."
    );
    assert_eq!(spin.join().unwrap(), "cast");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cast_reports_a_refusal_and_a_missing_spin() {
    // Owner 2026-11-13: cast does not lift a sever, and it needs a running
    // spin. Setup: first a stand-in spin that refuses, then no spin at all.
    // Success: both exit 1; the refusal's reason and the "not running" hint
    // are on stderr.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let spin = fake_spin(
        &database,
        r#"{"ok":false,"error":"the anonymous filament is severed; restart parcai spin"}"#,
    );
    let refused = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .arg("cast")
        .env("PARCAI_DB", &database)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert_eq!(refused.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("severed; restart parcai spin"), "{stderr}");
    assert_eq!(spin.join().unwrap(), "cast");

    std::fs::remove_file(spin_socket_path(&database)).unwrap();
    let missing = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .arg("cast")
        .env("PARCAI_DB", &database)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&missing.stderr);
    assert_eq!(missing.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("parcai spin is not running"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}
