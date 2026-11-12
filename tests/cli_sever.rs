//! `parcai sever` from the operator's terminal when only `parcai spin` runs.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use parcai::proxy::spin_socket_path;
use parcai::FilamentId;

fn temp_dir() -> std::path::PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = NEXT.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("pcs-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn sever_succeeds_when_only_parcai_spin_is_running() {
    // Owner 2026-11-11: mcp-server is being retired, so `parcai spin` alone
    // must record a sever. Setup: a stand-in for spin's control socket beside
    // PARCAI_DB that answers `sever <id>` with ok and severed; no mcp-server
    // socket exists. The operator types `y`. Success: the CLI exits 0, prints
    // spin's reply, and spin received exactly `sever <filament_id>`.
    let dir = temp_dir();
    let database = dir.join("parcai.db");
    let listener = UnixListener::bind(spin_socket_path(&database)).unwrap();
    let spin = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        let mut writer = &stream;
        writeln!(
            writer,
            "{{\"ok\":true,\"severed\":true,\"anonymous_ingress_severed\":false}}"
        )
        .unwrap();
        line.trim().to_string()
    });

    let filament_id = FilamentId::new();
    let mut child = Command::new(env!("CARGO_BIN_EXE_parcai"))
        .args(["sever", &filament_id.to_string()])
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
    assert!(stdout.contains("\"severed\":true"), "{stdout}");
    assert_eq!(spin.join().unwrap(), format!("sever {filament_id}"));
    let _ = std::fs::remove_dir_all(&dir);
}
