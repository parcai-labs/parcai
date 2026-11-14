//! Control messages between the `parcai` CLI and the runtime.
//!
//! `parcai unwind` sends a JSON object on `parcai spin`'s control socket
//! (`parcai-spin.sock`). Word commands (`stop`, `cast`, `sever`) share that
//! socket. The older `parcai.sock` beside the step log remains for
//! `mcp-server` until that binary is fully retired. `filaments` and `trace`
//! do not use a socket.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::thread;

use serde_json::{json, Value};

use crate::hashing::{FilamentId, StepId};
use crate::unwind::{PivotPass, UnwindReport, UnwindRequest};

/// Socket file next to the step log. `mcp-server` listens here.
pub fn socket_path(database: &Path) -> PathBuf {
    database
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("parcai.sock")
}

/// What the CLI asks the runtime to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlCommand {
    Unwind {
        filament_id: FilamentId,
        request: UnwindRequest,
    },
    Sever {
        filament_id: FilamentId,
    },
}

pub fn encode_control(command: &ControlCommand) -> String {
    match command {
        ControlCommand::Unwind {
            filament_id,
            request,
        } => {
            let pivots = match &request.pivots {
                PivotPass::Halt => json!("halt"),
                PivotPass::ForceAll => json!("all"),
            };
            json!({
                "cmd": "unwind",
                "filament_id": filament_id.to_string(),
                "keep_step": request.keep_through.map(|step| step.get()),
                "pivots": pivots,
            })
            .to_string()
        }
        ControlCommand::Sever { filament_id } => json!({
            "cmd": "sever",
            "filament_id": filament_id.to_string(),
        })
        .to_string(),
    }
}

pub fn decode_control(line: &str) -> Result<ControlCommand, String> {
    let value: Value = serde_json::from_str(line).map_err(|error| error.to_string())?;
    let filament_id = FilamentId::parse(
        value
            .get("filament_id")
            .and_then(|item| item.as_str())
            .ok_or("missing filament_id")?,
    )
    .map_err(|error| error.to_string())?;
    match value.get("cmd").and_then(|item| item.as_str()) {
        Some("unwind") => {
            let keep = value
                .get("keep_step")
                .and_then(|item| item.as_u64())
                .and_then(StepId::new);
            let pivots = match value.get("pivots") {
                Some(Value::String(text)) if text == "all" => PivotPass::ForceAll,
                Some(Value::String(text)) if text == "halt" => PivotPass::Halt,
                Some(Value::Array(_)) => {
                    return Err("passing named Pivot steps is not supported; use all".into())
                }
                _ => PivotPass::Halt,
            };
            Ok(ControlCommand::Unwind {
                filament_id,
                request: UnwindRequest {
                    keep_through: keep,
                    pivots,
                },
            })
        }
        Some("sever") => Ok(ControlCommand::Sever { filament_id }),
        Some(other) => Err(format!("unknown command {other}")),
        None => Err("missing cmd".into()),
    }
}

pub fn encode_report(report: &UnwindReport) -> String {
    json!({
        "ok": true,
        "undone": report.undone.iter().map(|handle| handle.inverse_operation.clone()).collect::<Vec<_>>(),
        "halted_at": report.halted_at,
        "aborted": report.aborted,
        "notice": report.notice,
    })
    .to_string()
}

pub fn encode_severed() -> String {
    json!({"ok": true, "severed": true}).to_string()
}

pub fn encode_error(detail: &str) -> String {
    json!({"ok": false, "error": detail}).to_string()
}

/// Accept one JSON line per connection and write one JSON line back.
pub fn listen<F>(path: &Path, handler: F)
where
    F: Fn(String) -> String + Send + Sync + 'static,
{
    let _ = std::fs::remove_file(path);
    let listener = match std::os::unix::net::UnixListener::bind(path) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("parcai socket: {error}");
            return;
        }
    };
    for incoming in listener.incoming() {
        let Ok(mut stream) = incoming else {
            continue;
        };
        let mut reader = BufReader::new(stream.try_clone().expect("socket"));
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() {
            continue;
        }
        let reply = handler(line);
        let _ = writeln!(stream, "{reply}");
    }
}

/// Send one command to a running `mcp-server` and return its reply line.
pub fn ask(database: &Path, command: &ControlCommand) -> Result<String, String> {
    let path = socket_path(database);
    let mut stream = std::os::unix::net::UnixStream::connect(&path)
        .map_err(|_| format!("runtime is not listening at {}", path.display()))?;
    writeln!(stream, "{}", encode_control(command)).map_err(|error| error.to_string())?;
    let mut reply = String::new();
    BufReader::new(stream)
        .read_line(&mut reply)
        .map_err(|error| error.to_string())?;
    Ok(reply.trim().to_string())
}

/// Run `handler` on a background thread and return once the socket file exists.
pub fn listen_in_background<F>(path: PathBuf, handler: F) -> thread::JoinHandle<()>
where
    F: Fn(String) -> String + Send + Sync + 'static,
{
    let bound = path.clone();
    let handle = thread::spawn(move || listen(&bound, handler));
    for _ in 0..50 {
        if path.exists() {
            break;
        }
        thread::sleep(std::time::Duration::from_millis(10));
    }
    handle
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rewind_line_keeps_the_step_and_passes_every_pivot() {
        // The socket carries the same choice the CLI parsed: keep step 2,
        // and pass every Pivot (--force-all).
        let filament_id = FilamentId::new();
        let line = encode_control(&ControlCommand::Unwind {
            filament_id,
            request: UnwindRequest {
                keep_through: StepId::new(2),
                pivots: PivotPass::ForceAll,
            },
        });
        let decoded = decode_control(&line).unwrap();
        match decoded {
            ControlCommand::Unwind { request, .. } => {
                assert_eq!(request.keep_through.unwrap().get(), 2);
                assert_eq!(request.pivots, PivotPass::ForceAll);
            }
            other => panic!("expected unwind, got {other:?}"),
        }
    }

    #[test]
    fn a_rewind_line_naming_pivot_steps_is_rejected() {
        // ADR-007, owner 2026-11-08: --bypass-pivots is dropped everywhere.
        // Setup: a socket line that names step 4 as the only Pivot to pass.
        // Success: the runtime refuses the line instead of passing step 4.
        let line = json!({
            "cmd": "unwind",
            "filament_id": FilamentId::new().to_string(),
            "keep_step": 2,
            "pivots": [4],
        })
        .to_string();
        assert!(decode_control(&line).is_err());
    }
}
