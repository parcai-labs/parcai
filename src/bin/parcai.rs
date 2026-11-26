//! Operator CLI. Unwind and sever are sent to the running runtime.
//! Listing filaments and dumping a trace read the step log directly.

use std::env;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use parcai::cli::{
    format_columns, help_text, parse_cli, sever_preview, unknown_steps_line, ResolveOutcome,
};
use parcai::control::{encode_control, ControlCommand};
use parcai::hashing::FilamentId;
use parcai::proxy::{spin_socket_path, unwind_report_path};
use parcai::tools::{serve, GitHubWeb, SlackWeb};
use parcai::{
    confirmed, plan_unwind, unwind_close, unwind_outcome, unwind_progress_path, AbortOutcome,
    CliCommand, OperatorResolution, ParcaiDb, ProgressCursor, StepId,
};

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let command = match parse_cli(&args) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };
    if let CliCommand::Help { topic } = &command {
        return match help_text(topic.as_deref()) {
            Ok(text) => {
                print!("{text}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("{error}");
                ExitCode::from(2)
            }
        };
    }
    if let CliCommand::Tools = &command {
        return match serve(&SlackWeb::from_env(), &GitHubWeb::from_env()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::from(1)
            }
        };
    }
    let Some(database) = env::var_os("PARCAI_DB") else {
        eprintln!("set PARCAI_DB to the runtime database");
        return ExitCode::from(2);
    };
    let database = std::path::PathBuf::from(database);
    match command {
        CliCommand::Help { .. } => unreachable!("help returns before PARCAI_DB is read"),
        CliCommand::Tools => unreachable!("tools returns before PARCAI_DB is read"),
        CliCommand::Spin { port } => run_spin(&database, port),
        CliCommand::Stop => print_stop(&database),
        CliCommand::Cast => cast(&database),
        CliCommand::Filaments => print_filaments(&database),
        CliCommand::Trace {
            filament_id,
            follow,
        } => {
            if follow {
                follow_unwind(&database, &filament_id)
            } else {
                print_trace(&database, &filament_id)
            }
        }
        CliCommand::Unwind {
            filament_id,
            keep_step,
            pivots,
            detach,
        } => {
            let Ok(filament_id) = FilamentId::parse(&filament_id) else {
                eprintln!("filament_id is not a runtime id");
                return ExitCode::from(2);
            };
            let log = match ParcaiDb::open_readonly(&database) {
                Ok(log) => log,
                Err(error) => {
                    eprintln!("PARCAI_DB: {error}");
                    return ExitCode::from(1);
                }
            };
            let plan = match plan_unwind(&log, filament_id, keep_step, pivots) {
                Ok(plan) => plan,
                Err(error) => {
                    eprintln!("{error}");
                    return ExitCode::from(2);
                }
            };
            if !plan.confirm {
                println!("{}", plan.message);
                return ExitCode::SUCCESS;
            }
            print!("{}", plan.message);
            let _ = io::stdout().flush();
            let mut answer = String::new();
            if io::stdin().read_line(&mut answer).is_err() || !confirmed(&answer) {
                eprintln!("aborted");
                return ExitCode::from(1);
            }
            println!();
            send_unwind(&database, &filament_id.to_string(), plan.request, detach)
        }
        CliCommand::AbortUnwind { filament_id } => abort_unwind(&database, &filament_id),
        CliCommand::Sever { filament_id, now } => {
            let Ok(filament_id) = FilamentId::parse(&filament_id) else {
                eprintln!("filament_id is not a runtime id");
                return ExitCode::from(2);
            };
            print!("{}", sever_preview(&filament_id.to_string(), now));
            let _ = io::stdout().flush();
            let mut answer = String::new();
            if io::stdin().read_line(&mut answer).is_err() || !confirmed(&answer) {
                eprintln!("aborted");
                return ExitCode::from(1);
            }
            println!();
            let exit = match ask_spin(&database, &format!("sever {filament_id}")) {
                Ok(reply) => {
                    println!("{reply}");
                    if reply.contains("\"ok\":false") {
                        ExitCode::from(1)
                    } else {
                        ExitCode::SUCCESS
                    }
                }
                Err(_) => {
                    eprintln!("parcai spin is not running, so no tool calls are passing through Parcai. Start it with `parcai spin` if you need to sever.");
                    return ExitCode::from(1);
                }
            };
            if now {
                print_unknown_steps(&database, filament_id);
            }
            exit
        }
        CliCommand::Resolve {
            filament_id,
            step,
            outcome,
        } => resolve_step(&database, &filament_id, step, outcome),
    }
}

fn print_unknown_steps(database: &std::path::Path, filament_id: FilamentId) {
    let log = match ParcaiDb::open(database) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return;
        }
    };
    match log.mark_pending_unknown(filament_id) {
        Ok(steps) => println!("{}", unknown_steps_line(&steps)),
        Err(error) => eprintln!("PARCAI_DB: {error}"),
    }
}

fn resolve_step(
    database: &std::path::Path,
    filament_id: &str,
    step: u64,
    outcome: ResolveOutcome,
) -> ExitCode {
    let Ok(filament_id_parsed) = FilamentId::parse(filament_id) else {
        eprintln!("filament_id is not a runtime id");
        return ExitCode::from(2);
    };
    let Some(step_id) = StepId::new(step) else {
        eprintln!("step ids start at 1");
        return ExitCode::from(2);
    };
    let (word, resolution) = match outcome {
        ResolveOutcome::Committed => ("COMMITTED", OperatorResolution::Committed),
        ResolveOutcome::Failed => ("FAILED", OperatorResolution::Failed),
    };
    print!(
        "Mark step {step} of {filament_id} {word}. A settled step cannot be changed. Enter 'y' to continue or 'n' to abort:"
    );
    let _ = io::stdout().flush();
    let mut answer = String::new();
    if io::stdin().read_line(&mut answer).is_err() || !confirmed(&answer) {
        eprintln!("aborted");
        return ExitCode::from(1);
    }
    println!();
    let log = match ParcaiDb::open(database) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return ExitCode::from(1);
        }
    };
    match log.resolve_step(filament_id_parsed, step_id, resolution) {
        Ok(()) => {
            println!("Step {step} is {word}.");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(1)
        }
    }
}

fn abort_unwind(database: &std::path::Path, filament_id: &str) -> ExitCode {
    let missing = || {
        eprintln!("Filament {filament_id} does not exist.");
        ExitCode::from(1)
    };
    let Ok(id) = FilamentId::parse(filament_id) else {
        return missing();
    };
    if !database.exists() {
        eprintln!("PARCAI_DB: no step log at {}", database.display());
        return ExitCode::from(1);
    }
    let log = match ParcaiDb::open(database) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return ExitCode::from(1);
        }
    };
    match log.request_abort(id) {
        Ok(AbortOutcome::NoSuchFilament) => missing(),
        Ok(AbortOutcome::NotUnwinding) => {
            eprintln!("Filament {filament_id} is not unwinding.");
            ExitCode::from(1)
        }
        Ok(AbortOutcome::Requested) => {
            println!(
                "Abort requested for {filament_id}. The unwind stops after the step in flight."
            );
            ExitCode::SUCCESS
        }
        Ok(AbortOutcome::ResetDeadWalk) => {
            println!("No unwind was running for {filament_id}. It is IDLE now.");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            ExitCode::from(1)
        }
    }
}

fn run_spin(database: &std::path::Path, port: Option<u16>) -> ExitCode {
    let port = match port {
        Some(port) => port,
        None => match env::var("PARCAI_PORT") {
            Ok(value) => match value.parse() {
                Ok(port) => port,
                Err(_) => {
                    eprintln!("PARCAI_PORT must be a number, got {value}");
                    return ExitCode::from(2);
                }
            },
            Err(_) => 8080,
        },
    };
    let stop = Arc::new(AtomicBool::new(false));
    let socket = spin_socket_path(database);

    let interrupted = Arc::clone(&stop);
    thread::spawn(move || {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return;
        };
        runtime.block_on(async {
            if tokio::signal::ctrl_c().await.is_err() {
                return;
            }
            interrupted.store(true, Ordering::SeqCst);
            eprintln!("parcai: stopping after calls in flight (Ctrl-C again to quit now)");
            let _ = tokio::signal::ctrl_c().await;
            std::process::exit(130);
        });
    });

    let result = parcai::proxy::spin(port, stop, socket.clone(), database);
    let _ = std::fs::remove_file(&socket);
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(1)
        }
    }
}

fn print_stop(database: &std::path::Path) -> ExitCode {
    match ask_spin(database, "stop") {
        Ok(reply) => {
            println!("{reply}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(1)
        }
    }
}

fn cast(database: &std::path::Path) -> ExitCode {
    let reply = match ask_spin(database, "cast") {
        Ok(reply) => reply,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(1);
        }
    };
    let reply: serde_json::Value = serde_json::from_str(&reply).unwrap_or_default();
    match reply["filament_id"].as_str() {
        Some(filament_id) if reply["ok"] == true => {
            println!(
                "New filament {filament_id}. Tool calls without X-Parcai-Filament now go to it."
            );
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!(
                "{}",
                reply["error"]
                    .as_str()
                    .unwrap_or("parcai spin refused cast")
            );
            ExitCode::from(1)
        }
    }
}

/// Send one line to the running `parcai spin` and return its reply line.
fn ask_spin(database: &std::path::Path, line: &str) -> Result<String, String> {
    let path = spin_socket_path(database);
    let mut stream = UnixStream::connect(&path).map_err(|_| {
        format!(
            "parcai spin is not running for this step log ({})",
            path.display()
        )
    })?;
    writeln!(stream, "{line}").map_err(|_| "parcai spin closed the socket".to_string())?;
    let mut reply = String::new();
    let _ = BufReader::new(stream).read_line(&mut reply);
    Ok(reply.trim().to_string())
}

fn print_filaments(database: &std::path::Path) -> ExitCode {
    let log = match ParcaiDb::open_readonly(database) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return ExitCode::from(1);
        }
    };
    let filaments = match log.list_filaments() {
        Ok(filaments) => filaments,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return ExitCode::from(1);
        }
    };
    let mut rows = Vec::new();
    for filament in filaments {
        let report = FilamentId::parse(&filament.filament_id)
            .ok()
            .and_then(|id| std::fs::read_to_string(unwind_report_path(database, id)).ok());
        let outcome = unwind_outcome(&filament.state, report.as_deref(), filament.resolved);
        let unwind = outcome
            .strip_prefix(&filament.state)
            .unwrap_or(&outcome)
            .trim();
        rows.push(vec![
            filament.filament_id,
            filament.state,
            unwind.to_string(),
            filament.created_at.to_string(),
            filament.last_active_at.to_string(),
            filament.resolved.to_string(),
            filament.compensated.to_string(),
            filament.irreversible.to_string(),
        ]);
    }
    print!(
        "{}",
        format_columns(
            &[
                "filament_id",
                "state",
                "unwind",
                "created",
                "last_active",
                "resolved",
                "compensated",
                "irreversible",
            ],
            &rows,
        )
    );
    ExitCode::SUCCESS
}

fn print_trace(database: &std::path::Path, filament_id: &str) -> ExitCode {
    let log = match ParcaiDb::open_readonly(database) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return ExitCode::from(1);
        }
    };
    let Ok(id) = FilamentId::parse(filament_id) else {
        eprintln!("filament_id is not a runtime id");
        return ExitCode::from(2);
    };
    let steps = match log.dump_steps() {
        Ok(steps) => steps,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return ExitCode::from(1);
        }
    };
    let compensations = match log.compensation_statuses(id) {
        Ok(compensations) => compensations,
        Err(error) => {
            eprintln!("PARCAI_DB: {error}");
            return ExitCode::from(1);
        }
    };
    let mut rows = Vec::new();
    for step in steps
        .into_iter()
        .filter(|step| step.filament_id.to_string() == filament_id)
    {
        let status = match compensations.get(&step.step_id.get()).map(String::as_str) {
            Some("COMPENSATED") => "Unwound".to_string(),
            _ => format!("{:?}", step.status),
        };
        rows.push(vec![
            step.step_id.get().to_string(),
            status,
            step.operation,
            step.resource_urn,
        ]);
    }
    print!(
        "{}",
        format_columns(&["step", "status", "operation", "resource"], &rows)
    );
    ExitCode::SUCCESS
}

fn follow_unwind(database: &std::path::Path, filament_id: &str) -> ExitCode {
    let Ok(id) = FilamentId::parse(filament_id) else {
        eprintln!("filament_id is not a runtime id");
        return ExitCode::from(2);
    };
    let progress_path = unwind_progress_path(database, id);
    let report_path = unwind_report_path(database, id);
    let mut shown = 0usize;
    let mut saw_line = false;
    for _ in 0..400 {
        if let Some(next) = new_progress(&progress_path, &mut shown) {
            print!("{next}");
            let _ = io::stdout().flush();
            saw_line = true;
        }
        let running = ParcaiDb::open_readonly(database)
            .and_then(|log| log.is_unwinding(id))
            .unwrap_or(false);
        if report_path.exists() && !running {
            if let Some(next) = new_progress(&progress_path, &mut shown) {
                print!("{next}");
            }
            if let Ok(text) = std::fs::read_to_string(&report_path) {
                let progress = std::fs::read_to_string(&progress_path).unwrap_or_default();
                println!("{}", unwind_close(&text, &progress));
            }
            return ExitCode::SUCCESS;
        }
        if !running && !report_path.exists() && saw_line {
            return ExitCode::SUCCESS;
        }
        if !running && !report_path.exists() && !progress_path.exists() {
            println!("No unwind is running for {filament_id}.");
            return ExitCode::SUCCESS;
        }
        thread::sleep(Duration::from_millis(50));
    }
    if !saw_line {
        println!("No unwind is running for {filament_id}.");
    }
    ExitCode::SUCCESS
}

/// Lines written since `cursor` was created. The file that was already there
/// belongs to the previous walk.
fn fresh_progress(path: &std::path::Path, cursor: &mut ProgressCursor) -> Option<String> {
    let meta = std::fs::metadata(path).ok()?;
    let text = std::fs::read_to_string(path).ok()?;
    cursor.take(meta.ino(), &text)
}

/// Bytes appended to the progress file since `shown`.
fn new_progress(path: &std::path::Path, shown: &mut usize) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    if text.len() < *shown {
        *shown = 0;
    }
    if text.len() == *shown {
        return None;
    }
    let next = text[*shown..].to_string();
    *shown = text.len();
    Some(next)
}

fn send_unwind(
    database: &std::path::Path,
    filament_id: &str,
    request: parcai::UnwindRequest,
    detach: bool,
) -> ExitCode {
    let Ok(id) = FilamentId::parse(filament_id) else {
        eprintln!("filament_id is not a runtime id");
        return ExitCode::from(2);
    };
    let progress_path = unwind_progress_path(database, id);
    let baseline = std::fs::metadata(&progress_path)
        .ok()
        .map(|meta| (meta.ino(), meta.len() as usize));
    let reply = match ask_spin(
        database,
        &encode_control(&ControlCommand::Unwind {
            filament_id: id,
            request,
        }),
    ) {
        Ok(reply) => reply,
        Err(_) => {
            eprintln!("parcai spin is not running, so no tool calls are passing through Parcai. Start it with `parcai spin` if you need to unwind.");
            return ExitCode::from(1);
        }
    };
    if reply.contains("\"ok\":false") {
        println!("{reply}");
        return ExitCode::from(1);
    }
    if !reply.contains("\"started\":true") {
        println!("{reply}");
        return ExitCode::SUCCESS;
    }
    if detach {
        println!(
            "Unwind is running in parcai spin. Stop it with `parcai unwind {filament_id} --abort`."
        );
        return ExitCode::SUCCESS;
    }
    wait_for_unwind(database, filament_id, baseline)
}

/// Wait until the background walk writes its report. Ctrl-C aborts the walk.
/// A line `d` or `detach` returns and leaves the walk running.
fn wait_for_unwind(
    database: &std::path::Path,
    filament_id: &str,
    baseline: Option<(u64, usize)>,
) -> ExitCode {
    println!("Ctrl-C aborts the unwind. Type d and press Enter to leave it running.");
    let _ = io::stdout().flush();
    let leave = Arc::new(AtomicBool::new(false));
    let abort = Arc::new(AtomicBool::new(false));
    let leave_stdin = Arc::clone(&leave);
    thread::spawn(move || {
        let stdin = io::stdin();
        let mut line = String::new();
        while let Ok(n) = stdin.read_line(&mut line) {
            if n == 0 {
                break;
            }
            let word = line.trim();
            if word == "d" || word == "detach" {
                leave_stdin.store(true, Ordering::SeqCst);
                break;
            }
            line.clear();
        }
    });
    let abort_signal = Arc::clone(&abort);
    thread::spawn(move || {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return;
        };
        runtime.block_on(async {
            if tokio::signal::ctrl_c().await.is_ok() {
                abort_signal.store(true, Ordering::SeqCst);
            }
        });
    });
    let Ok(id) = FilamentId::parse(filament_id) else {
        return ExitCode::from(2);
    };
    let report_path = unwind_report_path(database, id);
    let progress_path = unwind_progress_path(database, id);
    let (inode, len) = baseline.unwrap_or((0, 0));
    let mut cursor = ProgressCursor::after((inode != 0).then_some(inode), len);
    loop {
        if leave.load(Ordering::SeqCst) {
            println!(
                "Left the unwind running. Stop it with `parcai unwind {filament_id} --abort`."
            );
            return ExitCode::SUCCESS;
        }
        if abort.load(Ordering::SeqCst) {
            return abort_unwind(database, filament_id);
        }
        if let Some(next) = fresh_progress(&progress_path, &mut cursor) {
            print!("{next}");
            let _ = io::stdout().flush();
        }
        if let Ok(text) = std::fs::read_to_string(&report_path) {
            if let Some(next) = fresh_progress(&progress_path, &mut cursor) {
                print!("{next}");
            }
            let progress = std::fs::read_to_string(&progress_path).unwrap_or_default();
            println!("{}", unwind_close(&text, &progress));
            return if text.contains("\"ok\":false") {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            };
        }
        thread::sleep(Duration::from_millis(50));
    }
}
