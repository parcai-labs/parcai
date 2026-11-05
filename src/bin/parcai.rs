//! Operator CLI. Unwind and sever are sent to the running runtime.
//! Listing filaments and dumping a trace read the step log directly.

use std::env;
use std::io::{self, Write};
use std::process::ExitCode;

use agent_runtime::cli::{parse_cli, sever_preview};
use agent_runtime::control::{ask, ControlCommand};
use agent_runtime::hashing::FilamentId;
use agent_runtime::{confirmed, plan_unwind, CliCommand, StepLog};

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let command = match parse_cli(&args) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };
    let Some(database) = env::var_os("AGENT_RUNTIME_DB") else {
        eprintln!("set AGENT_RUNTIME_DB to the step log");
        return ExitCode::from(2);
    };
    let database = std::path::PathBuf::from(database);
    match command {
        CliCommand::Filaments => print_filaments(&database),
        CliCommand::Trace { filament_id } => print_trace(&database, &filament_id),
        CliCommand::Unwind {
            filament_id,
            keep_step,
            pivots,
        } => {
            let Ok(filament_id) = FilamentId::parse(&filament_id) else {
                eprintln!("filament_id is not a runtime id");
                return ExitCode::from(2);
            };
            let log = match StepLog::open_readonly(&database) {
                Ok(log) => log,
                Err(error) => {
                    eprintln!("step log: {error}");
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
            print_reply(
                &database,
                &ControlCommand::Unwind {
                    filament_id,
                    request: plan.request,
                },
            )
        }
        CliCommand::Sever { filament_id } => {
            let Ok(filament_id) = FilamentId::parse(&filament_id) else {
                eprintln!("filament_id is not a runtime id");
                return ExitCode::from(2);
            };
            print!("{}", sever_preview(&filament_id.to_string()));
            let _ = io::stdout().flush();
            let mut answer = String::new();
            if io::stdin().read_line(&mut answer).is_err() || !confirmed(&answer) {
                eprintln!("aborted");
                return ExitCode::from(1);
            }
            println!();
            print_reply(&database, &ControlCommand::Sever { filament_id })
        }
    }
}

fn print_filaments(database: &std::path::Path) -> ExitCode {
    let log = match StepLog::open_readonly(database) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("step log: {error}");
            return ExitCode::from(1);
        }
    };
    let filaments = match log.list_filaments() {
        Ok(filaments) => filaments,
        Err(error) => {
            eprintln!("step log: {error}");
            return ExitCode::from(1);
        }
    };
    println!("filament_id\tcreated\tlast_active\tresolved\tcompensated\tirreversible");
    for filament in filaments {
        println!(
            "{}\t{}\t{}\t{}\t{}\t{}",
            filament.filament_id,
            filament.created_at,
            filament.last_active_at,
            filament.resolved,
            filament.compensated,
            filament.irreversible
        );
    }
    ExitCode::SUCCESS
}

fn print_trace(database: &std::path::Path, filament_id: &str) -> ExitCode {
    let log = match StepLog::open_readonly(database) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("step log: {error}");
            return ExitCode::from(1);
        }
    };
    let steps = match log.dump_steps() {
        Ok(steps) => steps,
        Err(error) => {
            eprintln!("step log: {error}");
            return ExitCode::from(1);
        }
    };
    println!("step\tstatus\toperation\tresource");
    for step in steps
        .into_iter()
        .filter(|step| step.filament_id.to_string() == filament_id)
    {
        println!(
            "{}\t{:?}\t{}\t{}",
            step.step_id.get(),
            step.status,
            step.operation,
            step.resource_urn
        );
    }
    ExitCode::SUCCESS
}

fn print_reply(database: &std::path::Path, command: &ControlCommand) -> ExitCode {
    match ask(database, command) {
        Ok(reply) => {
            println!("{reply}");
            if reply.contains("\"ok\":false") {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(1)
        }
    }
}
