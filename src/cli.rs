//! Operator commands for the `parcai` binary.
//!
//! `filament_id` is the runtime's own id. A LangGraph `thread_id` is not accepted.

use crate::unwind::PivotPass;

/// One invocation of the operator CLI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliCommand {
    Filaments,
    /// Listen for the harness on 127.0.0.1. `None` means `PARCAI_PORT`, then 8080.
    Spin {
        port: Option<u16>,
    },
    /// Ask the running `parcai spin` to finish in-flight calls and exit.
    Stop,
    Trace {
        filament_id: String,
    },
    Unwind {
        filament_id: String,
        /// Last step to keep. `None` unwinds from the newest step back to the
        /// first Pivot. Steps after a named step are unwound.
        keep_step: Option<u64>,
        pivots: PivotPass,
    },
    Sever {
        filament_id: String,
    },
}

/// Parse `parcai` arguments, not including the program name.
pub fn parse_cli(args: &[String]) -> Result<CliCommand, String> {
    let mut args = args.iter().map(String::as_str).peekable();
    let command = args
        .next()
        .ok_or("usage: parcai spin | stop | fila | trace | unwind | sever")?;
    match command {
        "fila" => {
            if args.next().is_some() {
                return Err("parcai fila takes no arguments".into());
            }
            Ok(CliCommand::Filaments)
        }
        "spin" => {
            let mut port = None;
            while let Some(token) = args.next() {
                if token != "--port" && token != "-p" {
                    return Err(format!("unknown argument {token}"));
                }
                if port.is_some() {
                    return Err("pass --port once".into());
                }
                let value = args.next().ok_or("usage: parcai spin [--port N]")?;
                port = Some(
                    value
                        .parse::<u16>()
                        .map_err(|_| format!("port must be a number, got {value}"))?,
                );
            }
            Ok(CliCommand::Spin { port })
        }
        "stop" => {
            if args.next().is_some() {
                return Err("parcai stop takes no arguments".into());
            }
            Ok(CliCommand::Stop)
        }
        "trace" => {
            let filament_id = args
                .next()
                .ok_or("usage: parcai trace <filament_id>")?
                .to_string();
            if args.next().is_some() {
                return Err("parcai trace takes one filament id".into());
            }
            Ok(CliCommand::Trace { filament_id })
        }
        "unwind" => parse_unwind(&mut args),
        "sever" => {
            let filament_id = args
                .next()
                .ok_or("usage: parcai sever <filament_id>")?
                .to_string();
            if args.next().is_some() {
                return Err("parcai sever takes one filament id".into());
            }
            Ok(CliCommand::Sever { filament_id })
        }
        other => Err(format!("unknown command {other}")),
    }
}

/// The line shown before `parcai sever` stops tool calls.
pub fn sever_preview(filament_id: &str) -> String {
    format!(
        "Stop accepting tool calls for {filament_id}. Steps stay as they are. Enter 'y' to continue or 'n' to abort:"
    )
}

/// `y` continues an unwind. Any other line aborts.
pub fn confirmed(answer: &str) -> bool {
    answer.trim().eq_ignore_ascii_case("y")
}

fn parse_unwind<'a>(
    args: &mut std::iter::Peekable<impl Iterator<Item = &'a str>>,
) -> Result<CliCommand, String> {
    let filament_id = args
        .next()
        .ok_or("usage: parcai unwind <filament_id> [step] [--force-all]")?
        .to_string();
    let mut keep_step = None;
    let mut force_all = false;
    for token in args.by_ref() {
        if token == "--force-all" {
            if force_all {
                return Err("pass --force-all once".into());
            }
            force_all = true;
            continue;
        }
        if token.starts_with("--") {
            return Err(format!("unknown flag {token}"));
        }
        if keep_step.is_some() {
            return Err(format!("unexpected argument {token}"));
        }
        let step: u64 = token
            .parse()
            .map_err(|_| format!("step must be a number, got {token}"))?;
        if step == 0 {
            return Err("step ids start at 1".into());
        }
        keep_step = Some(step);
    }
    Ok(CliCommand::Unwind {
        filament_id,
        keep_step,
        pivots: if force_all {
            PivotPass::ForceAll
        } else {
            PivotPass::Halt
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(text: &str) -> Vec<String> {
        text.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn unwind_keeps_the_named_step_and_rejects_zero() {
        // The operator names the step that stays. Step 0 is not a step.
        let command = parse_cli(&args("unwind run-1 2")).unwrap();
        assert_eq!(
            command,
            CliCommand::Unwind {
                filament_id: "run-1".into(),
                keep_step: Some(2),
                pivots: PivotPass::Halt,
            }
        );
        assert!(parse_cli(&args("unwind run-1 0"))
            .unwrap_err()
            .contains("start at 1"));
    }

    #[test]
    fn spin_takes_an_optional_port_and_stop_takes_nothing() {
        // `parcai spin` runs in the foreground and listens; `parcai stop` ends
        // it. Setup: the command and flag spellings the owner chose. Success:
        // --port and -p set the port, no flag leaves it to PARCAI_PORT, and the
        // old names `serve`, `up`, and `down` are gone.
        assert_eq!(
            parse_cli(&args("spin --port 9000")),
            Ok(CliCommand::Spin { port: Some(9000) })
        );
        assert_eq!(
            parse_cli(&args("spin -p 8081")),
            Ok(CliCommand::Spin { port: Some(8081) })
        );
        assert_eq!(
            parse_cli(&args("spin")),
            Ok(CliCommand::Spin { port: None })
        );
        assert!(parse_cli(&args("spin --port nine")).is_err());
        assert_eq!(parse_cli(&args("stop")), Ok(CliCommand::Stop));
        for old in ["serve", "up", "down"] {
            assert!(parse_cli(&args(old)).is_err());
        }
    }

    #[test]
    fn force_all_without_a_step_undoes_the_filament() {
        // --force-all with no step undoes every compensatable step. A bare
        // filament still stops at the first Pivot. --bypass-pivots is not a command.
        let all = parse_cli(&args("unwind run-1 1 --force-all")).unwrap();
        assert!(matches!(
            all,
            CliCommand::Unwind {
                keep_step: Some(1),
                pivots: PivotPass::ForceAll,
                ..
            }
        ));
        let open = parse_cli(&args("unwind run-1")).unwrap();
        assert!(matches!(
            open,
            CliCommand::Unwind {
                keep_step: None,
                pivots: PivotPass::Halt,
                ..
            }
        ));
        let whole = parse_cli(&args("unwind run-1 --force-all")).unwrap();
        assert!(matches!(
            whole,
            CliCommand::Unwind {
                keep_step: None,
                pivots: PivotPass::ForceAll,
                ..
            }
        ));
        assert!(parse_cli(&args("unwind run-1 1 --bypass-pivots 4,6")).is_err());
    }

    #[test]
    fn only_y_confirms_an_unwind() {
        // The preview waits for one line. y proceeds. n and a blank line abort.
        assert!(confirmed("y"));
        assert!(confirmed("Y\n"));
        assert!(!confirmed("n"));
        assert!(!confirmed(""));
    }
}
