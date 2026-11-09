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
    /// Stop a running unwind after the step in flight.
    AbortUnwind {
        filament_id: String,
    },
    Sever {
        filament_id: String,
    },
    /// Print the overview, or one command's page. Needs no `PARCAI_DB`.
    Help {
        topic: Option<String>,
    },
}

/// Every command `parcai help <command>` has a page for.
/// `fila` is the short alias for `filaments`.
pub const COMMANDS: [&str; 8] = [
    "spin",
    "stop",
    "filaments",
    "fila",
    "trace",
    "unwind",
    "sever",
    "help",
];

/// Parse `parcai` arguments, not including the program name.
pub fn parse_cli(args: &[String]) -> Result<CliCommand, String> {
    parse_command(args).map_err(|error| format!("{error}\nRun `parcai help` for usage."))
}

fn parse_command(args: &[String]) -> Result<CliCommand, String> {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    match words.as_slice() {
        [] | ["help"] | ["--help"] | ["-h"] => return Ok(CliCommand::Help { topic: None }),
        ["help", topic] => {
            if !COMMANDS.contains(topic) {
                return Err(format!("no help for {topic}"));
            }
            return Ok(CliCommand::Help {
                topic: Some(topic.to_string()),
            });
        }
        ["help", ..] => return Err("parcai help takes at most one command".into()),
        [command, rest @ ..]
            if COMMANDS.contains(command)
                && rest.iter().any(|word| matches!(*word, "--help" | "-h")) =>
        {
            return Ok(CliCommand::Help {
                topic: Some(command.to_string()),
            })
        }
        _ => {}
    }
    let mut args = words.into_iter().peekable();
    let command = args.next().ok_or("no command")?;
    match command {
        "filaments" | "fila" => {
            if args.next().is_some() {
                return Err(format!("parcai {command} takes no arguments"));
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

/// The text `parcai help` prints. `None` is the overview.
pub fn help_text(topic: Option<&str>) -> Result<String, String> {
    let page = match topic {
        None => OVERVIEW,
        Some("spin") => SPIN,
        Some("stop") => STOP,
        Some("filaments" | "fila") => FILAMENTS,
        Some("trace") => TRACE,
        Some("unwind") => UNWIND,
        Some("sever") => SEVER,
        Some("help") => HELP,
        Some(other) => return Err(format!("no help for {other}\nRun `parcai help` for usage.")),
    };
    Ok(page.to_string())
}

const OVERVIEW: &str = "\
parcai: operator commands for the Parcai runtime.

Usage: parcai <command> [arguments]

Commands:
  spin [--port N]                            Run the MCP proxy in the foreground.
  stop                                       Ask the running proxy to finish its calls and exit.
  filaments                                  List filaments and their undo counts (alias: fila).
  trace <filament_id>                        List every step of one filament.
  unwind <filament_id> [step] [--force-all]  Undo the steps after <step>, newest first.
  unwind <filament_id> --abort               Stop a running unwind after the current step.
  sever <filament_id>                        Refuse further tool calls. Undoes nothing.
  help [command]                             Show this list, or one command's page.

Environment:
  PARCAI_DB           Path to the step log. Required by every command except help.
  PARCAI_PORT         Port for spin when --port is not given. Default 8080.
  PARCAI_IDLE_SECS    Seconds with no call before an unlabeled harness gets a new filament. Default 60.
  PARCAI_DOWNSTREAMS  Upstream MCP server commands, separated by \";;\". Default: mcp-server beside parcai.

Examples:
  PARCAI_DB=./parcai.db parcai spin --port 9000
  parcai trace <filament_id>
  parcai unwind <filament_id> 3

Run `parcai help <command>` for details.
";

const SPIN: &str = "\
Usage: parcai spin [--port N | -p N]

Runs the Parcai MCP proxy on 127.0.0.1 in the foreground. Point the harness at
http://127.0.0.1:<port>/mcp. Every tool call is recorded in PARCAI_DB before it
is forwarded upstream.

  --port N, -p N  Port to listen on. Without it: PARCAI_PORT, then 8080.

Ctrl-C finishes calls in flight, then exits. A second Ctrl-C exits at once.

Example:
  PARCAI_DB=./parcai.db parcai spin --port 9000
";

const STOP: &str = "\
Usage: parcai stop

Asks the running `parcai spin` for this PARCAI_DB to finish calls in flight and
exit. Takes no arguments.
";

const FILAMENTS: &str = "\
Usage: parcai filaments
       parcai fila

Lists every filament in PARCAI_DB: id, created, last active, resolved, undone
(compensated), and Pivot (irreversible) counts. Takes no arguments. `fila` is a
short alias for `filaments`.
";

const TRACE: &str = "\
Usage: parcai trace <filament_id>

Lists every step of one filament: step number, status, operation, resource.
Step numbers start at 1 and are the numbers `parcai unwind` takes.

Example:
  parcai trace <filament_id>
";

const UNWIND: &str = "\
Usage: parcai unwind <filament_id> [step] [--force-all]

Undoes committed steps newest first. Step <step> and every older step are kept;
only newer steps are undone. Before anything is sent, parcai prints the steps it
will undo and waits for `y`.

A Pivot is a step with no undo. The walk stops at the first Pivot it reaches,
and that Pivot and every older step are kept.

  [step]       Last step to keep. Without it, parcai undoes from the newest
               step back to the newest Pivot.
  --force-all  Do not stop at Pivots. Every step that has an undo is undone;
               Pivots are left as they are.
  --abort      Stop an unwind that is running. The undo in flight finishes
               and is recorded; no further step is undone. Takes no step or
               other flag. If the filament says UNWINDING but no walk is
               running (it failed or its process died), it is reset to IDLE.

Examples:
  parcai unwind <filament_id> 3              Keep steps 1-3, undo the rest.
  parcai unwind <filament_id> 3 --force-all  Same, passing every Pivot.
  parcai unwind <filament_id> --force-all    Undo every step that has an undo.
  parcai unwind <filament_id> --abort        Stop the unwind after the current step.
";

const SEVER: &str = "\
Usage: parcai sever <filament_id>

Stops the runtime accepting tool calls for this filament. It does not undo any
step: everything already done stays done. Use `parcai unwind` to undo. Asks for
`y` first.

Example:
  parcai sever <filament_id>
";

const HELP: &str = "\
Usage: parcai help [command]

Without a command, lists every command. With one, shows that command's page.
`parcai`, `parcai --help`, and `parcai <command> --help` do the same.
";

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
    let rest: Vec<&str> = args.collect();
    if rest.contains(&"--abort") {
        if rest != ["--abort"] {
            return Err(
                "--abort takes only a filament id: parcai unwind <filament_id> --abort".into(),
            );
        }
        return Ok(CliCommand::AbortUnwind { filament_id });
    }
    let mut keep_step = None;
    let mut force_all = false;
    for token in rest {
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
    fn help_is_reachable_from_every_spelling() {
        // Doc §2.12 and the `parcai help` backlog item. Setup: the spellings an
        // operator might try. Success: no arguments, `help`, `--help`, and `-h`
        // all ask for the overview; `help unwind` and `unwind --help` ask for
        // that command's detail; help on a command that does not exist fails.
        for spelling in ["", "help", "--help", "-h"] {
            assert_eq!(
                parse_cli(&args(spelling)),
                Ok(CliCommand::Help { topic: None }),
                "{spelling:?}"
            );
        }
        for spelling in ["help unwind", "unwind --help", "unwind -h"] {
            assert_eq!(
                parse_cli(&args(spelling)),
                Ok(CliCommand::Help {
                    topic: Some("unwind".into())
                }),
                "{spelling:?}"
            );
        }
        assert!(parse_cli(&args("help wind")).is_err());
    }

    #[test]
    fn help_names_every_command_and_the_unwind_rules() {
        // Doc §2.12: "Lists the different commands and their arguments, along
        // with what they do." Setup: the overview and the unwind and sever
        // pages. Success: the overview names every command and environment
        // variable; unwind says what it keeps, that it stops at a Pivot, and
        // --force-all; sever says it does not undo anything.
        let overview = help_text(None).unwrap();
        for word in [
            "spin",
            "stop",
            "fila",
            "trace",
            "unwind",
            "sever",
            "help",
            "PARCAI_DB",
            "PARCAI_PORT",
            "PARCAI_IDLE_SECS",
            "PARCAI_DOWNSTREAMS",
        ] {
            assert!(overview.contains(word), "overview is missing {word}");
        }
        let unwind = help_text(Some("unwind")).unwrap();
        assert!(unwind.contains("--force-all"));
        assert!(unwind.contains("Pivot"));
        assert!(unwind.contains("kept"));
        assert!(!unwind.contains("--bypass-pivots"));
        let sever = help_text(Some("sever")).unwrap();
        assert!(sever.contains("does not undo"));
        for command in COMMANDS {
            assert!(help_text(Some(command)).is_ok(), "no page for {command}");
        }
    }

    #[test]
    fn a_wrong_command_points_to_help() {
        // Backlog item: an unknown command or a wrong argument prints the error
        // plus a pointer to `parcai help`. Success: both errors name it.
        for spelling in ["wind run-1", "unwind run-1 --keep 2", "trace"] {
            let error = parse_cli(&args(spelling)).unwrap_err();
            assert!(error.contains("parcai help"), "{spelling:?}: {error}");
        }
    }

    #[test]
    fn filaments_is_the_main_name_and_fila_is_its_alias() {
        // Owner 2026-11-08: `parcai filaments` is the main name, `parcai fila`
        // stays as a short alias. Setup: both spellings, their help pages, and
        // the overview. Success: both list filaments, `help fila` opens the
        // filaments page, and the overview lists `filaments` and names the alias.
        assert_eq!(parse_cli(&args("filaments")), Ok(CliCommand::Filaments));
        assert_eq!(parse_cli(&args("fila")), Ok(CliCommand::Filaments));
        assert!(parse_cli(&args("filaments extra")).is_err());
        assert_eq!(
            help_text(Some("fila")).unwrap(),
            help_text(Some("filaments")).unwrap()
        );
        assert!(help_text(Some("filaments"))
            .unwrap()
            .starts_with("Usage: parcai filaments"));
        let overview = help_text(None).unwrap();
        assert!(overview.contains("\n  filaments "));
        assert!(overview.contains("alias: fila"));
        assert_eq!(
            parse_cli(&args("fila --help")),
            Ok(CliCommand::Help {
                topic: Some("fila".into())
            })
        );
    }

    #[test]
    fn unwind_abort_takes_only_a_filament_id() {
        // Owner 2026-11-08: `parcai unwind <filament_id> --abort` stops a walk
        // that is running. Setup: the bare form and forms that mix it with a
        // step or --force-all. Success: the bare form parses to AbortUnwind;
        // the mixed forms are errors; the unwind help page explains --abort.
        assert_eq!(
            parse_cli(&args("unwind run-1 --abort")),
            Ok(CliCommand::AbortUnwind {
                filament_id: "run-1".into()
            })
        );
        for mixed in [
            "unwind run-1 3 --abort",
            "unwind run-1 --abort --force-all",
            "unwind run-1 --abort --abort",
        ] {
            assert!(parse_cli(&args(mixed)).is_err(), "{mixed:?}");
        }
        assert!(help_text(Some("unwind")).unwrap().contains("--abort"));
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
