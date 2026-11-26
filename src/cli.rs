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
    /// Ask the running `parcai spin` to start a new filament for calls without a header.
    Cast,
    Trace {
        filament_id: String,
        /// Print the live unwind lines until the walk finishes.
        follow: bool,
    },
    Unwind {
        filament_id: String,
        /// Last step to keep. `None` unwinds from the newest step back to the
        /// first Pivot. Steps after a named step are unwound.
        keep_step: Option<u64>,
        pivots: PivotPass,
        /// Return once the walk has started. The walk keeps running in `parcai spin`.
        detach: bool,
    },
    /// Stop a running unwind after the step in flight.
    AbortUnwind {
        filament_id: String,
    },
    Sever {
        filament_id: String,
        /// Leave the call in flight Unknown instead of waiting for it to finish.
        now: bool,
    },
    /// Mark one Unknown (PENDING) step COMMITTED or FAILED. A settled step is rejected.
    Resolve {
        filament_id: String,
        step: u64,
        outcome: ResolveOutcome,
    },
    /// Print the overview, or one command's page. Needs no `PARCAI_DB`.
    Help {
        topic: Option<String>,
    },
    /// Stdio MCP server for undo tools an official server does not have.
    /// Needs no `PARCAI_DB`.
    Tools,
}

/// What the operator concluded after checking an Unknown step by hand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveOutcome {
    Committed,
    Failed,
}

/// Every command `parcai help <command>` has a page for.
/// `fila` is the short alias for `filaments`.
pub const COMMANDS: [&str; 11] = [
    "spin",
    "stop",
    "cast",
    "filaments",
    "fila",
    "trace",
    "unwind",
    "sever",
    "resolve",
    "tools",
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
        "cast" => {
            if args.next().is_some() {
                return Err("parcai cast takes no arguments".into());
            }
            Ok(CliCommand::Cast)
        }
        "trace" => {
            let mut filament_id = None;
            let mut follow = false;
            for token in args.by_ref() {
                if token == "--follow" {
                    if follow {
                        return Err("pass --follow once".into());
                    }
                    follow = true;
                    continue;
                }
                if filament_id.is_some() {
                    return Err(format!("unexpected argument {token}"));
                }
                filament_id = Some(token.to_string());
            }
            let filament_id = filament_id.ok_or("usage: parcai trace <filament_id> [--follow]")?;
            Ok(CliCommand::Trace {
                filament_id,
                follow,
            })
        }
        "unwind" => parse_unwind(&mut args),
        "sever" => parse_sever(&mut args),
        "resolve" => parse_resolve(&mut args),
        "tools" => {
            if args.next().is_some() {
                return Err("parcai tools takes no arguments".into());
            }
            Ok(CliCommand::Tools)
        }
        other => Err(format!("unknown command {other}")),
    }
}

/// The line shown before `parcai sever` stops tool calls.
pub fn sever_preview(filament_id: &str, now: bool) -> String {
    if now {
        format!(
            "Stop accepting tool calls for {filament_id} now. The call in flight stays Unknown until you resolve it. Enter 'y' to continue or 'n' to abort:"
        )
    } else {
        format!(
            "Stop accepting tool calls for {filament_id}. The call in flight is left to finish. Enter 'y' to continue or 'n' to abort:"
        )
    }
}

/// One line per row. Each column is as wide as its widest cell, including the
/// header, and two spaces separate columns. A short header stays above a long
/// value, and a blank cell keeps the columns after it in place.
pub fn format_columns(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers
        .iter()
        .map(|header| header.chars().count())
        .collect();
    for row in rows {
        for (index, cell) in row.iter().enumerate() {
            if let Some(width) = widths.get_mut(index) {
                *width = (*width).max(cell.chars().count());
            }
        }
    }
    let mut out = String::new();
    write_column_row(
        &mut out,
        &headers
            .iter()
            .map(|header| (*header).to_string())
            .collect::<Vec<_>>(),
        &widths,
    );
    for row in rows {
        write_column_row(&mut out, row, &widths);
    }
    out
}

fn write_column_row(out: &mut String, cells: &[String], widths: &[usize]) {
    for (index, cell) in cells.iter().enumerate() {
        if index > 0 {
            out.push_str("  ");
        }
        out.push_str(cell);
        if index + 1 != cells.len() {
            let width = widths.get(index).copied().unwrap_or(0);
            let pad = width.saturating_sub(cell.chars().count());
            for _ in 0..pad {
                out.push(' ');
            }
        }
    }
    out.push('\n');
}

/// The line `sever --now` prints after the latch. Every id is a PENDING step.
pub fn unknown_steps_line(steps: &[u64]) -> String {
    if steps.is_empty() {
        return "No step was left Unknown.".into();
    }
    let ids = steps
        .iter()
        .map(|step| format!("step {step}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "Left Unknown: {ids}. Check by hand, then `parcai resolve <filament_id> <step> --committed` or `--failed`."
    )
}

fn parse_sever<'a>(
    args: &mut std::iter::Peekable<impl Iterator<Item = &'a str>>,
) -> Result<CliCommand, String> {
    let mut filament_id = None;
    let mut now = false;
    for token in args {
        match token {
            "--now" => {
                if now {
                    return Err("pass --now once".into());
                }
                now = true;
            }
            "--force" => {
                return Err(
                    "sever does not kill a process; use --now to leave the call in flight Unknown"
                        .into(),
                );
            }
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}")),
            _ => {
                if filament_id.is_some() {
                    return Err("parcai sever takes one filament id".into());
                }
                filament_id = Some(token.to_string());
            }
        }
    }
    let filament_id = filament_id.ok_or("usage: parcai sever <filament_id> [--now]")?;
    Ok(CliCommand::Sever { filament_id, now })
}

fn parse_resolve<'a>(
    args: &mut std::iter::Peekable<impl Iterator<Item = &'a str>>,
) -> Result<CliCommand, String> {
    let filament_id = args
        .next()
        .ok_or("usage: parcai resolve <filament_id> <step> (--committed | --failed)")?
        .to_string();
    let step_text = args
        .next()
        .ok_or("usage: parcai resolve <filament_id> <step> (--committed | --failed)")?;
    let step: u64 = step_text
        .parse()
        .map_err(|_| format!("step must be a number, got {step_text}"))?;
    if step == 0 {
        return Err("step ids start at 1".into());
    }
    let mut outcome = None;
    for token in args {
        let next = match token {
            "--committed" => ResolveOutcome::Committed,
            "--failed" => ResolveOutcome::Failed,
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}")),
            other => return Err(format!("unexpected argument {other}")),
        };
        if outcome.is_some() {
            return Err("pass --committed or --failed, not both".into());
        }
        outcome = Some(next);
    }
    let outcome = outcome.ok_or("pass --committed or --failed")?;
    Ok(CliCommand::Resolve {
        filament_id,
        step,
        outcome,
    })
}

/// The text `parcai help` prints. `None` is the overview.
pub fn help_text(topic: Option<&str>) -> Result<String, String> {
    let page = match topic {
        None => OVERVIEW,
        Some("spin") => SPIN,
        Some("stop") => STOP,
        Some("cast") => CAST,
        Some("filaments" | "fila") => FILAMENTS,
        Some("trace") => TRACE,
        Some("unwind") => UNWIND,
        Some("sever") => SEVER,
        Some("resolve") => RESOLVE,
        Some("tools") => TOOLS,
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
  cast                                       Start a new filament for calls without X-Parcai-Filament.
  filaments                                  List filaments and their undo counts (alias: fila).
  trace <filament_id> [--follow]             List every step of one filament. --follow shows a live unwind.
  unwind <filament_id> <step> [--force] [--detach]  Undo the steps after <step>, newest first.
  unwind <filament_id> --all [--force] [--detach]   Undo the whole filament, newest first.
  unwind <filament_id> --force-all [--detach]       Same as --all --force: pass every Pivot.
  unwind <filament_id> --abort               Stop a running unwind after the current step.
  sever <filament_id> [--now]               Refuse further tool calls. Undoes nothing.
  resolve <filament_id> <step> --committed   Mark an Unknown step COMMITTED. --failed marks it FAILED.
  tools                                      Stdio MCP server for undo tools an official server lacks.
  help [command]                             Show this list, or one command's page.

Environment:
  PARCAI_DB           Path to the step log. Required by every command except help and tools.
  PARCAI_PORT         Port for spin when --port is not given. Default 8080.
  PARCAI_UPSTREAMS    Upstream MCP servers, separated by \";;\": a command to start, or an https URL
                      with bearer_env=NAME or header_env=NAME naming the variable that holds its key,
                      or bearer_keychain=NAME or header_keychain=NAME for OS keychain entry parcai/NAME.

Examples:
  PARCAI_DB=./parcai.db parcai spin --port 9000
  parcai trace <filament_id>
  parcai unwind <filament_id> 3
  parcai unwind <filament_id> --all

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

const CAST: &str = "\
Usage: parcai cast

Tool calls without an X-Parcai-Filament header all go to one filament until
you run this. `parcai cast` asks the running `parcai spin` to start a new one,
prints its id, and sends every later call without the header to it. Run it
before each new agent run you want to undo on its own. Takes no arguments.

A severed filament stays severed: after `parcai sever` on it, cast is refused
until `parcai spin` restarts.
";

const FILAMENTS: &str = "\
Usage: parcai filaments
       parcai fila

Lists every filament in PARCAI_DB: id, state, the latest unwind result, created,
last active, resolved, unwound (compensated), and Pivot (irreversible) counts.
Takes no arguments. `fila` is a short alias for `filaments`. A filament that is
`UNWINDING` is in the middle of an undo. After the walk, the result says
`unwound` when nothing is left to undo, or `aborted`, or `halted at step N`.
While a saved undo has not run, that column is blank.
";

const TRACE: &str = "\
Usage: parcai trace <filament_id> [--follow]

Lists every step of one filament: step number, status, operation, resource.
Step numbers start at 1 and are the numbers `parcai unwind` takes. A step whose
undo has run says Unwound. A step whose undo is saved and waiting stays
Committed.

  --follow   Re-enter a live unwind. Prints each step line as it happens, then
             exits when the walk finishes. If the walk already finished, prints
             the lines it saved and exits.

Example:
  parcai trace <filament_id>
  parcai trace <filament_id> --follow
";

const UNWIND: &str = "\
Usage: parcai unwind <filament_id> <step> [--force] [--detach]
       parcai unwind <filament_id> --all [--force] [--detach]
       parcai unwind <filament_id> --force-all [--detach]
       parcai unwind <filament_id> --abort

Undoes committed steps newest first. Name the last step to keep, or pass --all
for the whole filament; one of the two is required. Before anything is sent,
parcai prints the steps it will undo and waits for `y`. The walk then runs
inside `parcai spin`. This command waits until it finishes. Ctrl-C aborts it
(the undo in flight finishes first). Type `d` and press Enter to leave it
running. `--detach` returns as soon as the walk has started; stop that walk
with `--abort`.

A Pivot is a step with no undo; it is never undone. The walk stops at the first
Pivot it meets after undoing at least one step. Pivots it meets before that are
left in place, and the preview names them. So running the same command again
continues past the Pivot it last stopped at, one Pivot at a time.

  <step>       Last step to keep. It and every older step are kept; only
               newer steps are undone.
  --all        Undo the whole filament.
  --force      Do not stop at Pivots: undo every step in range that has an
               undo, and leave each Pivot as it is.
  --force-all  The same as --all --force.
  --detach     Return as soon as the walk has started. It keeps running.
  --abort      Stop an unwind that is running. The undo in flight finishes
               and is recorded; no further step is undone. Takes no step or
               other flag. If the filament says UNWINDING but no walk is
               running (it failed or its process died), it is reset to IDLE.

Examples:
  parcai unwind <filament_id> 3            Keep steps 1-3, undo newer, stop at a Pivot.
  parcai unwind <filament_id> 3 --force    Keep steps 1-3, undo newer, pass Pivots.
  parcai unwind <filament_id> --all        Undo the whole filament, stop at a Pivot.
  parcai unwind <filament_id> --force-all  Undo the whole filament, pass Pivots.
  parcai unwind <filament_id> --abort      Stop the unwind after the current step.
";

const SEVER: &str = "\
Usage: parcai sever <filament_id> [--now]

Stops the runtime accepting tool calls for this filament. It does not undo any
step: everything already done stays done. Use `parcai unwind` to undo. Asks for
`y` first.

Without --now, the call already in flight is left to finish. --now does not
kill a process. It marks each in-flight step UNKNOWN and prints those step
ids. Check each one by hand, then `parcai resolve`.

Example:
  parcai sever <filament_id>
  parcai sever <filament_id> --now
";

const RESOLVE: &str = "\
Usage: parcai resolve <filament_id> <step> (--committed | --failed)

Marks one UNKNOWN step COMMITTED or FAILED after you have checked it by
hand. A step that is still PENDING, or already COMMITTED, FAILED, or BLOCKED,
is rejected. Asks for `y` first.

Example:
  parcai resolve <filament_id> 4 --committed
  parcai resolve <filament_id> 4 --failed
";

const TOOLS: &str = "\
Usage: parcai tools

MCP server on stdin and stdout for the undo tools an official MCP server does
not have. `parcai spin` starts it when PARCAI_UPSTREAMS names this command.
Slack edit and delete call Slack's Web API. GitHub branch delete calls
GitHub's REST API. The official Slack and GitHub servers stay separate
upstreams.

  PARCAI_SLACK_TOKEN   Bearer token for chat.update, chat.delete, and the
                       thread-reply fallback. Not the variable named on the
                       official Slack upstream.
  PARCAI_SLACK_API     Slack Web API base. Default https://slack.com/api.
  PARCAI_GITHUB_TOKEN  Bearer token for deleting a branch. Not the variable
                       named on the official GitHub upstream.
  PARCAI_GITHUB_API    GitHub API base. Default https://api.github.com.

Example:
  PARCAI_SLACK_TOKEN=xoxp-... PARCAI_GITHUB_TOKEN=github_pat_... parcai tools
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
        .ok_or("usage: parcai unwind <filament_id> (<step> | --all) [--force]")?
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
    let mut all = false;
    let mut force = false;
    let mut force_all = false;
    let mut detach = false;
    for token in rest {
        let seen = match token {
            "--all" => std::mem::replace(&mut all, true),
            "--force" => std::mem::replace(&mut force, true),
            "--force-all" => std::mem::replace(&mut force_all, true),
            "--detach" => std::mem::replace(&mut detach, true),
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}")),
            _ => {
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
                false
            }
        };
        if seen {
            return Err(format!("pass {token} once"));
        }
    }
    if force_all {
        if keep_step.is_some() {
            return Err(
                "--force-all undoes the whole filament; to keep a step, use <step> --force".into(),
            );
        }
        if all || force {
            return Err("--force-all already means --all --force".into());
        }
        all = true;
        force = true;
    }
    match (keep_step, all) {
        (Some(_), true) => Err("name a step to keep or pass --all, not both".into()),
        (None, false) => {
            Err("name the last step to keep, or pass --all to unwind the whole filament".into())
        }
        _ => Ok(CliCommand::Unwind {
            filament_id,
            keep_step,
            pivots: if force {
                PivotPass::ForceAll
            } else {
                PivotPass::Halt
            },
            detach,
        }),
    }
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
                detach: false,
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
    fn unwind_names_a_range_and_whether_to_pass_pivots() {
        // ADR-007 as amended 2026-11-08. Setup: every spelling of the unwind
        // range (a step or --all) and the Pivot choice (--force). Success:
        // each valid form parses to its range and Pivot rule; --force-all is
        // --all --force; a bare filament, a step with --all, a step with
        // --force-all, --force with no range, and --bypass-pivots are errors.
        let unwind = |keep_step, pivots| {
            Ok(CliCommand::Unwind {
                filament_id: "run-1".into(),
                keep_step,
                pivots,
                detach: false,
            })
        };
        assert_eq!(
            parse_cli(&args("unwind run-1 3")),
            unwind(Some(3), PivotPass::Halt)
        );
        assert_eq!(
            parse_cli(&args("unwind run-1 --all")),
            unwind(None, PivotPass::Halt)
        );
        assert_eq!(
            parse_cli(&args("unwind run-1 3 --force")),
            unwind(Some(3), PivotPass::ForceAll)
        );
        assert_eq!(
            parse_cli(&args("unwind run-1 --force-all")),
            unwind(None, PivotPass::ForceAll)
        );
        assert_eq!(
            parse_cli(&args("unwind run-1 --all --force")),
            unwind(None, PivotPass::ForceAll)
        );
        assert_eq!(
            parse_cli(&args("unwind run-1 --all --detach")),
            Ok(CliCommand::Unwind {
                filament_id: "run-1".into(),
                keep_step: None,
                pivots: PivotPass::Halt,
                detach: true,
            })
        );
        assert!(parse_cli(&args("unwind run-1 --abort --detach")).is_err());
        let bare = parse_cli(&args("unwind run-1")).unwrap_err();
        assert!(bare.contains("--all"), "{bare}");
        let step_force_all = parse_cli(&args("unwind run-1 3 --force-all")).unwrap_err();
        assert!(step_force_all.contains("--force"), "{step_force_all}");
        for wrong in [
            "unwind run-1 3 --all",
            "unwind run-1 --force",
            "unwind run-1 --all --force-all",
            "unwind run-1 --all --all",
            "unwind run-1 1 --bypass-pivots 4,6",
        ] {
            assert!(parse_cli(&args(wrong)).is_err(), "{wrong:?}");
        }
        let page = help_text(Some("unwind")).unwrap();
        for flag in ["--all", "--force ", "--force-all", "--abort"] {
            assert!(page.contains(flag), "unwind page is missing {flag}");
        }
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
            "PARCAI_UPSTREAMS",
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
    fn sever_now_names_unknown_steps_and_resolve_names_one_outcome() {
        // Owner 2026-11-10: `sever --now` does not kill a process. It leaves the
        // call in flight Unknown and prints those step ids. `resolve` then
        // marks one of them COMMITTED or FAILED. Setup: the new spellings and
        // the ones that would override a settled step or reuse unwind's
        // --force. Success: --now parses, the report line lists every id, and
        // resolve requires exactly one of --committed or --failed.
        assert_eq!(
            parse_cli(&args("sever run-1")),
            Ok(CliCommand::Sever {
                filament_id: "run-1".into(),
                now: false,
            })
        );
        assert_eq!(
            parse_cli(&args("sever run-1 --now")),
            Ok(CliCommand::Sever {
                filament_id: "run-1".into(),
                now: true,
            })
        );
        let force = parse_cli(&args("sever run-1 --force")).unwrap_err();
        assert!(force.contains("--now"), "{force}");
        assert_eq!(
            unknown_steps_line(&[4, 7]),
            "Left Unknown: step 4, step 7. Check by hand, then `parcai resolve <filament_id> <step> --committed` or `--failed`."
        );
        assert_eq!(unknown_steps_line(&[]), "No step was left Unknown.");
        assert_eq!(
            parse_cli(&args("resolve run-1 4 --committed")),
            Ok(CliCommand::Resolve {
                filament_id: "run-1".into(),
                step: 4,
                outcome: ResolveOutcome::Committed,
            })
        );
        assert_eq!(
            parse_cli(&args("resolve run-1 4 --failed")),
            Ok(CliCommand::Resolve {
                filament_id: "run-1".into(),
                step: 4,
                outcome: ResolveOutcome::Failed,
            })
        );
        assert!(parse_cli(&args("resolve run-1 4")).is_err());
        assert!(parse_cli(&args("resolve run-1 4 --committed --failed")).is_err());
        assert!(help_text(Some("sever")).unwrap().contains("--now"));
        assert!(help_text(Some("resolve")).unwrap().contains("already"));
    }

    #[test]
    fn cast_takes_no_arguments_and_has_a_help_page() {
        // Owner 2026-11-13: `parcai cast` starts a new filament for tool calls
        // without X-Parcai-Filament. Setup: the bare command, one with an
        // extra word, and the help pages. Success: the bare form parses, the
        // extra word is an error, and the overview and the cast page explain it.
        assert_eq!(parse_cli(&args("cast")), Ok(CliCommand::Cast));
        assert!(parse_cli(&args("cast now")).is_err());
        assert!(help_text(None).unwrap().contains("\n  cast "));
        let page = help_text(Some("cast")).unwrap();
        assert!(page.starts_with("Usage: parcai cast"));
        assert!(page.contains("X-Parcai-Filament"));
    }

    #[test]
    fn only_y_confirms_an_unwind() {
        // The preview waits for one line. y proceeds. n and a blank line abort.
        assert!(confirmed("y"));
        assert!(confirmed("Y\n"));
        assert!(!confirmed("n"));
        assert!(!confirmed(""));
    }

    #[test]
    fn columns_line_up_when_a_value_is_wider_than_its_header() {
        // `parcai filaments` separated columns with tabs, so a UUID pushed
        // state and every later value off the header. Setup: a long id, a
        // blank unwind cell, and a timestamp wider than "created". Success:
        // each value starts in the same column as its header.
        let text = format_columns(
            &["filament_id", "state", "unwind", "created"],
            &[vec![
                "01a1f67b-b7da-75a9-9dea-d91c96b24b0c".into(),
                "IDLE".into(),
                String::new(),
                "1700000000000".into(),
            ]],
        );
        let mut lines = text.lines();
        let header = lines.next().expect(&text);
        let row = lines.next().expect(&text);
        let at = |name: &str| {
            header
                .find(name)
                .unwrap_or_else(|| panic!("{name} missing:\n{text}"))
        };
        assert!(
            row.starts_with("01a1f67b-b7da-75a9-9dea-d91c96b24b0c"),
            "{text}"
        );
        assert!(row[at("state")..].starts_with("IDLE"), "{text}");
        assert!(row[at("unwind")..].starts_with(' '), "{text}");
        assert!(row[at("created")..].starts_with("1700000000000"), "{text}");
    }
}
