//! Chosen unwind and full-filament teardown (ADR-007).
//!
//! The caller names the last runtime step to keep. Every compensatable step
//! after that is dispatched through the same guard, newest first. A Pivot
//! (a committed step with no inverse) stops the walk unless the caller passes
//! every Pivot.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

use serde_json::Value;

use crate::adapter::{
    stamp_idempotency_token, AdapterError, CompensationHandle, DispatchEnvelope, ProbeOutcome,
    ResourceAdapter,
};
use crate::adapters::aws_cli;
use crate::compensation::{resolve_compensation, CompensationLog, IrreversibleCompensation};
use crate::db::{DbError, ParcaiDb, WalkLock};
use crate::dispatch::dispatch;
use crate::hashing::{FilamentId, StepId};

/// Which Pivots an unwind may pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PivotPass {
    /// Stop at the first Pivot. Older steps stay.
    Halt,
    /// Pass every Pivot. No inverse is invented for them.
    ForceAll,
}

/// What to unwind, and where to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnwindRequest {
    /// Steps at or before this id stay. `None` includes every step.
    pub keep_through: Option<StepId>,
    pub pivots: PivotPass,
}

impl UnwindRequest {
    pub fn keep(step: Option<StepId>) -> Self {
        Self {
            keep_through: step,
            pivots: PivotPass::Halt,
        }
    }

    /// Undo every compensatable step in the filament, passing every Pivot.
    pub fn force_all() -> Self {
        Self {
            keep_through: None,
            pivots: PivotPass::ForceAll,
        }
    }
}

/// What the unwind did.
#[derive(Debug, Clone, PartialEq)]
pub struct UnwindReport {
    pub undone: Vec<CompensationHandle>,
    /// The Pivot step that stopped the walk. `None` when the walk finished.
    pub halted_at: Option<u64>,
    /// `parcai unwind --abort` stopped the walk between steps.
    pub aborted: bool,
    /// Why the walk stopped, when the operator has to do something next.
    pub notice: Option<String>,
}

/// The line the operator sees before an unwind, and whether it waits for `y`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnwindPlan {
    pub message: String,
    pub confirm: bool,
    pub request: UnwindRequest,
}

/// Describe the undo set. Nothing is dispatched.
pub fn plan_unwind(
    log: &ParcaiDb,
    filament_id: FilamentId,
    keep_step: Option<u64>,
    pivots: PivotPass,
) -> Result<UnwindPlan, String> {
    let kept = match keep_step {
        Some(step) => {
            let step_id = StepId::new(step).ok_or("step ids start at 1")?;
            let record = log
                .get_step(filament_id, step_id)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("no step {step}"))?;
            Some((step, record.operation))
        }
        None => None,
    };
    let request = UnwindRequest {
        keep_through: kept.as_ref().and_then(|(step, _)| StepId::new(*step)),
        pivots,
    };
    let rows = log
        .unwind_rows(filament_id, request.keep_through)
        .map_err(|error| error.to_string())?;
    refuse_pending(log, filament_id, &request).map_err(|error| match error {
        AdapterError::CompensationNotRecorded { detail } => detail,
        other => format!("{other:?}"),
    })?;
    let actions = classify(rows, &request.pivots);
    let confirm = actions
        .iter()
        .any(|action| matches!(action, Walk::Undo(_) | Walk::Skip(_) | Walk::Probe(_)));
    let message = preview_message(&filament_id.to_string(), kept.as_ref(), &actions, confirm);
    Ok(UnwindPlan {
        message,
        confirm,
        request,
    })
}

/// Undo committed side effects after `request.keep_through`. The filament
/// file says `UNWINDING` before the first inverse and `IDLE` after the last.
/// A walk that fails leaves it `UNWINDING`, and later unwinds are refused.
pub fn unwind_filament<A>(
    adapter: &A,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    request: UnwindRequest,
) -> Result<UnwindReport, AdapterError>
where
    A: ResourceAdapter + ?Sized,
{
    let lock = begin(log, filament_id)?;
    walk(adapter, log, filament_id, request, lock)
}

/// Commit `UNWINDING`, then return while the walk runs on its own thread.
pub fn spawn_unwind<A>(
    adapter: A,
    mut log: ParcaiDb,
    filament_id: FilamentId,
    request: UnwindRequest,
) -> Result<std::thread::JoinHandle<Result<UnwindReport, AdapterError>>, AdapterError>
where
    A: ResourceAdapter + Send + 'static,
{
    let lock = begin(&log, filament_id)?;
    Ok(std::thread::spawn(move || {
        walk(&adapter, &mut log, filament_id, request, lock)
    }))
}

/// Take the walk lock, then commit `UNWINDING`. In that order, a filament
/// that says `UNWINDING` with its lock free has no walk alive.
pub(crate) fn begin(log: &ParcaiDb, filament_id: FilamentId) -> Result<WalkLock, AdapterError> {
    let already = || AdapterError::CompensationNotRecorded {
        detail: format!("filament {filament_id} is already UNWINDING"),
    };
    let lock = log
        .lock_walk(filament_id)
        .map_err(log_error)?
        .ok_or_else(already)?;
    if !log.begin_unwind(filament_id).map_err(log_error)? {
        return Err(already());
    }
    Ok(lock)
}

/// The lock is released when this returns, after the filament file is updated.
/// Every inverse is sent through `adapter`. A step whose id does not match
/// that adapter is rejected.
pub(crate) fn walk<A>(
    adapter: &A,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    request: UnwindRequest,
    lock: WalkLock,
) -> Result<UnwindReport, AdapterError>
where
    A: ResourceAdapter + ?Sized,
{
    walk_each(
        |id| {
            if id == adapter.adapter_id() {
                Ok(adapter)
            } else {
                Err(AdapterError::AdapterMismatch {
                    envelope: id.to_string(),
                    adapter: adapter.adapter_id().to_string(),
                })
            }
        },
        log,
        filament_id,
        request,
        lock,
    )
}

/// Same walk, choosing the adapter for each step by its `adapter_id`.
/// One filament can span any number of upstreams.
pub(crate) fn walk_each<'a, A, F>(
    pick: F,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    request: UnwindRequest,
    _lock: WalkLock,
) -> Result<UnwindReport, AdapterError>
where
    A: ResourceAdapter + ?Sized + 'a,
    F: Fn(&str) -> Result<&'a A, AdapterError>,
{
    if let Err(error) = refuse_pending(log, filament_id, &request) {
        // Nothing was undone. Put the filament back to IDLE so the operator
        // can sever --now and try the unwind again.
        let _ = log.finish_unwind(filament_id);
        return Err(error);
    }
    let result = walk_steps(&pick, log, filament_id, request);
    if result.is_err() {
        let _ = log.abandon_walk(filament_id);
    }
    result
}

fn walk_steps<'a, A, F>(
    pick: &F,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    request: UnwindRequest,
) -> Result<UnwindReport, AdapterError>
where
    A: ResourceAdapter + ?Sized + 'a,
    F: Fn(&str) -> Result<&'a A, AdapterError>,
{
    let rows = log
        .unwind_rows(filament_id, request.keep_through)
        .map_err(log_error)?;
    let progress = log.database_path().map(|database| {
        let path = unwind_progress_path(database, filament_id);
        let _ = std::fs::remove_file(&path);
        path
    });
    let mut undone = Vec::new();
    let mut halted_at = None;
    let mut aborted = false;
    let mut notice = None;
    for action in classify(rows, &request.pivots) {
        if log.abort_requested(filament_id).map_err(log_error)? {
            aborted = true;
            break;
        }
        match action {
            Walk::Halt(row) => {
                say(
                    progress.as_deref(),
                    &format!(
                        "step {}  halt   Pivot  no undo   {}",
                        row.step_id,
                        place(&row)
                    ),
                );
                halted_at = Some(row.step_id);
                break;
            }
            Walk::Probe(row) => {
                let started = Instant::now();
                say(
                    progress.as_deref(),
                    &format!(
                        "step {}  probe  {}   {}",
                        row.step_id,
                        row.operation,
                        place(&row)
                    ),
                );
                match probe_unknown(pick, log, filament_id, &row)? {
                    ProbeSettlement::Continue => {
                        say(
                            progress.as_deref(),
                            &format!(
                                "step {}  ok     {}ms  not applied",
                                row.step_id,
                                started.elapsed().as_millis()
                            ),
                        );
                    }
                    ProbeSettlement::Undo(handle) => {
                        undo_one(
                            pick,
                            log,
                            filament_id,
                            progress.as_deref(),
                            &mut undone,
                            &row,
                            handle,
                        )?;
                    }
                    ProbeSettlement::Halt {
                        step_id,
                        notice: why,
                    } => {
                        say(
                            progress.as_deref(),
                            &format!(
                                "step {step_id}  halted {}ms\n        Cannot tell whether this step landed. parcai resolve {filament_id} {step_id} --committed, or --failed.",
                                started.elapsed().as_millis()
                            ),
                        );
                        halted_at = Some(step_id);
                        notice = Some(why);
                        break;
                    }
                }
            }
            Walk::Skip(row) => {
                say(
                    progress.as_deref(),
                    &format!(
                        "step {}  skip   {}   {}",
                        row.step_id,
                        row.operation,
                        place(&row)
                    ),
                );
                log.mark_bypassed(&row.action_token).map_err(log_error)?;
                say(
                    progress.as_deref(),
                    &format!("step {}  skipped", row.step_id),
                );
            }
            Walk::Undo(row) => {
                let Some(handle) = row.handle.clone() else {
                    continue;
                };
                say(
                    progress.as_deref(),
                    &format!(
                        "step {}  undo   {} -> {}   {}",
                        row.step_id,
                        row.operation,
                        inverse_name(&handle),
                        handle.resource_ref
                    ),
                );
                undo_one(
                    pick,
                    log,
                    filament_id,
                    progress.as_deref(),
                    &mut undone,
                    &row,
                    handle,
                )?;
            }
        }
    }
    log.finish_unwind(filament_id).map_err(log_error)?;
    Ok(UnwindReport {
        undone,
        halted_at,
        aborted,
        notice,
    })
}

/// Live unwind lines, beside the step log. `trace --follow` reads this file.
pub fn unwind_progress_path(database: &Path, filament_id: FilamentId) -> PathBuf {
    database
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!("unwind-{filament_id}.log"))
}

/// One phrase for `parcai filaments` after a walk, or while it is running.
pub fn unwind_outcome(state: &str, report: Option<&str>) -> String {
    if state == "UNWINDING" {
        return "UNWINDING".into();
    }
    let Some(report) = report else {
        return state.to_string();
    };
    let Ok(value) = serde_json::from_str::<Value>(report) else {
        return state.to_string();
    };
    if value.get("aborted").and_then(Value::as_bool) == Some(true) {
        return format!("{state}  aborted");
    }
    if let Some(step) = value.get("halted_at").and_then(Value::as_u64) {
        let notice = value.get("notice").and_then(Value::as_str).unwrap_or("");
        if notice.contains("resolve") {
            return format!("{state}  halted at step {step} (unknown)");
        }
        return format!("{state}  halted at step {step} (Pivot, no undo)");
    }
    if value.get("ok").and_then(Value::as_bool) == Some(false) {
        return format!("{state}  unwind failed");
    }
    format!("{state}  undone")
}

fn undo_one<'a, A, F>(
    pick: &F,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    progress: Option<&Path>,
    undone: &mut Vec<CompensationHandle>,
    row: &crate::db::UnwindRow,
    handle: CompensationHandle,
) -> Result<(), AdapterError>
where
    A: ResourceAdapter + ?Sized + 'a,
    F: Fn(&str) -> Result<&'a A, AdapterError>,
{
    let started = Instant::now();
    let adapter = pick(&handle.adapter_id)?;
    let envelope = DispatchEnvelope::new(
        handle.adapter_id.clone(),
        handle.inverse_operation.clone(),
        handle.resource_ref.clone(),
        handle.payload.clone(),
    );
    let dispatched = match dispatch(
        adapter,
        log,
        envelope,
        handle.idempotency_token.clone(),
        None,
    ) {
        Ok(dispatched) => dispatched,
        Err(error) => {
            say_failed_undo(
                progress,
                row.step_id,
                started.elapsed().as_millis(),
                filament_id,
            );
            return Err(error);
        }
    };
    if let Err(error) = dispatched.output {
        if let Some(notice) = route53_drift_notice(
            row.step_id,
            filament_id,
            &handle.resource_ref,
            &handle.payload,
            &error_detail(&error),
        ) {
            say(progress, &notice);
            return Err(AdapterError::Execution {
                adapter_id: handle.adapter_id.clone(),
                detail: notice,
            });
        }
        say_failed_undo(
            progress,
            row.step_id,
            started.elapsed().as_millis(),
            filament_id,
        );
        return Err(error);
    }
    log.mark_compensated(&handle.handle_id).map_err(log_error)?;
    say(
        progress,
        &format!(
            "step {}  ok     {}ms",
            row.step_id,
            started.elapsed().as_millis()
        ),
    );
    undone.push(handle);
    Ok(())
}

/// The halt text for a Route 53 delete Route 53 refused. Other failures,
/// including a throttle, return `None`.
fn route53_drift_notice(
    step_id: u64,
    filament_id: FilamentId,
    resource: &str,
    payload: &Value,
    detail: &str,
) -> Option<String> {
    if !detail.contains("InvalidChangeBatch") {
        return None;
    }
    let records = aws_cli::deleted_dns_records(payload)?;
    let mut lines = vec![format!(
        "Unwind halted at step {step_id}: State drift detected on resource {resource}. Upstream state diverged from step snapshot."
    )];
    for record in records {
        let ttl = if record.ttl.is_empty() {
            String::new()
        } else {
            format!(", TTL {}", record.ttl)
        };
        lines.push(format!(
            "Put this record back: name {}, type {}{ttl}, value {}. Do not delete it yourself.",
            record.name, record.record_type, record.value
        ));
    }
    lines.push(dead_walk_retry(filament_id));
    Some(lines.join("\n"))
}

/// Every failed undo names how to retry. The walk is already dead, so a
/// second unwind is refused until this abort.
fn say_failed_undo(
    progress: Option<&Path>,
    step_id: u64,
    elapsed_ms: u128,
    filament_id: FilamentId,
) {
    say(progress, &format!("step {step_id}  error  {elapsed_ms}ms"));
    say(progress, &dead_walk_retry(filament_id));
}

fn dead_walk_retry(filament_id: FilamentId) -> String {
    format!(
        "When the walk is dead, run `parcai unwind {filament_id} --abort`, then run the unwind again."
    )
}

fn error_detail(error: &AdapterError) -> String {
    match error {
        AdapterError::Execution { detail, .. }
        | AdapterError::Rejected { detail, .. }
        | AdapterError::NotApplied { detail, .. }
        | AdapterError::CredentialExpired { detail, .. }
        | AdapterError::CompensationNotRecorded { detail }
        | AdapterError::CompensationUnresolved { detail, .. } => detail.clone(),
        other => format!("{other:?}"),
    }
}

fn say(path: Option<&Path>, line: &str) {
    let Some(path) = path else {
        return;
    };
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(file, "{line}");
        let _ = file.flush();
    }
}

fn place(row: &crate::db::UnwindRow) -> String {
    row.handle
        .as_ref()
        .map(|handle| handle.resource_ref.clone())
        .unwrap_or_else(|| row.operation.clone())
}

fn inverse_name(handle: &CompensationHandle) -> String {
    if let Some(command) = handle.payload.get("cli_command").and_then(Value::as_str) {
        if let Some(verb) = command
            .split_whitespace()
            .find(|word| !word.starts_with('-') && !matches!(*word, "aws" | "ec2" | "route53"))
        {
            return verb.to_string();
        }
    }
    if handle.inverse_operation != handle.operation {
        return handle.inverse_operation.clone();
    }
    handle.inverse_operation.clone()
}

enum Walk {
    Undo(crate::db::UnwindRow),
    Skip(crate::db::UnwindRow),
    Halt(crate::db::UnwindRow),
    /// An UNKNOWN step. The walk probes it before deciding.
    Probe(crate::db::UnwindRow),
}

enum ProbeSettlement {
    Continue,
    Undo(crate::adapter::CompensationHandle),
    Halt { step_id: u64, notice: String },
}

fn refuse_pending(
    log: &ParcaiDb,
    filament_id: FilamentId,
    request: &UnwindRequest,
) -> Result<(), AdapterError> {
    let rows = log
        .unwind_rows(filament_id, request.keep_through)
        .map_err(log_error)?;
    if let Some(row) = rows.iter().find(|row| row.status == "PENDING") {
        return Err(AdapterError::CompensationNotRecorded {
            detail: pending_in_flight(&filament_id.to_string(), row.step_id),
        });
    }
    Ok(())
}

fn pending_in_flight(filament_id: &str, step: u64) -> String {
    format!(
        "Step {step} is PENDING (in flight). If the process crashed or hung, run `parcai sever {filament_id} --now` to mark it UNKNOWN."
    )
}

/// `Halt` stops at the first Pivot met after at least one undo. Pivots met
/// before the first undo are passed, so repeating the command walks down the
/// stack one Pivot at a time. If nothing would be undone, the newest Pivot is
/// reported as the stop and nothing is passed.
fn classify(rows: Vec<crate::db::UnwindRow>, pivots: &PivotPass) -> Vec<Walk> {
    let mut actions = Vec::new();
    let mut undid = false;
    for row in rows {
        if row.status == "PENDING" {
            actions.push(Walk::Halt(row));
            break;
        }
        if row.status == "UNKNOWN" {
            actions.push(Walk::Probe(row));
            continue;
        }
        if row.status == "IRREVERSIBLE" {
            if *pivots == PivotPass::Halt && undid {
                actions.push(Walk::Halt(row));
                break;
            }
            actions.push(Walk::Skip(row));
        } else if row.handle.is_some() {
            undid = true;
            actions.push(Walk::Undo(row));
        }
    }
    if *pivots == PivotPass::Halt && !undid {
        return actions
            .into_iter()
            .find_map(|action| match action {
                Walk::Skip(row) => Some(vec![Walk::Halt(row)]),
                _ => None,
            })
            .unwrap_or_default();
    }
    actions
}

fn preview_message(
    filament_id: &str,
    kept: Option<&(u64, String)>,
    actions: &[Walk],
    confirm: bool,
) -> String {
    let mut undone: Vec<(u64, &str)> = actions
        .iter()
        .filter_map(|action| match action {
            Walk::Undo(row) => Some((row.step_id, row.operation.as_str())),
            _ => None,
        })
        .collect();
    undone.reverse();
    let mut skipped: Vec<(u64, &str)> = actions
        .iter()
        .filter_map(|action| match action {
            Walk::Skip(row) => Some((row.step_id, row.operation.as_str())),
            _ => None,
        })
        .collect();
    skipped.reverse();
    let halted = actions.iter().find_map(|action| match action {
        Walk::Halt(row) | Walk::Probe(row) => {
            Some((row.step_id, row.operation.as_str(), row.status.as_str()))
        }
        _ => None,
    });

    if undone.is_empty() && skipped.is_empty() {
        if let Some((step, _, "PENDING")) = halted {
            return pending_in_flight(filament_id, step);
        }
        if let Some((step, _, "UNKNOWN")) = halted {
            return format!(
                "Step {step} is UNKNOWN. The walk probes it. If the probe cannot tell, run `parcai resolve {filament_id} {step} --committed` or `--failed`."
            );
        }
        if let Some((step, operation, _)) = halted {
            return format!(
                "Nothing to undo. Step {step} {operation} has no inverse and stops the walk."
            );
        }
        if let Some((step, operation)) = kept {
            return format!("Nothing to undo. Step {step} {operation} stays.");
        }
        return "Nothing to undo.".into();
    }

    let mut line = undo_sentence(filament_id, &undone, &skipped);
    if halted.is_none() {
        if let Some((step, operation)) = kept {
            line.push_str(&format!(" Step {step} {operation} stays."));
        }
    }
    if let Some((step, operation, status)) = halted {
        if status == "PENDING" {
            line.push(' ');
            line.push_str(&pending_in_flight(filament_id, step));
        } else if status == "UNKNOWN" {
            line.push_str(&format!(
                " Step {step} is UNKNOWN. The walk probes it. If the probe cannot tell, run `parcai resolve {filament_id} {step} --committed` or `--failed`."
            ));
        } else {
            line.push_str(&format!(
                " Stop at step {step} {operation} (no inverse). Steps 1-{step} stay."
            ));
        }
    }
    if confirm {
        line.push_str(" Enter 'y' to continue or 'n' to abort:");
    }
    line
}

fn undo_sentence(filament_id: &str, undone: &[(u64, &str)], skipped: &[(u64, &str)]) -> String {
    let pivots = skipped
        .iter()
        .map(|(step, operation)| format!("{step} {operation}"))
        .collect::<Vec<_>>()
        .join(", ");
    if undone.is_empty() {
        return format!("Nothing to undo in {filament_id}, leaving pivots in place ({pivots}).");
    }
    let ids: Vec<u64> = undone.iter().map(|(step, _)| *step).collect();
    let span = format_span(&ids);
    let noun = if undone.len() == 1 { "step" } else { "steps" };
    if skipped.is_empty() {
        let (first, first_op) = undone[0];
        if undone.len() == 1 {
            format!("Undo {noun} {span} in {filament_id}: {first} {first_op}.")
        } else {
            let (last, last_op) = undone[undone.len() - 1];
            format!(
                "Undo {noun} {span} in {filament_id}: {first} {first_op} through {last} {last_op}."
            )
        }
    } else {
        format!("Undo {noun} {span} in {filament_id}, leaving pivots in place ({pivots}).")
    }
}

fn format_span(ids: &[u64]) -> String {
    if ids.is_empty() {
        return String::new();
    }
    let mut parts = Vec::new();
    let mut start = ids[0];
    let mut prev = ids[0];
    for id in ids.iter().skip(1).copied() {
        if id == prev + 1 {
            prev = id;
            continue;
        }
        parts.push(span(start, prev));
        start = id;
        prev = id;
    }
    parts.push(span(start, prev));
    parts.join(", ")
}

fn span(start: u64, end: u64) -> String {
    if start == end {
        start.to_string()
    } else {
        format!("{start}-{end}")
    }
}

fn probe_unknown<'a, A, F>(
    pick: &F,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    row: &crate::db::UnwindRow,
) -> Result<ProbeSettlement, AdapterError>
where
    A: ResourceAdapter + ?Sized + 'a,
    F: Fn(&str) -> Result<&'a A, AdapterError>,
{
    let step_id =
        StepId::new(row.step_id).ok_or_else(|| AdapterError::CompensationNotRecorded {
            detail: format!("step {} is not a step id", row.step_id),
        })?;
    let record = log
        .get_step(filament_id, step_id)
        .map_err(log_error)?
        .ok_or_else(|| AdapterError::CompensationNotRecorded {
            detail: format!("step {} is not in the log", row.step_id),
        })?;
    let adapter = pick(&record.adapter_id)?;
    let args: Value = serde_json::from_str(&record.args_json).unwrap_or(Value::Null);
    let envelope = stamp_idempotency_token(
        DispatchEnvelope::new(
            record.adapter_id.clone(),
            record.operation.clone(),
            record.resource_urn.clone(),
            args,
        ),
        record.idempotency_token.clone(),
    )?;
    let probe = adapter.verification_probe(&envelope);
    match probe.outcome {
        ProbeOutcome::Indeterminate => Ok(ProbeSettlement::Halt {
            step_id: row.step_id,
            notice: format!(
                "Step {} may or may not have landed. Run `parcai resolve {filament_id} {} --committed` or `--failed`.",
                row.step_id, row.step_id
            ),
        }),
        ProbeOutcome::Absent => {
            log.close_unknown(
                filament_id,
                step_id,
                crate::db::OperatorResolution::Failed,
                &serde_json::json!({"error": "probe found the call absent"}),
            )
            .map_err(log_error)?;
            let _ = log.discard(&record.idempotency_token);
            let _ = log.retract_irreversible(&record.idempotency_token);
            Ok(ProbeSettlement::Continue)
        }
        ProbeOutcome::Applied => {
            log.close_unknown(
                filament_id,
                step_id,
                crate::db::OperatorResolution::Committed,
                &probe.provider_state,
            )
            .map_err(log_error)?;
            match adapter.register_compensation(&envelope) {
                Err(AdapterError::Irreversible { .. }) => {
                    log.record_irreversible(&IrreversibleCompensation {
                        action_token: record.idempotency_token.clone(),
                        adapter_id: record.adapter_id.clone(),
                        operation: record.operation.clone(),
                        resource_ref: record.resource_urn.clone(),
                    })
                    .map_err(|error| AdapterError::CompensationNotRecorded {
                        detail: format!("{error:?}"),
                    })?;
                    Ok(ProbeSettlement::Halt {
                        step_id: row.step_id,
                        notice: format!("Step {} landed and has no inverse.", row.step_id),
                    })
                }
                Ok(pending) => {
                    let _ = log.record_pending(&pending);
                    let handle =
                        resolve_compensation(adapter, log, &pending, &probe.provider_state)?;
                    Ok(ProbeSettlement::Undo(handle))
                }
                Err(error) => Err(error),
            }
        }
    }
}

fn log_error(error: DbError) -> AdapterError {
    AdapterError::CompensationNotRecorded {
        detail: error.to_string(),
    }
}

#[cfg(test)]
mod outcome_tests {
    use super::unwind_outcome;

    #[test]
    fn filaments_outcome_names_a_running_walk_and_a_pivot_halt() {
        // Owner 2026-11-13: `parcai filaments` is how a detached unwind is seen.
        // Setup: the UNWINDING state, and a finished report that halted at a
        // Pivot. Success: the running walk says UNWINDING, and the finished
        // one names the step and that it has no undo.
        assert_eq!(unwind_outcome("UNWINDING", None), "UNWINDING");
        let report = r#"{"ok":true,"undone":[],"halted_at":3,"aborted":false,"notice":null}"#;
        assert_eq!(
            unwind_outcome("IDLE", Some(report)),
            "IDLE  halted at step 3 (Pivot, no undo)"
        );
        let unknown = r#"{"ok":true,"halted_at":2,"aborted":false,"notice":"Run `parcai resolve abc 2 --committed`"}"#;
        assert!(unwind_outcome("IDLE", Some(unknown)).contains("unknown"));
    }
}
