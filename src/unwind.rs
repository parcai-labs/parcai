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

/// Where `parcai unwind` last read the progress file. `after` records the
/// file that was already there, so a later walk on the same filament does not
/// print that walk again. A replaced file is read from the start. Bytes
/// appended past `len` on the same file are this walk.
pub struct ProgressCursor {
    baseline_inode: Option<u64>,
    baseline_len: usize,
    inode: Option<u64>,
    shown: usize,
    primed: bool,
}

impl ProgressCursor {
    pub fn after(inode: Option<u64>, len: usize) -> Self {
        Self {
            baseline_inode: inode,
            baseline_len: len,
            inode: None,
            shown: 0,
            primed: false,
        }
    }

    /// New text since the baseline. The baseline file's existing bytes are
    /// skipped. A different inode is a new walk and is returned from the start.
    pub fn take(&mut self, inode: u64, text: &str) -> Option<String> {
        if !self.primed {
            self.primed = true;
            self.inode = Some(inode);
            self.shown = if self.baseline_inode == Some(inode) {
                self.baseline_len.min(text.len())
            } else {
                0
            };
        } else if self.inode != Some(inode) || text.len() < self.shown {
            self.inode = Some(inode);
            self.shown = 0;
        }
        if text.len() == self.shown {
            return None;
        }
        let next = text[self.shown..].to_string();
        self.shown = text.len();
        Some(next)
    }
}

/// Live unwind lines, beside the step log. `trace --follow` reads this file.
pub fn unwind_progress_path(database: &Path, filament_id: FilamentId) -> PathBuf {
    database
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!("unwind-{filament_id}.log"))
}

/// One phrase for `parcai filaments` after a walk, or while it is running.
/// `resolved` is the number of saved undos that have not run. A finished walk
/// does not say `unwound` while any of those are still waiting. A halt or an
/// abort still prints, because a halt leaves older undos waiting on purpose.
pub fn unwind_outcome(state: &str, report: Option<&str>, resolved: i64) -> String {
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
    if resolved > 0 {
        return state.to_string();
    }
    format!("{state}  unwound")
}

/// The closing lines `parcai unwind` prints. The JSON report stays on disk.
/// Times are the sum of the undo calls, read from the progress lines.
pub fn unwind_close(report: &str, progress: &str) -> String {
    let value: Value = serde_json::from_str(report).unwrap_or(Value::Null);
    let ok = value.get("ok").and_then(Value::as_bool).unwrap_or(false);
    let aborted = value
        .get("aborted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let halted_at = value.get("halted_at").and_then(Value::as_u64);
    let steps = undone_from_progress(progress);
    let total: u128 = steps.iter().map(|step| step.ms).sum();
    let count = steps.len();
    let noun = if count == 1 { "step" } else { "steps" };
    let span = format_duration(total);
    let header = if aborted {
        format!("Aborted. Unwound {count} {noun} in {span}.")
    } else if let Some(step) = halted_at {
        format!("Halted at step {step}. Unwound {count} {noun} in {span}.")
    } else if !ok {
        let reason = value
            .get("error")
            .and_then(Value::as_str)
            .map(failure_reason)
            .unwrap_or_default();
        if reason.is_empty() {
            format!(
                "Unwind failed. Unwound {count} {noun} in {span}. The filament is still UNWINDING."
            )
        } else {
            format!(
                "Unwind failed: {reason}. Unwound {count} {noun} in {span}. The filament is still UNWINDING."
            )
        }
    } else {
        format!("Finished. Unwound {count} {noun} in {span}.")
    };
    let mut lines = vec![String::new(), header];
    if !steps.is_empty() {
        lines.push(String::new());
        for step in steps {
            lines.push(format!("  {}  {:<24}{}ms", step.id, step.phrase, step.ms));
        }
    }
    lines.join("\n")
}

struct ClosedStep {
    id: u64,
    phrase: String,
    ms: u128,
}

/// Successful undos, newest first, as the progress file recorded them.
fn undone_from_progress(progress: &str) -> Vec<ClosedStep> {
    let mut pending: Option<(u64, String)> = None;
    let mut steps = Vec::new();
    for line in progress.lines() {
        let Some(rest) = line.strip_prefix("step ") else {
            continue;
        };
        let Some((id, body)) = rest.split_once("  ") else {
            continue;
        };
        let Ok(id) = id.trim().parse::<u64>() else {
            continue;
        };
        let body = body.trim_start();
        if let Some(after) = body.strip_prefix("undo") {
            let after = after.trim_start();
            if let Some((_, inverse)) = after.split_once(" -> ") {
                let name = inverse.split("   ").next().unwrap_or("").trim();
                pending = Some((id, undo_phrase(name)));
            }
            continue;
        }
        if let Some(after) = body.strip_prefix("ok") {
            let after = after.trim_start();
            if after.contains("not applied") {
                pending = None;
                continue;
            }
            let Some(ms) = after
                .strip_suffix("ms")
                .and_then(|text| text.trim().parse().ok())
            else {
                pending = None;
                continue;
            };
            if let Some((pending_id, phrase)) = pending.take() {
                if pending_id == id {
                    steps.push(ClosedStep { id, phrase, ms });
                }
            }
        } else {
            pending = None;
        }
    }
    steps
}

fn undo_phrase(inverse: &str) -> String {
    match inverse {
        "parcai_slack_edit_message" => "Slack message edited".to_string(),
        "parcai_github_delete_branch" => "GitHub branch deleted".to_string(),
        "update_pull_request" => "GitHub pull request closed".to_string(),
        "transitionJiraIssue" => "Jira issue closed and labeled".to_string(),
        "terminate-instances" => "EC2 instance terminated".to_string(),
        "change-resource-record-sets" => "DNS record deleted".to_string(),
        other => other.to_string(),
    }
}

fn format_duration(ms: u128) -> String {
    if ms < 1000 {
        return format!("{ms}ms");
    }
    let tenths = (ms + 50) / 100;
    format!("{}.{}s", tenths / 10, tenths % 10)
}

/// `AdapterError`'s debug text hides the provider sentence behind `detail`.
fn failure_reason(error: &str) -> String {
    const MARKER: &str = "detail: \"";
    if let Some(start) = error.find(MARKER) {
        let rest = &error[start + MARKER.len()..];
        if let Some(end) = rest.find('"') {
            return rest[..end].to_string();
        }
    }
    if error.contains('{') {
        return String::new();
    }
    error.to_string()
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
        | AdapterError::CompensationUnresolved { detail, .. }
        | AdapterError::InverseUnavailable { detail, .. } => detail.clone(),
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
        assert_eq!(unwind_outcome("UNWINDING", None, 0), "UNWINDING");
        let report = r#"{"ok":true,"undone":[],"halted_at":3,"aborted":false,"notice":null}"#;
        assert_eq!(
            unwind_outcome("IDLE", Some(report), 1),
            "IDLE  halted at step 3 (Pivot, no undo)"
        );
        let unknown = r#"{"ok":true,"halted_at":2,"aborted":false,"notice":"Run `parcai resolve abc 2 --committed`"}"#;
        assert!(unwind_outcome("IDLE", Some(unknown), 0).contains("unknown"));
        let finished =
            r#"{"ok":true,"undone":["call_aws"],"halted_at":null,"aborted":false,"notice":null}"#;
        assert_eq!(unwind_outcome("IDLE", Some(finished), 1), "IDLE");
        assert_eq!(unwind_outcome("IDLE", Some(finished), 0), "IDLE  unwound");
    }
}

#[cfg(test)]
mod close_tests {
    use super::unwind_close;

    const THREE: &str = "\
step 3  undo   slack_send_message -> parcai_slack_edit_message   mcp.slack.com:slack_send_message
step 3  ok     366ms
step 2  undo   call_aws -> change-resource-record-sets   uvx:route53:default
step 2  ok     522ms
step 1  undo   call_aws -> terminate-instances   uvx:ec2:us-east-2
step 1  ok     906ms
";

    #[test]
    fn a_finished_walk_names_each_undo_and_the_total_time() {
        // The closing line of `parcai unwind` was the machine report, so two
        // call_aws undos looked the same and a finished walk did not say it
        // finished. Setup: the three live lines from filament 01a1f67b and
        // that report. Success: English names the Slack edit, the DNS delete,
        // and the EC2 terminate, sums their times to 1.8s, and does not print
        // the JSON.
        let report = r#"{"ok":true,"undone":["parcai_slack_edit_message","call_aws","call_aws"],"halted_at":null,"aborted":false,"notice":null}"#;
        let close = unwind_close(report, THREE);
        assert_eq!(
            close,
            "
Finished. Unwound 3 steps in 1.8s.

  3  Slack message edited    366ms
  2  DNS record deleted      522ms
  1  EC2 instance terminated 906ms"
        );
        assert!(!close.contains("\"ok\""));
    }

    #[test]
    fn a_pivot_halt_names_the_step_and_what_was_already_undone() {
        // A Pivot stops the walk and the filament returns to IDLE. Setup: the
        // Slack edit finished in 366ms, then step 2 halted. Success: the close
        // names that halt and the one undo, and does not say the filament is
        // still unwinding.
        let progress = "\
step 3  undo   slack_send_message -> parcai_slack_edit_message   mcp.slack.com:slack_send_message
step 3  ok     366ms
step 2  halt   Pivot  no undo   urn
";
        let report = r#"{"ok":true,"undone":["parcai_slack_edit_message"],"halted_at":2,"aborted":false,"notice":null}"#;
        assert_eq!(
            unwind_close(report, progress),
            "
Halted at step 2. Unwound 1 step in 366ms.

  3  Slack message edited    366ms"
        );
    }

    #[test]
    fn an_abort_names_how_far_the_walk_got() {
        // Abort stops between steps. The filament returns to IDLE. Setup: two
        // undos, 366ms and 522ms, then an abort. Success: the close says
        // aborted and sums those two calls to 888ms.
        let progress = "\
step 3  undo   slack_send_message -> parcai_slack_edit_message   mcp.slack.com:slack_send_message
step 3  ok     366ms
step 2  undo   call_aws -> change-resource-record-sets   uvx:route53:default
step 2  ok     522ms
";
        let report = r#"{"ok":true,"undone":["parcai_slack_edit_message","call_aws"],"halted_at":null,"aborted":true,"notice":null}"#;
        assert_eq!(
            unwind_close(report, progress),
            "
Aborted. Unwound 2 steps in 888ms.

  3  Slack message edited    366ms
  2  DNS record deleted      522ms"
        );
    }

    #[test]
    fn a_failed_undo_stays_unwinding_and_names_what_succeeded() {
        // A rejected undo leaves the filament UNWINDING. The retry sentence
        // is already on the step lines. Setup: the Slack edit succeeded, then
        // terminate-instances failed. Success: the close counts only the edit,
        // says the walk failed, and says the filament is still unwinding.
        let progress = "\
step 3  undo   slack_send_message -> parcai_slack_edit_message   mcp.slack.com:slack_send_message
step 3  ok     366ms
step 1  undo   call_aws -> terminate-instances   uvx:ec2:us-east-2
step 1  error  100ms
When the walk is dead, run `parcai unwind x --abort`, then run the unwind again.
";
        let report =
            r#"{"ok":false,"error":"Execution { adapter_id: \"uvx\", detail: \"AccessDenied\" }"}"#;
        assert_eq!(
            unwind_close(report, progress),
            "\nUnwind failed: AccessDenied. Unwound 1 step in 366ms. The filament is still UNWINDING.\n\n  3  Slack message edited    366ms"
        );
    }
}

#[cfg(test)]
mod progress_cursor_tests {
    use super::ProgressCursor;

    #[test]
    fn a_second_unwind_does_not_replay_the_previous_log() {
        // The progress file is one file per filament, so a second unwind on
        // the same filament used to print the previous walk before its own
        // steps. Setup: the file still holds steps 1-3, then this walk
        // replaces it with steps 4-6. Success: steps 1-3 are not returned,
        // and steps 4-6 are.
        let old = "step 3\nstep 2\nstep 1\n";
        let mut cursor = ProgressCursor::after(Some(1), old.len());
        assert_eq!(cursor.take(1, old), None);
        let next = cursor
            .take(2, "step 6\nstep 5\nstep 4\n")
            .expect("the new walk");
        assert!(!next.contains("step 1"), "{next}");
        assert_eq!(next, "step 6\nstep 5\nstep 4\n");
        let more = cursor
            .take(2, "step 6\nstep 5\nstep 4\nstep 4  ok\n")
            .expect("only the new line");
        assert_eq!(more, "step 4  ok\n");

        // The new file can already be in place before the first read.
        let mut late = ProgressCursor::after(Some(1), old.len());
        assert_eq!(
            late.take(2, "step 6\nstep 5\nstep 4\n").as_deref(),
            Some("step 6\nstep 5\nstep 4\n")
        );

        // Or this walk can append to the same file before the first read.
        let mut appended = ProgressCursor::after(Some(1), old.len());
        let both = format!("{old}step 6\n");
        assert_eq!(appended.take(1, &both).as_deref(), Some("step 6\n"));
    }
}
