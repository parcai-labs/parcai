//! Chosen unwind and full-filament teardown (ADR-007).
//!
//! The caller names the last runtime step to keep. Every compensatable step
//! after that is dispatched through the same guard, newest first. A Pivot
//! (a committed step with no inverse) stops the walk unless the caller passes
//! every Pivot.

use serde_json::Value;

use crate::adapter::{
    stamp_idempotency_token, AdapterError, CompensationHandle, DispatchEnvelope, ProbeOutcome,
    ResourceAdapter,
};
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
pub(crate) fn walk<A>(
    adapter: &A,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    request: UnwindRequest,
    _lock: WalkLock,
) -> Result<UnwindReport, AdapterError>
where
    A: ResourceAdapter + ?Sized,
{
    if let Err(error) = refuse_pending(log, filament_id, &request) {
        // Nothing was undone. Put the filament back to IDLE so the operator
        // can sever --now and try the unwind again.
        let _ = log.finish_unwind(filament_id);
        return Err(error);
    }
    let result = walk_steps(adapter, log, filament_id, request);
    if result.is_err() {
        let _ = log.abandon_walk(filament_id);
    }
    result
}

fn walk_steps<A>(
    adapter: &A,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    request: UnwindRequest,
) -> Result<UnwindReport, AdapterError>
where
    A: ResourceAdapter + ?Sized,
{
    let rows = log
        .unwind_rows(filament_id, request.keep_through)
        .map_err(log_error)?;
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
                halted_at = Some(row.step_id);
                break;
            }
            Walk::Probe(row) => match probe_unknown(adapter, log, filament_id, &row)? {
                ProbeSettlement::Continue => {}
                ProbeSettlement::Undo(handle) => {
                    let envelope = DispatchEnvelope::new(
                        handle.adapter_id.clone(),
                        handle.inverse_operation.clone(),
                        handle.resource_ref.clone(),
                        handle.payload.clone(),
                    );
                    let dispatched = dispatch(
                        adapter,
                        log,
                        envelope,
                        handle.idempotency_token.clone(),
                        None,
                    )?;
                    dispatched.output?;
                    log.mark_compensated(&handle.handle_id).map_err(log_error)?;
                    undone.push(handle);
                }
                ProbeSettlement::Halt {
                    step_id,
                    notice: why,
                } => {
                    halted_at = Some(step_id);
                    notice = Some(why);
                    break;
                }
            },
            Walk::Skip(row) => {
                log.mark_bypassed(&row.action_token).map_err(log_error)?;
            }
            Walk::Undo(row) => {
                let Some(handle) = row.handle else {
                    continue;
                };
                let envelope = DispatchEnvelope::new(
                    handle.adapter_id.clone(),
                    handle.inverse_operation.clone(),
                    handle.resource_ref.clone(),
                    handle.payload.clone(),
                );
                let dispatched = dispatch(
                    adapter,
                    log,
                    envelope,
                    handle.idempotency_token.clone(),
                    None,
                )?;
                dispatched.output?;
                log.mark_compensated(&handle.handle_id).map_err(log_error)?;
                undone.push(handle);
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

fn probe_unknown<A>(
    adapter: &A,
    log: &mut ParcaiDb,
    filament_id: FilamentId,
    row: &crate::db::UnwindRow,
) -> Result<ProbeSettlement, AdapterError>
where
    A: ResourceAdapter + ?Sized,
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
