//! Runtime dispatch path: the only route from an envelope to provider I/O.

use serde_json::Value;

use crate::adapter::{
    stamp_idempotency_token, verify_dispatch_invariants, AdapterError, CompensationHandle,
    DispatchEnvelope, PendingCompensation, ProbeOutcome, ProbeResult, ResourceAdapter,
    VerifiedEnvelope,
};
use crate::compensation::{resolve_compensation, CompensationLog, IrreversibleCompensation};
use crate::db::{AttemptKind, StepInsert, StepSink};
use crate::hashing::{FilamentId, StepId};

/// First send, plus one ghost retry after a probe reports the action absent.
/// Repeated transport storms (for example HTTP 429) are a later benchmark case.
const LOST_RESPONSE_MAX_EXECUTES: u32 = 2;

/// State of the undo for a dispatched call.
#[derive(Debug, Clone, PartialEq)]
pub enum CompensationStatus {
    /// Read-only call: nothing to undo.
    NotRequired,
    /// Completed and ready for rollback.
    Resolved(CompensationHandle),
    /// Execution's outcome is unknown, so the entry stays pending. A later probe
    /// resolves it from `provider_state`, or discards it if the action never applied.
    Pending(PendingCompensation),
    /// The probe found the action never applied, so there is nothing to undo.
    Discarded(PendingCompensation),
    /// The call executed but the adapter could not complete the undo. The entry
    /// stays pending and needs attention before rollback can cover it.
    Unresolved {
        pending: PendingCompensation,
        error: AdapterError,
    },
    /// The call is irreversible. The step log names it so an unwind can stop there.
    Irreversible,
}

/// What to do with the undo for this call.
enum UndoSlot {
    Pending(PendingCompensation),
    Irreversible { action_token: String },
}

/// An envelope that reached [`ResourceAdapter::execute`], with its outcome.
///
/// The envelope is kept so the runtime can probe or register compensation,
/// including when `output` is an error and the remote state is unknown.
#[derive(Debug, Clone, PartialEq)]
pub struct Dispatched {
    pub envelope: VerifiedEnvelope,
    pub output: Result<Value, AdapterError>,
    pub compensation: CompensationStatus,
}

/// Run the locked dispatch order: stamp, guard, write PENDING step (when
/// `step` is `Some`), register compensation, inject, execute, mark the step
/// COMMITTED or FAILED, resolve compensation.
///
/// If `execute` returns [`AdapterError::Execution`], the outcome is unknown.
/// Dispatch probes by the same idempotency token before any retry, appends
/// `step_attempts` rows, and ghost-retries at most once when the probe says
/// the action never applied. A probe that finds the action applied commits
/// that state and does not send again. An indeterminate probe does not retry
/// and leaves the step PENDING. The harness is not asked to replan the blip.
///
/// For side-effecting calls the pending compensation is recorded in `log`
/// before any provider I/O. An operation with no inverse is dispatched and
/// records nothing. If a real undo cannot be recorded, the call is rejected.
///
/// An outer `Err` means the envelope was rejected before any provider I/O.
/// An inner `Err` in [`Dispatched::output`] means execution was attempted and
/// not reconciled.
pub fn dispatch<A, L>(
    adapter: &A,
    log: &mut L,
    envelope: DispatchEnvelope,
    idempotency_token: impl Into<String>,
    step: Option<(StepInsert<'_>, crate::db::PolicyOutcome)>,
) -> Result<Dispatched, AdapterError>
where
    A: ResourceAdapter + ?Sized,
    L: CompensationLog + StepSink + ?Sized,
{
    if envelope.adapter_id != adapter.adapter_id() {
        return Err(AdapterError::AdapterMismatch {
            envelope: envelope.adapter_id,
            adapter: adapter.adapter_id().to_string(),
        });
    }
    let stamped = stamp_idempotency_token(envelope, idempotency_token)?;
    let mut verified = verify_dispatch_invariants(stamped)?;

    let recorded_step = if let Some((insert, policy_outcome)) = step {
        let filament_id = insert.filament_id;
        let step_id = insert.step_id;
        log.begin_step(insert, policy_outcome)?;
        Some((filament_id, step_id))
    } else {
        None
    };

    let undo = if verified.envelope().side_effecting {
        match plan_undo(adapter, log, &verified) {
            Ok(undo) => Some(undo),
            Err(error) => {
                if let Some((filament_id, step_id)) = recorded_step {
                    let failed: Result<Value, AdapterError> = Err(error.clone());
                    let _ = log.finish_step(filament_id, step_id, &failed);
                }
                return Err(error);
            }
        }
    } else {
        None
    };

    if let Err(error) = adapter.inject_idempotency_token(&mut verified) {
        // No I/O happened, so there is nothing to undo.
        if let Some(UndoSlot::Pending(pending)) = &undo {
            let _ = log.discard(&pending.action_token);
        }
        if let Some((filament_id, step_id)) = recorded_step {
            let failed: Result<Value, AdapterError> = Err(error.clone());
            let _ = log.finish_step(filament_id, step_id, &failed);
        }
        return Err(error);
    }

    let (output, compensation) =
        recover_lost_response(adapter, log, &verified, undo, recorded_step)?;
    Ok(Dispatched {
        envelope: verified,
        output,
        compensation,
    })
}

/// Execute, and when the outcome is unknown, probe before deciding to retry.
fn recover_lost_response<A, L>(
    adapter: &A,
    log: &mut L,
    verified: &VerifiedEnvelope,
    undo: Option<UndoSlot>,
    step: Option<(FilamentId, StepId)>,
) -> Result<(Result<Value, AdapterError>, CompensationStatus), AdapterError>
where
    A: ResourceAdapter + ?Sized,
    L: CompensationLog + StepSink + ?Sized,
{
    let mut undo = undo;
    for attempt in 1..=LOST_RESPONSE_MAX_EXECUTES {
        let output = adapter.execute(verified);
        note_execute(log, step, &output)?;
        match output {
            Ok(response) => {
                let compensation = settle_success(adapter, log, undo.take(), &response);
                let output = Ok(response);
                finish_recorded_step(log, step, &output)?;
                return Ok((output, compensation));
            }
            Err(
                error @ (AdapterError::NotApplied { .. }
                | AdapterError::Rejected { .. }
                | AdapterError::CredentialExpired { .. }),
            ) => {
                // The write did not land. Do not probe, and do not keep an undo.
                let compensation = discard_pending(log, undo.take());
                let output = Err(error);
                finish_recorded_step(log, step, &output)?;
                return Ok((output, compensation));
            }
            Err(error @ AdapterError::Execution { .. }) => {
                let probe = adapter.verification_probe(verified.envelope());
                note_probe(log, step, &probe)?;
                match probe.outcome {
                    ProbeOutcome::Applied => {
                        let response = probe.provider_state;
                        let compensation = settle_success(adapter, log, undo.take(), &response);
                        let output = Ok(response);
                        finish_recorded_step(log, step, &output)?;
                        return Ok((output, compensation));
                    }
                    ProbeOutcome::Absent if attempt < LOST_RESPONSE_MAX_EXECUTES => {
                        // Same envelope, same token. Compensation stays recorded.
                    }
                    ProbeOutcome::Absent => {
                        let compensation = discard_pending(log, undo.take());
                        let output = Err(error);
                        finish_recorded_step(log, step, &output)?;
                        return Ok((output, compensation));
                    }
                    ProbeOutcome::Indeterminate => {
                        if let Some((filament_id, step_id)) = step {
                            log.mark_unknown(filament_id, step_id)?;
                        }
                        let compensation = leave_pending(undo.take());
                        return Ok((Err(error), compensation));
                    }
                }
            }
            Err(error) => {
                let compensation = leave_pending(undo.take());
                let output = Err(error);
                finish_recorded_step(log, step, &output)?;
                return Ok((output, compensation));
            }
        }
    }
    unreachable!("each lost-response attempt returns or ghost-retries");
}

fn plan_undo<A, L>(
    adapter: &A,
    log: &mut L,
    verified: &VerifiedEnvelope,
) -> Result<UndoSlot, AdapterError>
where
    A: ResourceAdapter + ?Sized,
    L: CompensationLog + ?Sized,
{
    let envelope = verified.envelope();
    let pending = match adapter.register_compensation(envelope) {
        Ok(pending) => pending,
        Err(AdapterError::Irreversible { .. }) => {
            log.record_irreversible(&IrreversibleCompensation {
                action_token: envelope.idempotency_token().unwrap_or_default().into(),
                adapter_id: envelope.adapter_id.clone(),
                operation: envelope.operation.clone(),
                resource_ref: envelope.resource_ref.clone(),
            })
            .map_err(|e| AdapterError::CompensationNotRecorded {
                detail: format!("{e:?}"),
            })?;
            return Ok(UndoSlot::Irreversible {
                action_token: envelope.idempotency_token().unwrap_or_default().into(),
            });
        }
        Err(error) => return Err(error),
    };
    if Some(pending.action_token.as_str()) != envelope.idempotency_token() {
        return Err(AdapterError::CompensationNotRecorded {
            detail: "action_token must equal the envelope's idempotency token".into(),
        });
    }
    log.record_pending(&pending)
        .map_err(|e| AdapterError::CompensationNotRecorded {
            detail: format!("{e:?}"),
        })?;
    Ok(UndoSlot::Pending(pending))
}

fn settle_success<A, L>(
    adapter: &A,
    log: &mut L,
    undo: Option<UndoSlot>,
    response: &Value,
) -> CompensationStatus
where
    A: ResourceAdapter + ?Sized,
    L: CompensationLog + ?Sized,
{
    match undo {
        None => CompensationStatus::NotRequired,
        Some(UndoSlot::Irreversible { .. }) => CompensationStatus::Irreversible,
        Some(UndoSlot::Pending(pending)) => {
            match resolve_compensation(adapter, log, &pending, response) {
                Ok(handle) => CompensationStatus::Resolved(handle),
                Err(AdapterError::InverseUnavailable { .. }) => {
                    let mark = IrreversibleCompensation {
                        action_token: pending.action_token.clone(),
                        adapter_id: pending.adapter_id.clone(),
                        operation: pending.operation.clone(),
                        resource_ref: pending.resource_ref.clone(),
                    };
                    match log.settle_irreversible(&mark) {
                        Ok(()) => CompensationStatus::Irreversible,
                        Err(error) => CompensationStatus::Unresolved {
                            pending,
                            error: AdapterError::CompensationUnresolved {
                                adapter_id: mark.adapter_id,
                                operation: mark.operation,
                                detail: format!("{error:?}"),
                            },
                        },
                    }
                }
                Err(error) => CompensationStatus::Unresolved { pending, error },
            }
        }
    }
}

fn discard_pending<L>(log: &mut L, undo: Option<UndoSlot>) -> CompensationStatus
where
    L: CompensationLog + ?Sized,
{
    match undo {
        None => CompensationStatus::NotRequired,
        Some(UndoSlot::Irreversible { action_token }) => {
            let _ = log.retract_irreversible(&action_token);
            CompensationStatus::NotRequired
        }
        Some(UndoSlot::Pending(pending)) => {
            let _ = log.discard(&pending.action_token);
            CompensationStatus::Discarded(pending)
        }
    }
}

fn leave_pending(undo: Option<UndoSlot>) -> CompensationStatus {
    match undo {
        Some(UndoSlot::Pending(pending)) => CompensationStatus::Pending(pending),
        Some(UndoSlot::Irreversible { .. }) => CompensationStatus::Irreversible,
        None => CompensationStatus::NotRequired,
    }
}

fn finish_recorded_step<L>(
    log: &L,
    step: Option<(FilamentId, StepId)>,
    output: &Result<Value, AdapterError>,
) -> Result<(), AdapterError>
where
    L: StepSink + ?Sized,
{
    if let Some((filament_id, step_id)) = step {
        log.finish_step(filament_id, step_id, output)?;
    }
    Ok(())
}

fn note_execute<L>(
    log: &L,
    step: Option<(FilamentId, StepId)>,
    output: &Result<Value, AdapterError>,
) -> Result<(), AdapterError>
where
    L: StepSink + ?Sized,
{
    let Some((filament_id, step_id)) = step else {
        return Ok(());
    };
    let outcome = match output {
        Ok(value) => value.clone(),
        Err(error) => serde_json::json!({ "error": format!("{error:?}") }),
    };
    log.append_attempt(
        filament_id,
        step_id,
        AttemptKind::Execute,
        None,
        Some(&outcome),
    )
}

fn note_probe<L>(
    log: &L,
    step: Option<(FilamentId, StepId)>,
    probe: &ProbeResult,
) -> Result<(), AdapterError>
where
    L: StepSink + ?Sized,
{
    let Some((filament_id, step_id)) = step else {
        return Ok(());
    };
    let outcome_label = match probe.outcome {
        ProbeOutcome::Absent => "absent",
        ProbeOutcome::Applied => "applied",
        ProbeOutcome::Indeterminate => "indeterminate",
    };
    let outcome = serde_json::json!({
        "outcome": outcome_label,
        "provider_state": probe.provider_state,
        "detail": probe.detail,
    });
    log.append_attempt(
        filament_id,
        step_id,
        AttemptKind::Probe,
        None,
        Some(&outcome),
    )
}
