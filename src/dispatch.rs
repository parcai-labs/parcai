//! Runtime dispatch path: the only route from an envelope to provider I/O.

use serde_json::Value;

use crate::adapter::{
    stamp_idempotency_token, verify_dispatch_invariants, AdapterError, CompensationHandle,
    DispatchEnvelope, PendingCompensation, ResourceAdapter, VerifiedEnvelope,
};
use crate::compensation::{resolve_compensation, CompensationLog};

/// State of the undo for a dispatched call.
#[derive(Debug, Clone, PartialEq)]
pub enum CompensationStatus {
    /// Read-only call: nothing to undo.
    NotRequired,
    /// Completed and ready for rollback.
    Resolved(CompensationHandle),
    /// Execution's outcome is unknown, so the entry stays pending. Probe, then
    /// resolve it with the probe's `provider_state` or discard it if the action
    /// never applied.
    Pending(PendingCompensation),
    /// The call executed but the adapter could not complete the undo. The entry
    /// stays pending and needs attention before rollback can cover it.
    Unresolved {
        pending: PendingCompensation,
        error: AdapterError,
    },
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

/// Run the locked dispatch order: stamp, guard, register compensation, inject,
/// execute, resolve compensation.
///
/// For side-effecting calls the pending compensation is recorded in `log`
/// before any provider I/O; if it cannot be described or recorded, the call is
/// rejected (fail closed).
///
/// An outer `Err` means the envelope was rejected before any provider I/O.
/// An inner `Err` in [`Dispatched::output`] means execution was attempted.
pub fn dispatch<A, L>(
    adapter: &A,
    log: &mut L,
    envelope: DispatchEnvelope,
    idempotency_token: impl Into<String>,
) -> Result<Dispatched, AdapterError>
where
    A: ResourceAdapter + ?Sized,
    L: CompensationLog + ?Sized,
{
    if envelope.adapter_id != adapter.adapter_id() {
        return Err(AdapterError::AdapterMismatch {
            envelope: envelope.adapter_id,
            adapter: adapter.adapter_id().to_string(),
        });
    }
    let stamped = stamp_idempotency_token(envelope, idempotency_token)?;
    let mut verified = verify_dispatch_invariants(stamped)?;

    let pending = if verified.envelope().side_effecting {
        Some(record_pending_compensation(adapter, log, &verified)?)
    } else {
        None
    };

    if let Err(error) = adapter.inject_idempotency_token(&mut verified) {
        // No I/O happened, so there is nothing to undo.
        if let Some(pending) = &pending {
            let _ = log.discard(&pending.action_token);
        }
        return Err(error);
    }
    let output = adapter.execute(&verified);

    let compensation = match (pending, &output) {
        (None, _) => CompensationStatus::NotRequired,
        (Some(pending), Ok(response)) => {
            match resolve_compensation(adapter, log, &pending, response) {
                Ok(handle) => CompensationStatus::Resolved(handle),
                Err(error) => CompensationStatus::Unresolved { pending, error },
            }
        }
        (Some(pending), Err(_)) => CompensationStatus::Pending(pending),
    };
    Ok(Dispatched {
        envelope: verified,
        output,
        compensation,
    })
}

fn record_pending_compensation<A, L>(
    adapter: &A,
    log: &mut L,
    verified: &VerifiedEnvelope,
) -> Result<PendingCompensation, AdapterError>
where
    A: ResourceAdapter + ?Sized,
    L: CompensationLog + ?Sized,
{
    let envelope = verified.envelope();
    let pending = adapter.register_compensation(envelope)?;
    if Some(pending.action_token.as_str()) != envelope.idempotency_token() {
        return Err(AdapterError::CompensationNotRecorded {
            detail: "action_token must equal the envelope's idempotency token".into(),
        });
    }
    log.record_pending(&pending)
        .map_err(|e| AdapterError::CompensationNotRecorded {
            detail: format!("{e:?}"),
        })?;
    Ok(pending)
}
