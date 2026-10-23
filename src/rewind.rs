//! Chosen rewind (ADR-007 case 2).
//!
//! The caller names the last runtime step to keep. Every resolved undo after
//! that step is dispatched through the same guard, newest step first.

use crate::adapter::{AdapterError, CompensationHandle, DispatchEnvelope, ResourceAdapter};
use crate::dispatch::dispatch;
use crate::hashing::{RunId, StepId};
use crate::step_log::{StepLog, StepLogError};

/// Undo committed side effects after `keep_through_step`.
///
/// `None` keeps nothing: every resolved undo in the run runs, newest first.
pub fn rewind_run<A>(
    adapter: &A,
    log: &mut StepLog,
    run_id: RunId,
    keep_through_step: Option<StepId>,
) -> Result<Vec<CompensationHandle>, AdapterError>
where
    A: ResourceAdapter + ?Sized,
{
    let handles = log
        .get_resolved_compensations(run_id, keep_through_step)
        .map_err(log_error)?;
    let mut undone = Vec::with_capacity(handles.len());
    for handle in handles {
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
    Ok(undone)
}

fn log_error(error: StepLogError) -> AdapterError {
    AdapterError::CompensationNotRecorded {
        detail: error.to_string(),
    }
}
