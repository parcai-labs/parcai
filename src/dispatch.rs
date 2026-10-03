//! Kernel dispatch path: the only route from an envelope to provider I/O.

use serde_json::Value;

use crate::adapter::{
    stamp_kernel_tokens, verify_dispatch_invariants, AdapterError, DispatchEnvelope,
    ResourceAdapter, VerifiedEnvelope,
};

/// An envelope that reached [`ResourceAdapter::execute`], with its outcome.
///
/// The envelope is kept so the runtime can probe or register compensation,
/// including when `output` is an error and the remote state is unknown.
#[derive(Debug, Clone, PartialEq)]
pub struct Dispatched {
    pub envelope: VerifiedEnvelope,
    pub output: Result<Value, AdapterError>,
}

/// Run the locked dispatch order: stamp, guard, inject, execute.
///
/// An outer `Err` means the envelope was rejected before any provider I/O.
/// An inner `Err` in [`Dispatched::output`] means execution was attempted.
pub fn dispatch<A: ResourceAdapter + ?Sized>(
    adapter: &A,
    envelope: DispatchEnvelope,
    client_token: impl Into<String>,
    idempotency_key: impl Into<String>,
) -> Result<Dispatched, AdapterError> {
    let stamped = stamp_kernel_tokens(envelope, client_token, idempotency_key)?;
    let mut verified = verify_dispatch_invariants(stamped)?;
    adapter.inject_idempotency_token(&mut verified)?;
    let output = adapter.execute(&verified);
    Ok(Dispatched {
        envelope: verified,
        output,
    })
}
