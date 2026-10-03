//! Provider SPI for mediating side-effects outside the agent harness.
//!
//! This module is the ADR-002 contract. Concrete adapters isolate provider-specific
//! API quirks; the runtime only sees token injection, execution, verification
//! probing, and compensation registration. Adapters must not format prompts or
//! call the LLM.
//!
//! Idempotency tokens are kernel state on [`DispatchEnvelope`]. Where they appear
//! on the wire (headers, payload fields, tags) is the adapter's concern.
//!
//! Dispatch order (locked, implemented by [`crate::dispatch`]):
//! 1. Kernel stamps tokens with [`stamp_kernel_tokens`].
//! 2. Kernel runs [`verify_dispatch_invariants`], producing a [`VerifiedEnvelope`].
//! 3. Adapter maps tokens onto the wire with [`ResourceAdapter::inject_idempotency_token`].
//! 4. Adapter performs the side-effect with [`ResourceAdapter::execute`].

use std::collections::BTreeMap;

use serde_json::Value;

pub const HTTP_CLIENT_TOKEN_HEADER: &str = "ClientToken";
pub const HTTP_IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";

/// Result of a post-dispatch or reconnect verification probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeOutcome {
    Absent,
    Applied,
    Indeterminate,
}

/// Why a dispatch was rejected or failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterError {
    EmptyClientToken,
    EmptyIdempotencyKey,
    MissingKernelIdempotency {
        provider: String,
        operation: String,
    },
    ProviderMapping {
        provider: String,
        detail: String,
    },
    /// The provider call failed or its outcome is unknown. Probe before retrying.
    Execution {
        provider: String,
        detail: String,
    },
}

/// Provider-agnostic intent the runtime is about to dispatch.
///
/// Token fields are private so they can only be set through
/// [`stamp_kernel_tokens`], which rejects empty values.
#[derive(Debug, Clone, PartialEq)]
pub struct DispatchEnvelope {
    pub provider: String,
    pub operation: String,
    pub resource_ref: String,
    pub payload: Value,
    pub side_effecting: bool,
    /// Wire metadata written by adapters. Kernel policy never reads it.
    pub headers: BTreeMap<String, String>,
    client_token: Option<String>,
    idempotency_key: Option<String>,
}

impl DispatchEnvelope {
    pub fn new(
        provider: impl Into<String>,
        operation: impl Into<String>,
        resource_ref: impl Into<String>,
        payload: Value,
    ) -> Self {
        Self {
            provider: provider.into(),
            operation: operation.into(),
            resource_ref: resource_ref.into(),
            payload,
            side_effecting: true,
            headers: BTreeMap::new(),
            client_token: None,
            idempotency_key: None,
        }
    }

    pub fn with_headers(mut self, headers: impl IntoIterator<Item = (String, String)>) -> Self {
        self.headers.extend(headers);
        self
    }

    pub fn client_token(&self) -> Option<&str> {
        self.client_token.as_deref()
    }

    pub fn idempotency_key(&self) -> Option<&str> {
        self.idempotency_key.as_deref()
    }

    fn missing_tokens(&self) -> AdapterError {
        AdapterError::MissingKernelIdempotency {
            provider: self.provider.clone(),
            operation: self.operation.clone(),
        }
    }
}

/// An envelope that has passed [`verify_dispatch_invariants`].
///
/// Only that function can construct one, so holding a `VerifiedEnvelope` proves
/// the guard ran. Adapters may edit wire fields (payload, headers) but not the
/// envelope's identity or tokens.
///
/// ```compile_fail
/// use agent_runtime::{DispatchEnvelope, VerifiedEnvelope};
/// let envelope = DispatchEnvelope::new("p", "op", "ref", Default::default());
/// let _ = VerifiedEnvelope(envelope);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct VerifiedEnvelope(DispatchEnvelope);

impl VerifiedEnvelope {
    pub fn envelope(&self) -> &DispatchEnvelope {
        &self.0
    }

    pub fn payload_mut(&mut self) -> &mut Value {
        &mut self.0.payload
    }

    pub fn headers_mut(&mut self) -> &mut BTreeMap<String, String> {
        &mut self.0.headers
    }

    /// Unwrap the envelope. The result no longer proves the guard ran.
    pub fn into_inner(self) -> DispatchEnvelope {
        self.0
    }
}

/// Observed remote state keyed by the injected client token.
#[derive(Debug, Clone, PartialEq)]
pub struct ProbeResult {
    pub outcome: ProbeOutcome,
    pub resource_ref: String,
    pub provider_state: Value,
    pub detail: String,
}

impl ProbeResult {
    pub fn new(outcome: ProbeOutcome, resource_ref: impl Into<String>) -> Self {
        Self {
            outcome,
            resource_ref: resource_ref.into(),
            provider_state: Value::Null,
            detail: String::new(),
        }
    }
}

/// LIFO saga entry describing how to undo a prior side-effect.
///
/// Registration only: the adapter does not execute compensation here.
/// The runtime pushes handles onto a compensation stack and pops LIFO.
#[derive(Debug, Clone, PartialEq)]
pub struct CompensationHandle {
    pub handle_id: String,
    pub provider: String,
    pub operation: String,
    pub resource_ref: String,
    pub inverse_operation: String,
    pub payload: Value,
    pub idempotency_key: String,
}

/// Terraform-style provider lifecycle for runtime-mediated side-effects.
///
/// Phases (locked):
/// 1. Token injection — map kernel idempotency tokens onto the provider wire.
/// 2. Execution — perform the side-effect against the provider.
/// 3. Verification probing — read remote state after loss of the in-flight call.
/// 4. Compensation registration — describe the inverse action for LIFO rollback.
///
/// The pre-dispatch guard is [`verify_dispatch_invariants`], not a trait method,
/// so adapters cannot override it. Injection and execution accept only a
/// [`VerifiedEnvelope`], so neither can run on an envelope that skipped the guard.
pub trait ResourceAdapter {
    /// Stable provider identifier (for example `aws` or `github`).
    fn provider_id(&self) -> &str;

    /// Write the kernel tokens onto the wire fields of `envelope`.
    ///
    /// Must not perform I/O and must not invent tokens: an envelope without
    /// kernel tokens is an error. If the provider wire shape cannot carry the
    /// token, return [`AdapterError::ProviderMapping`] rather than dispatching
    /// without it.
    fn inject_idempotency_token(&self, envelope: &mut VerifiedEnvelope)
        -> Result<(), AdapterError>;

    /// Perform the side-effect and return the provider's response.
    ///
    /// The only phase allowed to mutate remote state. Send exactly the wire
    /// request in `envelope`; do not retry internally, since retries are the
    /// runtime's decision after a probe.
    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError>;

    /// Read remote state for the tokenized operation without mutating it.
    ///
    /// Used after dropped connections and other indeterminate outcomes.
    /// Must not re-issue the original side-effect.
    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult;

    /// Build a compensation handle for the runtime's LIFO saga stack.
    ///
    /// Must not execute the inverse operation, and must return an error rather
    /// than a placeholder when the inverse cannot be identified.
    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<CompensationHandle, AdapterError>;
}

/// Set kernel idempotency tokens on `envelope`.
///
/// Kernel API. Tokens come from the runtime (WAL, action hashing), never from
/// the harness.
pub fn stamp_kernel_tokens(
    mut envelope: DispatchEnvelope,
    client_token: impl Into<String>,
    idempotency_key: impl Into<String>,
) -> Result<DispatchEnvelope, AdapterError> {
    let client_token = client_token.into();
    let idempotency_key = idempotency_key.into();
    if client_token.trim().is_empty() {
        return Err(AdapterError::EmptyClientToken);
    }
    if idempotency_key.trim().is_empty() {
        return Err(AdapterError::EmptyIdempotencyKey);
    }
    envelope.client_token = Some(client_token);
    envelope.idempotency_key = Some(idempotency_key);
    Ok(envelope)
}

/// Kernel pre-dispatch guard.
///
/// Side-effecting envelopes must carry both kernel tokens. Read-only envelopes
/// may omit them. The returned [`VerifiedEnvelope`] is the only input
/// [`ResourceAdapter::execute`] accepts.
pub fn verify_dispatch_invariants(
    envelope: DispatchEnvelope,
) -> Result<VerifiedEnvelope, AdapterError> {
    if envelope.side_effecting {
        let present = |token: Option<&str>| token.is_some_and(|t| !t.trim().is_empty());
        if !present(envelope.client_token()) || !present(envelope.idempotency_key()) {
            return Err(envelope.missing_tokens());
        }
    }
    Ok(VerifiedEnvelope(envelope))
}

/// Copy kernel tokens into standard HTTP idempotency headers.
///
/// Helper for REST adapters. Not part of the kernel guard.
pub fn stamp_standard_http_headers(envelope: &mut VerifiedEnvelope) {
    let inner = &mut envelope.0;
    if let Some(token) = &inner.client_token {
        inner
            .headers
            .insert(HTTP_CLIENT_TOKEN_HEADER.to_string(), token.clone());
    }
    if let Some(key) = &inner.idempotency_key {
        inner
            .headers
            .insert(HTTP_IDEMPOTENCY_KEY_HEADER.to_string(), key.clone());
    }
}
