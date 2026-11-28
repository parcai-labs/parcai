//! Provider SPI for mediating side-effects outside the agent harness.
//!
//! This module is the ADR-002 contract. Concrete adapters isolate provider-specific
//! API quirks; the runtime only sees token injection, execution, verification
//! probing, and compensation registration. Adapters must not format prompts or
//! call the LLM.
//!
//! The idempotency token is runtime state on [`DispatchEnvelope`]. Where it appears
//! on the wire (a header, a payload field, a tag) is the adapter's concern.
//!
//! Dispatch order (locked, implemented by [`crate::dispatch`]):
//! 1. The runtime stamps the token with [`stamp_idempotency_token`].
//! 2. The runtime runs [`verify_dispatch_invariants`], producing a [`VerifiedEnvelope`].
//! 3. For side-effecting calls, the adapter describes the undo with
//!    [`ResourceAdapter::register_compensation`] and the runtime records it as
//!    pending, before any I/O (Debt-005).
//! 4. Adapter maps the token onto the wire with [`ResourceAdapter::inject_idempotency_token`].
//! 5. Adapter performs the side-effect with [`ResourceAdapter::execute`].
//!    If that outcome is unknown, the runtime probes before any retry and may
//!    execute once more with the same token.
//! 6. The runtime completes the pending undo with
//!    [`ResourceAdapter::resolve_compensation`], from the response or a probe.

use std::collections::BTreeMap;

use serde_json::Value;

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
    EmptyIdempotencyToken,
    MissingIdempotencyToken {
        adapter_id: String,
        operation: String,
    },
    /// The envelope names a different adapter than the one asked to run it.
    AdapterMismatch {
        envelope: String,
        adapter: String,
    },
    /// The adapter cannot name the resource a call targets, or named it in a
    /// form the runtime rejects. The call must not be dispatched.
    UnresolvableTarget {
        adapter_id: String,
        operation: String,
        detail: String,
    },
    ProviderMapping {
        adapter_id: String,
        detail: String,
    },
    /// The provider call failed or its outcome is unknown. Probe before retrying.
    Execution {
        adapter_id: String,
        detail: String,
    },
    /// The MCP server rejected the call before it reached the provider.
    /// HTTP 401, 403, or 429, a JSON-RPC error, or a protocol violation.
    /// Do not probe. The write did not land.
    NotApplied {
        adapter_id: String,
        detail: String,
    },
    /// The provider refused the call. Examples: InvalidParameterValue,
    /// ThrottlingException, a card decline. Do not probe. Nothing landed.
    Rejected {
        adapter_id: String,
        detail: String,
    },
    /// The provider says this credential is expired or revoked. `credential_id`
    /// is the non-secret name (host or command), never the key itself.
    CredentialExpired {
        adapter_id: String,
        credential_id: String,
        detail: String,
    },
    /// A real undo could not be recorded, so the call was not dispatched.
    /// An operation with no inverse is [`AdapterError::Irreversible`] and is
    /// still dispatched.
    CompensationNotRecorded {
        detail: String,
    },
    /// The operation has no inverse, such as sending an email. The call is
    /// dispatched, and nothing is put on the compensation stack. Human
    /// approval stays in the harness.
    Irreversible {
        adapter_id: String,
        operation: String,
    },
    /// The adapter could not complete a pending compensation from the response
    /// or probe state. The entry stays pending; do not guess an identifier.
    CompensationUnresolved {
        adapter_id: String,
        operation: String,
        detail: String,
    },
    /// The call landed, and the inverse recorded before dispatch cannot be
    /// built. The pending row becomes a Pivot. A Jira create with no
    /// transition into Done is this case.
    InverseUnavailable {
        adapter_id: String,
        operation: String,
        detail: String,
    },
}

/// Provider-agnostic intent the runtime is about to dispatch.
///
/// The token field is private so it can only be set through
/// [`stamp_idempotency_token`], which rejects empty values.
#[derive(Debug, Clone, PartialEq)]
pub struct DispatchEnvelope {
    pub adapter_id: String,
    pub operation: String,
    pub resource_ref: String,
    pub payload: Value,
    pub side_effecting: bool,
    /// Wire metadata written by adapters. Runtime policy never reads it.
    pub headers: BTreeMap<String, String>,
    idempotency_token: Option<String>,
}

impl DispatchEnvelope {
    pub fn new(
        adapter_id: impl Into<String>,
        operation: impl Into<String>,
        resource_ref: impl Into<String>,
        payload: Value,
    ) -> Self {
        Self {
            adapter_id: adapter_id.into(),
            operation: operation.into(),
            resource_ref: resource_ref.into(),
            payload,
            side_effecting: true,
            headers: BTreeMap::new(),
            idempotency_token: None,
        }
    }

    pub fn with_headers(mut self, headers: impl IntoIterator<Item = (String, String)>) -> Self {
        self.headers.extend(headers);
        self
    }

    pub fn idempotency_token(&self) -> Option<&str> {
        self.idempotency_token.as_deref()
    }

    fn missing_token(&self) -> AdapterError {
        AdapterError::MissingIdempotencyToken {
            adapter_id: self.adapter_id.clone(),
            operation: self.operation.clone(),
        }
    }
}

/// An envelope that has passed [`verify_dispatch_invariants`].
///
/// Only that function can construct one, so holding a `VerifiedEnvelope` proves
/// the guard ran. Adapters may edit wire fields (payload, headers) but not the
/// envelope's identity or token.
///
/// ```compile_fail
/// use parcai::{DispatchEnvelope, VerifiedEnvelope};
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

/// Observed remote state keyed by the injected idempotency token.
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

/// An undo recorded before dispatch (Debt-005).
///
/// It is keyed by the idempotency token of the action it undoes and carries
/// only what is known before the call: the inverse operation and a payload
/// without provider-assigned identifiers (for example, no EC2 `InstanceId`).
/// [`ResourceAdapter::resolve_compensation`] completes it after dispatch.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingCompensation {
    /// Idempotency token of the action this undoes. Unique key on the stack.
    pub action_token: String,
    pub adapter_id: String,
    pub operation: String,
    pub resource_ref: String,
    pub inverse_operation: String,
    pub payload: Value,
}

/// LIFO saga entry describing how to undo a prior side-effect.
///
/// A resolved [`PendingCompensation`]: the adapter does not execute
/// compensation. The runtime keeps handles on a compensation stack and
/// dispatches them LIFO through the guarded path.
#[derive(Debug, Clone, PartialEq)]
pub struct CompensationHandle {
    pub handle_id: String,
    pub adapter_id: String,
    pub operation: String,
    pub resource_ref: String,
    pub inverse_operation: String,
    pub payload: Value,
    pub idempotency_token: String,
}

/// Terraform-style provider lifecycle for runtime-mediated side-effects.
///
/// Phases (locked):
/// 1. Token injection — map the idempotency token onto the provider wire.
/// 2. Execution — perform the side-effect against the provider.
/// 3. Verification probing — read remote state after loss of the in-flight call.
/// 4. Compensation registration — describe the inverse action for LIFO rollback,
///    before dispatch ([`ResourceAdapter::register_compensation`]) and again once
///    provider identifiers exist ([`ResourceAdapter::resolve_compensation`]).
///
/// The pre-dispatch guard is [`verify_dispatch_invariants`], not a trait method,
/// so adapters cannot override it. Injection and execution accept only a
/// [`VerifiedEnvelope`], so neither can run on an envelope that skipped the guard.
pub trait ResourceAdapter {
    /// Stable adapter identifier chosen by the adapter author (for example `aws`).
    ///
    /// Feeds every idempotency token and action hash, so it must never change
    /// and must not include a version. A changed ID is a new adapter.
    fn adapter_id(&self) -> &str;

    /// Canonical URN of the resource `operation` targets, derived from `args`
    /// and the adapter's own configuration (account, region, and so on).
    ///
    /// Must start with `adapter_id()` followed by `:`, and must normalize case
    /// wherever the provider treats identifiers case-insensitively. Creates
    /// name the container the resource will live in. Return
    /// [`AdapterError::UnresolvableTarget`] rather than guessing. Callers use
    /// [`resolve_resource_urn`], which checks the prefix.
    fn resource_urn(&self, operation: &str, args: &Value) -> Result<String, AdapterError>;

    /// Write the idempotency token onto the wire fields of `envelope`.
    ///
    /// Must not perform I/O and must not invent tokens: an envelope without an
    /// idempotency token is an error. If the provider needs a different token shape,
    /// convert it with a deterministic function and use the same function in
    /// [`ResourceAdapter::verification_probe`]. If the wire shape cannot carry
    /// the token, return [`AdapterError::ProviderMapping`] rather than
    /// dispatching without it.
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

    /// Describe the undo of `envelope` before it is dispatched.
    ///
    /// Called by the runtime for side-effecting calls, after the guard and
    /// before any I/O, so it cannot depend on provider-assigned identifiers.
    /// Set `action_token` to the envelope's idempotency token. Must not execute
    /// the inverse operation. When no inverse exists, return
    /// [`AdapterError::Irreversible`] rather than guessing one. The runtime
    /// still dispatches that call and records no undo.
    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError>;

    /// Complete `pending` with identifiers from `outcome`.
    ///
    /// `outcome` is the `execute` response or, after an indeterminate result,
    /// [`ProbeResult::provider_state`]; accept both shapes. Must not perform
    /// I/O, and must return [`AdapterError::CompensationUnresolved`] rather
    /// than a placeholder when the identifier is missing.
    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError>;
}

/// Ask `adapter` for the URN `operation` targets and check its form.
///
/// Runtime API. Rejects a URN that does not start with the adapter's ID, so an
/// adapter cannot hash its actions into another adapter's namespace.
pub fn resolve_resource_urn<A: ResourceAdapter + ?Sized>(
    adapter: &A,
    operation: &str,
    args: &Value,
) -> Result<String, AdapterError> {
    let urn = adapter.resource_urn(operation, args)?;
    let rest = urn
        .strip_prefix(adapter.adapter_id())
        .and_then(|rest| rest.strip_prefix(':'));
    match rest {
        Some(rest) if !rest.trim().is_empty() => Ok(urn),
        _ => Err(AdapterError::UnresolvableTarget {
            adapter_id: adapter.adapter_id().to_string(),
            operation: operation.to_string(),
            detail: format!("URN {urn:?} must start with \"{}:\"", adapter.adapter_id()),
        }),
    }
}

/// Set the idempotency token on `envelope`.
///
/// Runtime API. Tokens come from [`crate::hashing`] and the step log, never
/// from the harness or adapters.
pub fn stamp_idempotency_token(
    mut envelope: DispatchEnvelope,
    token: impl Into<String>,
) -> Result<DispatchEnvelope, AdapterError> {
    let token = token.into();
    if token.trim().is_empty() {
        return Err(AdapterError::EmptyIdempotencyToken);
    }
    envelope.idempotency_token = Some(token);
    Ok(envelope)
}

/// Runtime pre-dispatch guard.
///
/// Side-effecting envelopes must carry the idempotency token. Read-only envelopes
/// may omit it. The returned [`VerifiedEnvelope`] is the only input
/// [`ResourceAdapter::execute`] accepts.
pub fn verify_dispatch_invariants(
    envelope: DispatchEnvelope,
) -> Result<VerifiedEnvelope, AdapterError> {
    if envelope.side_effecting
        && !envelope
            .idempotency_token()
            .is_some_and(|t| !t.trim().is_empty())
    {
        return Err(envelope.missing_token());
    }
    Ok(VerifiedEnvelope(envelope))
}

/// Copy the idempotency token into the standard `Idempotency-Key` HTTP header.
///
/// Helper for REST adapters. Not part of the runtime guard.
pub fn stamp_standard_http_headers(envelope: &mut VerifiedEnvelope) {
    let inner = &mut envelope.0;
    if let Some(token) = &inner.idempotency_token {
        inner
            .headers
            .insert(HTTP_IDEMPOTENCY_KEY_HEADER.to_string(), token.clone());
    }
}
