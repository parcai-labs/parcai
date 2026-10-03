//! Contract tests for the ResourceAdapter SPI (ADR-002).
//!
//! Kernel-owned invariants (tokens, guard, dispatch order) are checked against
//! two wire shapes: HTTP headers and AWS-style payload fields.

use std::cell::RefCell;
use std::collections::HashMap;

use agent_runtime::{
    dispatch, stamp_kernel_tokens, stamp_standard_http_headers, verify_dispatch_invariants,
    AdapterError, CompensationHandle, DispatchEnvelope, ProbeOutcome, ProbeResult, ResourceAdapter,
    VerifiedEnvelope, HTTP_CLIENT_TOKEN_HEADER, HTTP_IDEMPOTENCY_KEY_HEADER,
};
use serde_json::{json, Value};

/// HTTP-style adapter: tokens go on the wire as headers.
///
/// With `drop_response`, execution applies the side-effect but reports a
/// failure, simulating a connection lost after the provider committed.
struct MemoryAdapter {
    remote: RefCell<HashMap<String, Value>>,
    drop_response: bool,
}

impl MemoryAdapter {
    fn new() -> Self {
        Self {
            remote: RefCell::new(HashMap::new()),
            drop_response: false,
        }
    }

    fn dropping_responses() -> Self {
        Self {
            drop_response: true,
            ..Self::new()
        }
    }
}

impl ResourceAdapter for MemoryAdapter {
    fn provider_id(&self) -> &str {
        "memory"
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        stamp_standard_http_headers(envelope);
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let token = envelope
            .envelope()
            .headers
            .get(HTTP_CLIENT_TOKEN_HEADER)
            .cloned()
            .ok_or(AdapterError::Execution {
                provider: self.provider_id().to_string(),
                detail: "wire request has no ClientToken header".into(),
            })?;
        let record = json!({"id": format!("ch_{token}")});
        self.remote.borrow_mut().insert(token, record.clone());
        if self.drop_response {
            return Err(AdapterError::Execution {
                provider: self.provider_id().to_string(),
                detail: "connection reset after send".into(),
            });
        }
        Ok(record)
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        let Some(token) = envelope.client_token() else {
            return ProbeResult {
                outcome: ProbeOutcome::Indeterminate,
                resource_ref: envelope.resource_ref.clone(),
                provider_state: Value::Null,
                detail: "probe without client token".into(),
            };
        };
        match self.remote.borrow().get(token) {
            None => ProbeResult::new(ProbeOutcome::Absent, envelope.resource_ref.clone()),
            Some(record) => ProbeResult {
                outcome: ProbeOutcome::Applied,
                resource_ref: envelope.resource_ref.clone(),
                provider_state: record.clone(),
                detail: String::new(),
            },
        }
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<CompensationHandle, AdapterError> {
        let key = envelope
            .idempotency_key()
            .ok_or(AdapterError::MissingKernelIdempotency {
                provider: self.provider_id().to_string(),
                operation: envelope.operation.clone(),
            })?
            .to_string();
        Ok(CompensationHandle {
            handle_id: key.clone(),
            provider: self.provider_id().to_string(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: format!("undo_{}", envelope.operation),
            payload: envelope.payload.clone(),
            idempotency_key: key,
        })
    }
}

/// AWS-style adapter: the client token goes into the request payload, not headers.
struct AwsStyleAdapter;

impl ResourceAdapter for AwsStyleAdapter {
    fn provider_id(&self) -> &str {
        "aws-style"
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        let token = envelope
            .envelope()
            .client_token()
            .ok_or_else(|| AdapterError::MissingKernelIdempotency {
                provider: self.provider_id().to_string(),
                operation: envelope.envelope().operation.clone(),
            })?
            .to_string();
        let Value::Object(map) = envelope.payload_mut() else {
            return Err(AdapterError::ProviderMapping {
                provider: self.provider_id().to_string(),
                detail: "payload must be a JSON object to carry ClientToken".into(),
            });
        };
        map.insert("ClientToken".into(), Value::String(token));
        Ok(())
    }

    fn execute(&self, _envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        Ok(json!({"InstanceId": "i-test"}))
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(ProbeOutcome::Absent, envelope.resource_ref.clone())
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<CompensationHandle, AdapterError> {
        let key = envelope
            .idempotency_key()
            .ok_or(AdapterError::MissingKernelIdempotency {
                provider: self.provider_id().to_string(),
                operation: envelope.operation.clone(),
            })?
            .to_string();
        Ok(CompensationHandle {
            handle_id: key.clone(),
            provider: self.provider_id().to_string(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: "terminate_instances".into(),
            payload: envelope.payload.clone(),
            idempotency_key: format!("undo-{key}"),
        })
    }
}

fn charge_envelope() -> DispatchEnvelope {
    DispatchEnvelope::new(
        "memory",
        "create_charge",
        "charge/pending",
        json!({"amount": 100}),
    )
}

fn run_instances_envelope(payload: Value) -> DispatchEnvelope {
    DispatchEnvelope::new("aws-style", "run_instances", "ec2", payload)
}

fn read_only(mut envelope: DispatchEnvelope) -> DispatchEnvelope {
    envelope.side_effecting = false;
    envelope
}

fn verified(envelope: DispatchEnvelope, ct: &str, ik: &str) -> VerifiedEnvelope {
    verify_dispatch_invariants(stamp_kernel_tokens(envelope, ct, ik).unwrap()).unwrap()
}

fn missing(provider: &str, operation: &str) -> AdapterError {
    AdapterError::MissingKernelIdempotency {
        provider: provider.into(),
        operation: operation.into(),
    }
}

#[test]
fn stamp_rejects_empty_tokens() {
    assert_eq!(
        stamp_kernel_tokens(charge_envelope(), "", "ik").unwrap_err(),
        AdapterError::EmptyClientToken
    );
    assert_eq!(
        stamp_kernel_tokens(charge_envelope(), "ct", "   ").unwrap_err(),
        AdapterError::EmptyIdempotencyKey
    );
}

#[test]
fn guard_rejects_unstamped_side_effect() {
    let err = verify_dispatch_invariants(charge_envelope()).unwrap_err();
    assert_eq!(err, missing("memory", "create_charge"));
}

#[test]
fn guard_allows_read_only_without_tokens() {
    verify_dispatch_invariants(read_only(charge_envelope())).unwrap();
}

#[test]
fn guard_ignores_wire_headers() {
    let spoofed = charge_envelope().with_headers([
        (HTTP_CLIENT_TOKEN_HEADER.to_string(), "ct".to_string()),
        (HTTP_IDEMPOTENCY_KEY_HEADER.to_string(), "ik".to_string()),
    ]);
    assert_eq!(
        verify_dispatch_invariants(spoofed).unwrap_err(),
        missing("memory", "create_charge")
    );
}

#[test]
fn http_inject_stamps_headers_without_io() {
    let adapter = MemoryAdapter::new();
    let mut envelope = verified(charge_envelope(), "ct-1", "ik-1");
    assert!(envelope.envelope().headers.is_empty());
    adapter.inject_idempotency_token(&mut envelope).unwrap();
    let headers = &envelope.envelope().headers;
    assert_eq!(headers.get(HTTP_CLIENT_TOKEN_HEADER).unwrap(), "ct-1");
    assert_eq!(headers.get(HTTP_IDEMPOTENCY_KEY_HEADER).unwrap(), "ik-1");
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn inject_does_not_invent_tokens() {
    let mut http = verify_dispatch_invariants(read_only(charge_envelope())).unwrap();
    MemoryAdapter::new()
        .inject_idempotency_token(&mut http)
        .unwrap();
    assert!(http.envelope().headers.is_empty());

    let mut aws = verify_dispatch_invariants(read_only(run_instances_envelope(json!({})))).unwrap();
    assert_eq!(
        AwsStyleAdapter
            .inject_idempotency_token(&mut aws)
            .unwrap_err(),
        missing("aws-style", "run_instances")
    );
}

#[test]
fn aws_payload_only_inject_passes_kernel_guard() {
    let mut envelope = verified(
        run_instances_envelope(json!({"InstanceType": "t4g.nano"})),
        "ct-aws-1",
        "ik-aws-1",
    );
    AwsStyleAdapter
        .inject_idempotency_token(&mut envelope)
        .unwrap();
    assert!(envelope.envelope().headers.is_empty());
    assert_eq!(envelope.envelope().payload["ClientToken"], "ct-aws-1");
}

#[test]
fn aws_inject_rejects_payload_that_cannot_carry_token() {
    let mut envelope = verified(run_instances_envelope(json!("not-an-object")), "ct", "ik");
    assert!(matches!(
        AwsStyleAdapter
            .inject_idempotency_token(&mut envelope)
            .unwrap_err(),
        AdapterError::ProviderMapping { .. }
    ));
}

#[test]
fn dispatch_runs_full_order_and_executes() {
    let adapter = MemoryAdapter::new();
    let dispatched = dispatch(&adapter, charge_envelope(), "ct-5", "ik-5").unwrap();
    assert_eq!(dispatched.output.unwrap(), json!({"id": "ch_ct-5"}));
    assert_eq!(
        dispatched
            .envelope
            .envelope()
            .headers
            .get(HTTP_CLIENT_TOKEN_HEADER)
            .unwrap(),
        "ct-5"
    );
    assert!(adapter.remote.borrow().contains_key("ct-5"));
}

#[test]
fn dispatch_rejects_before_execute() {
    let adapter = MemoryAdapter::new();
    assert_eq!(
        dispatch(&adapter, charge_envelope(), "", "ik").unwrap_err(),
        AdapterError::EmptyClientToken
    );
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn dispatch_stops_when_inject_fails() {
    let err = dispatch(
        &AwsStyleAdapter,
        run_instances_envelope(json!("not-an-object")),
        "ct",
        "ik",
    )
    .unwrap_err();
    assert!(matches!(err, AdapterError::ProviderMapping { .. }));
}

#[test]
fn dropped_response_keeps_envelope_for_probe() {
    let adapter = MemoryAdapter::dropping_responses();
    let dispatched = dispatch(&adapter, charge_envelope(), "ct-6", "ik-6").unwrap();
    assert!(matches!(
        dispatched.output,
        Err(AdapterError::Execution { .. })
    ));
    let probe = adapter.verification_probe(dispatched.envelope.envelope());
    assert_eq!(probe.outcome, ProbeOutcome::Applied);
}

#[test]
fn probe_is_read_only_and_reports_absent() {
    let adapter = MemoryAdapter::new();
    let stamped = stamp_kernel_tokens(charge_envelope(), "ct-2", "ik-2").unwrap();
    let result = adapter.verification_probe(&stamped);
    assert_eq!(result.outcome, ProbeOutcome::Absent);
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn probe_keys_on_kernel_token_not_headers() {
    let adapter = MemoryAdapter::new();
    adapter
        .remote
        .borrow_mut()
        .insert("ct-3".into(), json!({"id": "ch_1"}));
    let stamped = stamp_kernel_tokens(charge_envelope(), "ct-3", "ik-3").unwrap();
    assert!(stamped.headers.is_empty());
    let result = adapter.verification_probe(&stamped);
    assert_eq!(result.outcome, ProbeOutcome::Applied);
    assert_eq!(result.provider_state, json!({"id": "ch_1"}));
}

#[test]
fn compensation_is_registered_not_executed() {
    let adapter = MemoryAdapter::new();
    let stamped = stamp_kernel_tokens(charge_envelope(), "ct-4", "ik-4").unwrap();
    let handle = adapter.register_compensation(&stamped).unwrap();
    assert_eq!(handle.inverse_operation, "undo_create_charge");
    assert_eq!(handle.idempotency_key, "ik-4");
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn compensation_fails_closed_without_tokens() {
    assert_eq!(
        MemoryAdapter::new()
            .register_compensation(&charge_envelope())
            .unwrap_err(),
        missing("memory", "create_charge")
    );
    assert_eq!(
        AwsStyleAdapter
            .register_compensation(&run_instances_envelope(json!({})))
            .unwrap_err(),
        missing("aws-style", "run_instances")
    );
}
