//! Contract tests for the ResourceAdapter SPI (ADR-002).
//!
//! Runtime-owned invariants (token, guard, dispatch order, URN form) are checked
//! against two wire shapes: HTTP headers and AWS-style payload fields.

use std::cell::RefCell;
use std::collections::HashMap;

use parcai::{
    dispatch, resolve_resource_urn, stamp_idempotency_token, stamp_standard_http_headers,
    verify_dispatch_invariants, AdapterError, CompensationEntry, CompensationError,
    CompensationHandle, CompensationLog, CompensationStack, CompensationStatus, DispatchEnvelope,
    Dispatched, PendingCompensation, ProbeOutcome, ProbeResult, ResourceAdapter, StepSink,
    VerifiedEnvelope, HTTP_IDEMPOTENCY_KEY_HEADER,
};
use serde_json::{json, Value};

/// HTTP-style adapter: the token goes on the wire as a header.
///
/// With `drop_response`, execution applies the side-effect but reports a
/// failure, simulating a connection lost after the provider committed.
struct MemoryAdapter {
    remote: RefCell<HashMap<String, Value>>,
    drop_response: bool,
    urn_override: Option<String>,
    /// Respond without the provider-assigned id, so the undo cannot be completed.
    bare_response: bool,
    /// Register a compensation keyed by the wrong token.
    bad_action_token: bool,
    /// The operation has no inverse, such as sending an email.
    irreversible: bool,
}

impl MemoryAdapter {
    fn new() -> Self {
        Self {
            remote: RefCell::new(HashMap::new()),
            drop_response: false,
            urn_override: None,
            bare_response: false,
            bad_action_token: false,
            irreversible: false,
        }
    }

    fn irreversible() -> Self {
        Self {
            irreversible: true,
            ..Self::new()
        }
    }

    fn with_bare_response() -> Self {
        Self {
            bare_response: true,
            ..Self::new()
        }
    }

    fn with_bad_action_token() -> Self {
        Self {
            bad_action_token: true,
            ..Self::new()
        }
    }

    fn dropping_responses() -> Self {
        Self {
            drop_response: true,
            ..Self::new()
        }
    }

    fn returning_urn(urn: &str) -> Self {
        Self {
            urn_override: Some(urn.into()),
            ..Self::new()
        }
    }
}

impl ResourceAdapter for MemoryAdapter {
    fn adapter_id(&self) -> &str {
        "memory"
    }

    fn resource_urn(&self, operation: &str, args: &Value) -> Result<String, AdapterError> {
        if let Some(urn) = &self.urn_override {
            return Ok(urn.clone());
        }
        let account = args["account"]
            .as_str()
            .ok_or_else(|| AdapterError::UnresolvableTarget {
                adapter_id: self.adapter_id().into(),
                operation: operation.into(),
                detail: "args.account is required".into(),
            })?;
        Ok(format!("memory:{}:charges", account.to_lowercase()))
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
            .get(HTTP_IDEMPOTENCY_KEY_HEADER)
            .cloned()
            .ok_or(AdapterError::Execution {
                adapter_id: self.adapter_id().to_string(),
                detail: "wire request has no Idempotency-Key header".into(),
            })?;
        let record = if self.bare_response {
            json!({})
        } else {
            json!({"id": format!("ch_{token}")})
        };
        self.remote.borrow_mut().insert(token, record.clone());
        if self.drop_response {
            return Err(AdapterError::Execution {
                adapter_id: self.adapter_id().to_string(),
                detail: "connection reset after send".into(),
            });
        }
        Ok(record)
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        let Some(token) = envelope.idempotency_token() else {
            return ProbeResult {
                outcome: ProbeOutcome::Indeterminate,
                resource_ref: envelope.resource_ref.clone(),
                provider_state: Value::Null,
                detail: "probe without idempotency token".into(),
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
    ) -> Result<PendingCompensation, AdapterError> {
        if self.irreversible {
            return Err(AdapterError::Irreversible {
                adapter_id: self.adapter_id().to_string(),
                operation: envelope.operation.clone(),
            });
        }
        let token = envelope
            .idempotency_token()
            .ok_or(AdapterError::MissingIdempotencyToken {
                adapter_id: self.adapter_id().to_string(),
                operation: envelope.operation.clone(),
            })?
            .to_string();
        Ok(PendingCompensation {
            action_token: if self.bad_action_token {
                "not-the-token".into()
            } else {
                token
            },
            adapter_id: self.adapter_id().to_string(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: format!("undo_{}", envelope.operation),
            payload: json!({}),
        })
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        let id = outcome["id"]
            .as_str()
            .ok_or_else(|| AdapterError::CompensationUnresolved {
                adapter_id: self.adapter_id().to_string(),
                operation: pending.operation.clone(),
                detail: "outcome has no id".into(),
            })?;
        Ok(CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload: json!({"id": id}),
            idempotency_token: format!("undo-{}", pending.action_token),
        })
    }
}

/// AWS-style adapter: the token goes into the request payload, not headers.
struct AwsStyleAdapter;

impl ResourceAdapter for AwsStyleAdapter {
    fn adapter_id(&self) -> &str {
        "aws-style"
    }

    fn resource_urn(&self, _operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok("aws-style:123456789012:us-east-1:ec2".into())
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        let token = envelope
            .envelope()
            .idempotency_token()
            .ok_or_else(|| AdapterError::MissingIdempotencyToken {
                adapter_id: self.adapter_id().to_string(),
                operation: envelope.envelope().operation.clone(),
            })?
            .to_string();
        let Value::Object(map) = envelope.payload_mut() else {
            return Err(AdapterError::ProviderMapping {
                adapter_id: self.adapter_id().to_string(),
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
    ) -> Result<PendingCompensation, AdapterError> {
        let token = envelope
            .idempotency_token()
            .ok_or(AdapterError::MissingIdempotencyToken {
                adapter_id: self.adapter_id().to_string(),
                operation: envelope.operation.clone(),
            })?
            .to_string();
        Ok(PendingCompensation {
            action_token: token,
            adapter_id: self.adapter_id().to_string(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: "terminate_instances".into(),
            payload: json!({}),
        })
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        let id =
            outcome["InstanceId"]
                .as_str()
                .ok_or_else(|| AdapterError::CompensationUnresolved {
                    adapter_id: self.adapter_id().to_string(),
                    operation: pending.operation.clone(),
                    detail: "outcome has no InstanceId".into(),
                })?;
        Ok(CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload: json!({"InstanceIds": [id]}),
            idempotency_token: format!("undo-{}", pending.action_token),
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

fn verified(envelope: DispatchEnvelope, token: &str) -> VerifiedEnvelope {
    verify_dispatch_invariants(stamp_idempotency_token(envelope, token).unwrap()).unwrap()
}

fn missing(adapter_id: &str, operation: &str) -> AdapterError {
    AdapterError::MissingIdempotencyToken {
        adapter_id: adapter_id.into(),
        operation: operation.into(),
    }
}

#[test]
fn stamp_rejects_empty_token() {
    for token in ["", "   "] {
        assert_eq!(
            stamp_idempotency_token(charge_envelope(), token).unwrap_err(),
            AdapterError::EmptyIdempotencyToken
        );
    }
}

#[test]
fn guard_rejects_unstamped_side_effect() {
    let err = verify_dispatch_invariants(charge_envelope()).unwrap_err();
    assert_eq!(err, missing("memory", "create_charge"));
}

#[test]
fn guard_allows_read_only_without_token() {
    verify_dispatch_invariants(read_only(charge_envelope())).unwrap();
}

#[test]
fn guard_ignores_wire_headers() {
    let spoofed = charge_envelope()
        .with_headers([(HTTP_IDEMPOTENCY_KEY_HEADER.to_string(), "tok".to_string())]);
    assert_eq!(
        verify_dispatch_invariants(spoofed).unwrap_err(),
        missing("memory", "create_charge")
    );
}

#[test]
fn http_inject_stamps_header_without_io() {
    let adapter = MemoryAdapter::new();
    let mut envelope = verified(charge_envelope(), "tok-1");
    assert!(envelope.envelope().headers.is_empty());
    adapter.inject_idempotency_token(&mut envelope).unwrap();
    let headers = &envelope.envelope().headers;
    assert_eq!(headers.len(), 1);
    assert_eq!(headers.get(HTTP_IDEMPOTENCY_KEY_HEADER).unwrap(), "tok-1");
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
fn aws_payload_only_inject_passes_runtime_guard() {
    let mut envelope = verified(
        run_instances_envelope(json!({"InstanceType": "t4g.nano"})),
        "tok-aws-1",
    );
    AwsStyleAdapter
        .inject_idempotency_token(&mut envelope)
        .unwrap();
    assert!(envelope.envelope().headers.is_empty());
    assert_eq!(envelope.envelope().payload["ClientToken"], "tok-aws-1");
}

#[test]
fn aws_inject_rejects_payload_that_cannot_carry_token() {
    let mut envelope = verified(run_instances_envelope(json!("not-an-object")), "tok");
    assert!(matches!(
        AwsStyleAdapter
            .inject_idempotency_token(&mut envelope)
            .unwrap_err(),
        AdapterError::ProviderMapping { .. }
    ));
}

fn run_dispatch<A, L>(
    adapter: &A,
    log: &mut L,
    envelope: DispatchEnvelope,
    token: &str,
) -> Result<Dispatched, AdapterError>
where
    A: ResourceAdapter,
    L: CompensationLog + StepSink,
{
    dispatch(adapter, log, envelope, token, None)
}

#[test]
fn dispatch_runs_full_order_and_executes() {
    let adapter = MemoryAdapter::new();
    let dispatched = run_dispatch(
        &adapter,
        &mut CompensationStack::new(),
        charge_envelope(),
        "tok-5",
    )
    .unwrap();
    assert_eq!(dispatched.output.unwrap(), json!({"id": "ch_tok-5"}));
    assert_eq!(
        dispatched
            .envelope
            .envelope()
            .headers
            .get(HTTP_IDEMPOTENCY_KEY_HEADER)
            .unwrap(),
        "tok-5"
    );
    assert!(adapter.remote.borrow().contains_key("tok-5"));
}

#[test]
fn dispatch_rejects_before_execute() {
    let adapter = MemoryAdapter::new();
    assert_eq!(
        run_dispatch(
            &adapter,
            &mut CompensationStack::new(),
            charge_envelope(),
            ""
        )
        .unwrap_err(),
        AdapterError::EmptyIdempotencyToken
    );
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn dispatch_rejects_envelope_for_another_adapter() {
    let adapter = MemoryAdapter::new();
    assert_eq!(
        run_dispatch(
            &adapter,
            &mut CompensationStack::new(),
            run_instances_envelope(json!({})),
            "tok"
        )
        .unwrap_err(),
        AdapterError::AdapterMismatch {
            envelope: "aws-style".into(),
            adapter: "memory".into(),
        }
    );
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn dispatch_stops_when_inject_fails() {
    let err = run_dispatch(
        &AwsStyleAdapter,
        &mut CompensationStack::new(),
        run_instances_envelope(json!("not-an-object")),
        "tok",
    )
    .unwrap_err();
    assert!(matches!(err, AdapterError::ProviderMapping { .. }));
}

#[test]
fn dropped_response_is_reconciled_without_a_second_charge() {
    // Protects lost-response reconciliation inside dispatch. A dropped execute
    // that already applied is probed by the runtime and returned as success.
    // The caller does not probe, and the charge exists once.
    // Setup: the adapter applies the charge, then reports a connection reset.
    // Success: one remote record, and the tool result is that record.
    let adapter = MemoryAdapter::dropping_responses();
    let dispatched = run_dispatch(
        &adapter,
        &mut CompensationStack::new(),
        charge_envelope(),
        "tok-6",
    )
    .unwrap();
    assert_eq!(dispatched.output.unwrap(), json!({"id": "ch_tok-6"}));
    assert_eq!(adapter.remote.borrow().len(), 1);
}

#[test]
fn probe_is_read_only_and_reports_absent() {
    let adapter = MemoryAdapter::new();
    let stamped = stamp_idempotency_token(charge_envelope(), "tok-2").unwrap();
    let result = adapter.verification_probe(&stamped);
    assert_eq!(result.outcome, ProbeOutcome::Absent);
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn probe_keys_on_runtime_token_not_headers() {
    let adapter = MemoryAdapter::new();
    adapter
        .remote
        .borrow_mut()
        .insert("tok-3".into(), json!({"id": "ch_1"}));
    let stamped = stamp_idempotency_token(charge_envelope(), "tok-3").unwrap();
    assert!(stamped.headers.is_empty());
    let result = adapter.verification_probe(&stamped);
    assert_eq!(result.outcome, ProbeOutcome::Applied);
    assert_eq!(result.provider_state, json!({"id": "ch_1"}));
}

#[test]
fn compensation_is_registered_not_executed() {
    let adapter = MemoryAdapter::new();
    let stamped = stamp_idempotency_token(charge_envelope(), "tok-4").unwrap();
    let pending = adapter.register_compensation(&stamped).unwrap();
    assert_eq!(pending.inverse_operation, "undo_create_charge");
    assert_eq!(pending.action_token, "tok-4");
    assert!(adapter.remote.borrow().is_empty());
}

/// A log that cannot record, as when the step log's database is unavailable.
struct UnavailableLog;

impl CompensationLog for UnavailableLog {
    fn record_pending(&mut self, pending: &PendingCompensation) -> Result<(), CompensationError> {
        Err(CompensationError::Conflict {
            action_token: pending.action_token.clone(),
        })
    }

    fn resolve(&mut self, handle: CompensationHandle) -> Result<(), CompensationError> {
        Err(CompensationError::Unknown {
            action_token: handle.handle_id,
        })
    }

    fn discard(&mut self, action_token: &str) -> Result<(), CompensationError> {
        Err(CompensationError::Unknown {
            action_token: action_token.into(),
        })
    }

    fn record_irreversible(
        &mut self,
        mark: &parcai::IrreversibleCompensation,
    ) -> Result<(), CompensationError> {
        Err(CompensationError::Conflict {
            action_token: mark.action_token.clone(),
        })
    }

    fn retract_irreversible(&mut self, action_token: &str) -> Result<(), CompensationError> {
        Err(CompensationError::Unknown {
            action_token: action_token.into(),
        })
    }

    fn settle_irreversible(
        &mut self,
        mark: &parcai::IrreversibleCompensation,
    ) -> Result<(), CompensationError> {
        Err(CompensationError::Conflict {
            action_token: mark.action_token.clone(),
        })
    }
}

impl StepSink for UnavailableLog {}

#[test]
fn dispatch_resolves_compensation_from_the_response() {
    let adapter = MemoryAdapter::new();
    let mut stack = CompensationStack::new();
    let dispatched = run_dispatch(&adapter, &mut stack, charge_envelope(), "tok-7").unwrap();
    let CompensationStatus::Resolved(handle) = &dispatched.compensation else {
        panic!("expected resolved, got {:?}", dispatched.compensation);
    };
    assert_eq!(handle.payload, json!({"id": "ch_tok-7"}));
    assert_eq!(
        stack.get("tok-7"),
        Some(&CompensationEntry::Resolved(handle.clone()))
    );
}

#[test]
fn dispatch_does_not_execute_when_compensation_cannot_be_recorded() {
    let adapter = MemoryAdapter::new();
    let err = run_dispatch(&adapter, &mut UnavailableLog, charge_envelope(), "tok-8").unwrap_err();
    assert!(matches!(err, AdapterError::CompensationNotRecorded { .. }));
    assert!(adapter.remote.borrow().is_empty());
}

#[test]
fn dispatch_rejects_a_compensation_keyed_by_the_wrong_token() {
    let adapter = MemoryAdapter::with_bad_action_token();
    let mut stack = CompensationStack::new();
    let err = run_dispatch(&adapter, &mut stack, charge_envelope(), "tok-9").unwrap_err();
    assert!(matches!(err, AdapterError::CompensationNotRecorded { .. }));
    assert!(adapter.remote.borrow().is_empty());
    assert!(stack.entries().is_empty());
}

#[test]
fn irreversible_call_is_dispatched_with_nothing_to_unwind() {
    // Protects the 2026-10-22 decision that a missing inverse must not block
    // the call. Sending an email has no undo. Human approval stays in the harness.
    // Setup: the adapter reports the operation irreversible.
    // Success: the provider has the send, and the compensation stack is empty.
    let adapter = MemoryAdapter::irreversible();
    let mut stack = CompensationStack::new();
    let envelope = DispatchEnvelope::new(
        "memory",
        "send_email",
        "mail/outbox",
        json!({"to": "a@example.com"}),
    );
    let dispatched = run_dispatch(&adapter, &mut stack, envelope, "tok-email").unwrap();
    assert!(dispatched.output.is_ok());
    assert_eq!(dispatched.compensation, CompensationStatus::Irreversible);
    assert_eq!(adapter.remote.borrow().len(), 1);
    assert!(matches!(
        stack.get("tok-email"),
        Some(parcai::CompensationEntry::Irreversible(_))
    ));
}

#[test]
fn read_only_dispatch_registers_no_compensation() {
    let adapter = MemoryAdapter::new();
    let mut stack = CompensationStack::new();
    let dispatched =
        run_dispatch(&adapter, &mut stack, read_only(charge_envelope()), "tok-10").unwrap();
    assert_eq!(dispatched.compensation, CompensationStatus::NotRequired);
    assert!(stack.entries().is_empty());
}

#[test]
fn dropped_response_resolves_compensation_from_the_probe() {
    // Protects Debt-005 after a lost response: dispatch probes, and when the
    // action applied it completes the pending undo from the probe state.
    // Setup: execute applies the charge and drops the response.
    // Success: the stack holds one resolved undo for that charge, and no
    // second charge was created.
    let adapter = MemoryAdapter::dropping_responses();
    let mut stack = CompensationStack::new();
    let dispatched = run_dispatch(&adapter, &mut stack, charge_envelope(), "tok-11").unwrap();
    let CompensationStatus::Resolved(handle) = &dispatched.compensation else {
        panic!("expected resolved, got {:?}", dispatched.compensation);
    };
    assert_eq!(handle.payload, json!({"id": "ch_tok-11"}));
    assert_eq!(stack.pending().count(), 0);
    assert_eq!(adapter.remote.borrow().len(), 1);
}

#[test]
fn unresolvable_compensation_stays_pending_after_execution() {
    let adapter = MemoryAdapter::with_bare_response();
    let mut stack = CompensationStack::new();
    let dispatched = run_dispatch(&adapter, &mut stack, charge_envelope(), "tok-12").unwrap();
    assert!(dispatched.output.is_ok());
    assert!(matches!(
        dispatched.compensation,
        CompensationStatus::Unresolved {
            error: AdapterError::CompensationUnresolved { .. },
            ..
        }
    ));
    assert!(matches!(
        stack.get("tok-12"),
        Some(CompensationEntry::Pending(_))
    ));
}

#[test]
fn failed_inject_discards_the_pending_compensation() {
    let mut stack = CompensationStack::new();
    let err = run_dispatch(
        &AwsStyleAdapter,
        &mut stack,
        run_instances_envelope(json!("not-an-object")),
        "tok-13",
    )
    .unwrap_err();
    assert!(matches!(err, AdapterError::ProviderMapping { .. }));
    assert!(matches!(
        stack.get("tok-13"),
        Some(CompensationEntry::Discarded(_))
    ));
}

#[test]
fn aws_style_compensation_gets_instance_id_after_dispatch() {
    let mut stack = CompensationStack::new();
    let dispatched = run_dispatch(
        &AwsStyleAdapter,
        &mut stack,
        run_instances_envelope(json!({"InstanceType": "t4g.nano"})),
        "tok-14",
    )
    .unwrap();
    let CompensationStatus::Resolved(handle) = dispatched.compensation else {
        panic!("expected resolved");
    };
    assert_eq!(handle.inverse_operation, "terminate_instances");
    assert_eq!(handle.payload, json!({"InstanceIds": ["i-test"]}));
}

#[test]
fn compensation_fails_closed_without_token() {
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

#[test]
fn resource_urn_is_normalized_by_adapter() {
    let urn = resolve_resource_urn(
        &MemoryAdapter::new(),
        "create_charge",
        &json!({"account": "Acct_1"}),
    )
    .unwrap();
    assert_eq!(urn, "memory:acct_1:charges");
    assert_eq!(
        resolve_resource_urn(&AwsStyleAdapter, "run_instances", &json!({})).unwrap(),
        "aws-style:123456789012:us-east-1:ec2"
    );
}

#[test]
fn unresolvable_target_is_rejected() {
    assert!(matches!(
        resolve_resource_urn(&MemoryAdapter::new(), "create_charge", &json!({})),
        Err(AdapterError::UnresolvableTarget { .. })
    ));
}

#[test]
fn runtime_rejects_urn_outside_adapter_namespace() {
    for urn in [
        "aws:123:ec2",
        "memoryx:acct",
        "memory",
        "memory:",
        "memory:  ",
    ] {
        assert!(
            matches!(
                resolve_resource_urn(
                    &MemoryAdapter::returning_urn(urn),
                    "create_charge",
                    &json!({})
                ),
                Err(AdapterError::UnresolvableTarget { .. })
            ),
            "{urn}"
        );
    }
}
