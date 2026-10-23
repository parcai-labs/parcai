//! Agent runtime.
//!
//! This crate is the ADR-001 execution environment. It mediates side-effect
//! dispatch and state recovery. It does not format prompts or call the LLM.

pub mod adapter;
pub mod compensation;
pub mod dispatch;
pub mod hashing;
pub mod rewind;
pub mod step_log;

pub use adapter::{
    resolve_resource_urn, stamp_idempotency_token, stamp_standard_http_headers,
    verify_dispatch_invariants, AdapterError, CompensationHandle, DispatchEnvelope,
    PendingCompensation, ProbeOutcome, ProbeResult, ResourceAdapter, VerifiedEnvelope,
    HTTP_IDEMPOTENCY_KEY_HEADER,
};
pub use compensation::{
    resolve_compensation, CompensationEntry, CompensationError, CompensationLog, CompensationStack,
};
pub use dispatch::{dispatch, CompensationStatus, Dispatched};
pub use hashing::{
    action_hash, canonical_json, idempotency_token, ActionTarget, CanonicalArgs,
    CanonicalJsonError, RunId, StepId,
};
pub use rewind::rewind_run;
pub use step_log::{
    AttemptKind, DuplicateMatch, PolicyOutcome, StepAttemptRecord, StepInsert, StepLog,
    StepLogError, StepRecord, StepSink, StepStatus, WouldHaveBlockedSummary,
};
