//! Agent runtime.
//!
//! This crate is the ADR-001 execution environment. It mediates side-effect
//! dispatch and state recovery. It does not format prompts or call the LLM.

pub mod adapter;
pub mod adapters;
pub use adapters::upstream::failure_from_upstream_transport;
pub mod cli;
pub mod compensation;
pub mod control;
pub mod db;
pub mod dispatch;
pub mod hashing;
pub mod proxy;
pub mod tools;
pub mod unwind;

pub use adapter::{
    resolve_resource_urn, stamp_idempotency_token, stamp_standard_http_headers,
    verify_dispatch_invariants, AdapterError, CompensationHandle, DispatchEnvelope,
    PendingCompensation, ProbeOutcome, ProbeResult, ResourceAdapter, VerifiedEnvelope,
    HTTP_IDEMPOTENCY_KEY_HEADER,
};
pub use cli::{confirmed, CliCommand};
pub use compensation::{
    resolve_compensation, CompensationEntry, CompensationError, CompensationLog, CompensationStack,
    IrreversibleCompensation,
};
pub use control::{
    encode_control, encode_error, encode_report, encode_severed, listen, ControlCommand,
};
pub use db::{
    AbortOutcome, AttemptKind, DbError, DuplicateMatch, FilamentSummary, OperatorResolution,
    ParcaiDb, PolicyOutcome, StepAttemptRecord, StepInsert, StepRecord, StepSink, StepStatus,
    WouldHaveBlockedSummary,
};
pub use dispatch::{dispatch, CompensationStatus, Dispatched};
pub use hashing::{
    action_hash, canonical_json, idempotency_token, ActionTarget, CanonicalArgs,
    CanonicalJsonError, FilamentId, StepId,
};
pub use unwind::{
    plan_unwind, unwind_close, unwind_filament, unwind_outcome, unwind_progress_path, PivotPass,
    ProgressCursor, UnwindPlan, UnwindReport, UnwindRequest,
};
