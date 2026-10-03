//! Agent runtime kernel.
//!
//! This crate is the ADR-001 execution environment. It mediates side-effect
//! dispatch and state recovery. It does not format prompts or call the LLM.

pub mod adapter;
pub mod dispatch;

pub use adapter::{
    stamp_kernel_tokens, stamp_standard_http_headers, verify_dispatch_invariants, AdapterError,
    CompensationHandle, DispatchEnvelope, ProbeOutcome, ProbeResult, ResourceAdapter,
    VerifiedEnvelope, HTTP_CLIENT_TOKEN_HEADER, HTTP_IDEMPOTENCY_KEY_HEADER,
};
pub use dispatch::{dispatch, Dispatched};
