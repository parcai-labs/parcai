# Project Ledger: AI Runtime Engine

## 1. Locked Invariants
- **Kernel Language:** The runtime kernel is **Rust**. Ownership, `Result`, and the absence of GC are part of how WAL ordering, lease timers, in-flight hash rings, and LIFO compensation stay correct under concurrency and crash. Harness and benchmark *drivers* may be any language and remain untrusted clients (ADR-001).
- **Deterministic Idempotency:** Client-side idempotency keys (`ClientToken`, `Idempotency-Key`) required for all side-effecting operations prior to network dispatch.
- **Pluggable SPI Architecture:** Decoupled `ResourceAdapter` trait for external providers, strictly defining four phases: token injection, execution, verification probing, and compensation registration. Execution is the only phase allowed to mutate remote state, and it accepts only an envelope that passed the kernel guard (amended 2026-10-02; previously three phases).
- **Single Dispatch Path:** All side-effects reach providers through the kernel `dispatch` function, in locked order: stamp tokens → `verify_dispatch_invariants` → inject → execute. The compiler enforces the guard: only `verify_dispatch_invariants` can create the `VerifiedEnvelope` that `execute` requires.
- **Zero-Token Ghost Retries:** Transient infrastructure and transport network faults must retry at the runtime layer without re-prompting the LLM or burning context tokens.
- **Saga Orchestration:** Use deterministic LIFO compensation stacks for rollback rather than 2PC or distributed transactions across non-deterministic LLM tool loops.
- **State Hygiene:** In-flight semantic action hashing for deduplication; phase-based tool masking; context payload pointerizing for large blobs. *Clarified 2026-10-02 per ADR-001:* the runtime **enforces** masking by rejecting out-of-phase calls at dispatch and **publishes** the allowed tool set (e.g., via its MCP tool list); the harness decides which tool schemas the model sees. Hiding tools is an efficiency measure, not a security fence.
- **Reference Benchmark Standard:** Standardized on Claude 3.5 Sonnet (`claude-3-5-sonnet-20241022`) for deterministic reproduction in adversarial failure suites.

---

## 2. Settled ADRs (Architecture Decision Records)
- **ADR-001 (Core Architectural Boundary: Runtime vs. Harness):**
  - **The Law:** This project is strictly an **Agent Runtime**, NOT an **Agent Harness**.
  - **Agent Harness (Application-Space Driver):** Governs cognitive loops, prompt formatting, tool schema serialization, and conversational state in volatile memory (e.g., LangGraph, CrewAI, AutoGen). We do not build or replace this layer.
  - **Agent Runtime (OS-Level Execution Environment):** Sits beneath the application harness to govern non-deterministic side-effects across external systems. It enforces write-ahead logging (WAL), distributed resource leases, deterministic client-side idempotency injection, LIFO saga compensation stacks, and zero-token ghost retries.
  - **Design Consequence:** The runtime treats the agent harness as an untrusted client application. It never touches conversational prompts, token generation, or persona definitions; it only mediates side-effect dispatch and state recovery.
- **ADR-002 (Provider Decoupling):** Implemented an SPI adapter contract (`ResourceAdapter`) modeled after Terraform provider lifecycles to isolate provider-specific API quirks from core runtime orchestration. Adapters own wire format and provider I/O; the kernel owns idempotency tokens, the pre-dispatch guard, and dispatch order.
- **ADR-003 (Failure Benchmark Suite):** Standardized on `tests/failure_benchmark.rs` simulating 4 core failures: blind duplicate charges, lost connections/indeterminate states, uncompensated side-effects, and rate-limit storms. Vanilla harness comparison drivers (including Python) are clients of the kernel, not kernel code.
- **ADR-004 (Kernel Language):** The runtime kernel is implemented in Rust (`agent-runtime` crate). Python (or other harness languages) is permitted only on the untrusted client side of ADR-001.

---

## 3. Active Technical Debt & Edge-Case Radar
- **Debt-001:** Split-brain mitigation strategy when distributed resource leases expire during in-flight LLM calls.
- **Debt-002:** Formalize the "Search-and-Destroy" tag probe contract when external provider state is indeterminate after dropped connections.
- **Debt-003:** Progressive tool masking schema definition for multi-step agent DAGs.
- **Debt-004:** Synthetic lease/lock fallbacks for legacy third-party APIs that do not support native idempotency tokens.
- **Debt-005:** Compensation timing. Inverse payloads can need provider-assigned IDs (e.g. EC2 `InstanceId`) that only exist after dispatch, but registering only after dispatch leaves a crash window with an uncompensated side-effect. Candidate: register a pending handle keyed by `client_token` before dispatch, resolve its identity from the response or `ProbeResult.provider_state`. Must be settled before `AwsResourceAdapter`.
- **Debt-006:** Adapter trust tiers. `VerifiedEnvelope` proves the guard ran, not that an adapter sends what was verified, so trust follows authorship, not language. Planned split: **trusted** adapters (first-party or reviewed, in-process Rust) may send directly, which providers with request signing such as AWS need; **untrusted** adapters (community/customer, any language) run sandboxed (WASM or isolated process) with no network access, only build the request, and the runtime checks it (e.g., token present) and sends it. MVP ships the trusted tier only; add the sandboxed tier before accepting third-party adapters.
- **Debt-007:** Benchmark model pin. `claude-3-5-sonnet-20241022` is likely retired, which would make the Reference Benchmark Standard unreproducible. Owner decision needed on a replacement pin before `tests/failure_benchmark.rs` runs against a live model.
- **Debt-008 (proposal):** Adapter capability declarations, so weak adapters fail safe. Each adapter declares whether its provider honors idempotency tokens, supports probing, and supports compensation per operation; the kernel derives policy from it (no idempotency → no automatic retry; no probe → indeterminate outcomes escalate to a human; no compensation → approval required before dispatch).
- **Debt-009 (proposal):** Supervision ADR. Define runtime feedback to the agent as structured tool results only (never prompt edits, per ADR-001), and harness process termination after repeated rejected calls.

---

## 4. Immediate Backlog (MVP Sprint)
- [x] **SPI Core (v1):** Implement `ResourceAdapter` trait in `src/adapter.rs` (`inject_idempotency_token`, `execute`, `verification_probe`, `register_compensation`) and the kernel dispatch path in `src/dispatch.rs`. *Owner signed off 2026-10-02. Planned amendments: Debt-005 (compensation timing), Debt-006 (adapter trust tiers), Debt-008 (capability declarations).*
- [ ] **Action Hashing:** Implement in-flight semantic action hash ring in `src/hashing.rs`.
- [ ] **Pre-Dispatch Policy:** Extend the kernel guard from token checks to policy: phase gating, approval/lease for operations adapters mark destructive, approval when no compensation is registrable, and throttling of repeated rejected calls. Rejections return to the harness as structured tool results.
- [ ] **Reference Adapter:** Implement concrete `AwsResourceAdapter` in `src/adapters/aws.rs`.
- [ ] **Failure Benchmark:** Wire `tests/failure_benchmark.rs` contrasting vanilla agent harnesses vs. runtime transactional rollback.

---

## 5. Session Log & Deltas

### [2026-09-30] - Architecture Primitives & Context Setup
- **Decisions:** Established two-tier documentation model: formal MVP Spec (static source of truth) vs. Project Ledger (dynamic state machine).
- **Tooling:** Standardized on `.cursor/rules/runtime-core.mdc` and repo-level markdown ledger for LLM context injection.
- **Next Actions:**
  1. Commit `PROJECT_LEDGER.md` to repository root.
  2. Implement `ResourceAdapter` SPI trait in `src/adapter.rs`.
  3. Wire in-flight semantic action hashing cache.

### [2026-10-01] - SPI Contract & Benchmark Alignment
- **Decisions:** Formulated 3-phase `ResourceAdapter` contract, locked ADR-001 Runtime vs. Harness boundary, and locked Claude 3.5 Sonnet for failure reproduction benchmarks.
- **Tooling:** Automated 6:30 AM daily runtime intelligence digest scanning arXiv and GitHub issues (LangGraph, CrewAI, AutoGen, MCP).

### [2026-10-01] - Kernel Language Correction (ADR-004)
- **Decisions:** Locked Rust as the runtime kernel. Removed Python SPI paths (`.py` ABC, `src/runtime/adapter.py`) that had been inferred from an untrusted harness demo, not from the invariants.
- **Shipped:** `ResourceAdapter` trait in `src/adapter.rs` with `DispatchEnvelope`, `ProbeResult`, and `CompensationHandle`. Contract tests in `tests/adapter_contract.rs`.
- **Guard:** `require_idempotency_headers` rejects side-effecting dispatch without `ClientToken` and `Idempotency-Key`.
- **Next Actions:**
  1. Implement in-flight semantic action hash ring in `src/hashing.rs`.
  2. Implement concrete `AwsResourceAdapter` in `src/adapters/aws.rs`.
  3. Wire `tests/failure_benchmark.rs`.

### [2026-10-02] - SPI Revision: Kernel Tokens vs. Wire Format
- **Problem:** The pre-dispatch guard checked HTTP header names (`ClientToken`, `Idempotency-Key`) on `DispatchEnvelope.headers`, leaking one wire format into the kernel (ADR-002). It was also an overridable trait method.
- **Shipped (pending sign-off):**
  - `DispatchEnvelope` carries private `client_token` / `idempotency_key` fields, set only via `stamp_kernel_tokens` (rejects empty/whitespace). `headers` is adapter wire metadata only.
  - `verify_dispatch_invariants` is a free function, not on `ResourceAdapter`, so adapters cannot override it.
  - `inject_idempotency_token(envelope)` takes no token args; it maps kernel tokens onto the wire, must not invent tokens, and returns `ProviderMapping` if the wire shape cannot carry them.
  - HTTP header names live only in `stamp_standard_http_headers`.
  - Contract tests cover an HTTP-header adapter and an AWS-style payload adapter (12 tests).
- **Locked dispatch order:** kernel stamps → `verify_dispatch_invariants` → adapter inject → dispatch.
- **Deferred:** Compensation timing (Debt-005). `register_compensation` signature unchanged.
- **Next Actions:**
  1. Owner sign-off on SPI Core.
  2. Implement in-flight semantic action hash ring in `src/hashing.rs`.
  3. Resolve Debt-005, then implement `AwsResourceAdapter` in `src/adapters/aws.rs`.
  4. Wire `tests/failure_benchmark.rs`.

### [2026-10-02] - Execute Phase & Enforced Dispatch Path
- **Problem:** `verify_dispatch_invariants` was correct but never called: the crate had no dispatch path, and the trait had no method that sends requests, so real adapters would have done I/O outside the guard.
- **Decision (owner-approved):** Amended the locked SPI invariant from three phases to four by adding **Execute**.
- **Shipped (pending sign-off):**
  - `verify_dispatch_invariants` now consumes a `DispatchEnvelope` and returns a `VerifiedEnvelope`, which nothing else can construct (checked by a `compile_fail` doctest).
  - `inject_idempotency_token(&mut VerifiedEnvelope)` may edit only payload and headers, not the envelope's identity or tokens.
  - `execute(&VerifiedEnvelope)` is the only phase allowed to mutate remote state. It must not retry internally; retries are the runtime's decision after a probe.
  - `src/dispatch.rs`: `dispatch()` runs stamp → guard → inject → execute. An outer `Err` means rejected before any I/O; an inner `Err` in `Dispatched::output` means execution was attempted, and the envelope is returned for probing.
  - New `AdapterError::Execution` variant. 16 contract tests, including a dropped-connection case where the probe finds the action applied.
- **Not yet built:** WAL logging around dispatch, ghost-retry policy using the outer/inner error split, provider/adapter mismatch check.

### [2026-10-02] - Positioning & Open Design Items
- **Positioning (vs. Temporal/Restate):** Durable execution, sagas, and event-history audit trails already exist there. Our differentiators: (1) sits under any harness without rewriting the agent; (2) adapters supply idempotency, probing, and compensation per provider operation, so actions the developer never anticipated are still safe; (3) the caller is treated as untrusted and can be gated, blocked, or killed. Lead the pitch with pre-dispatch damage prevention and the action-level audit trail; automatic compensation is the safety net.
- **Integration path:** Present the runtime to harnesses as an MCP server wrapping real tools, so harnesses adopt it without code changes and the runtime controls the published tool list.
- **Adapter-quality ideas (unscheduled):** Reusable conformance test kit with a fault-injecting fake provider; kernel-side checks on adapter output (token present in built request, provider matches adapter); declarative config adapters for simple REST APIs; adapter generation from OpenAPI specs.
- **Recorded:** Tool-masking clarification (State Hygiene), Debt-006 through Debt-009, Pre-Dispatch Policy backlog item.
- **Sign-off:** Owner signed off SPI Core as v1 (commit `e37b2c2`). Debt-005, Debt-006, and Debt-008 are expected to amend the trait; amendments follow the same review-then-sign-off process.
- **Next Actions:**
  1. **Remind owner at session start:** the repo has no remote, so this ledger exists only on the local machine. Push to a remote before relying on it as the source of truth. Optionally connect the Google Docs MCP for a read-only summary generated from this ledger.
  2. Implement in-flight semantic action hash ring in `src/hashing.rs` (design discussion first).
  3. Resolve Debt-005, then implement `AwsResourceAdapter` in `src/adapters/aws.rs`.
  4. Decide Debt-007 (benchmark pin), then wire `tests/failure_benchmark.rs`.
