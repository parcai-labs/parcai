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
- **ADR-005 (Step Log Storage):** The WAL is an append-only step log in SQLite (local) or Postgres (server). Each step is recorded as PENDING before dispatch and resolved to COMMITTED or FAILED. The step log doubles as the action-level audit trail, including attempts blocked by policy. (Adopted 2026-10-02 from the MVP Spec.)
- **ADR-006 (Key Derivation):** Two hashes per action. The idempotency key is `hash(run_id + step_id + tool_name + canonical_json(args) + target_resource_urn)`, so a retry of the same step reuses its key and a deliberate repeat in a new step gets a new one. The in-flight action hash omits `step_id`, so an identical mutation re-issued in a new step is flagged as a likely duplicate (policy: Debt-010). Canonical JSON normalizes key order and whitespace only; detecting reworded duplicates is out of MVP scope. (Adopted 2026-10-02.)

---

## 3. Active Technical Debt & Edge-Case Radar
- **Debt-001:** Split-brain mitigation strategy when distributed resource leases expire during in-flight LLM calls.
- **Debt-002:** Formalize the "Search-and-Destroy" tag probe contract when external provider state is indeterminate after dropped connections.
- **Debt-003:** Progressive tool masking schema definition for multi-step agent DAGs.
- **Debt-004:** Synthetic lease/lock fallbacks for legacy third-party APIs that do not support native idempotency tokens.
- **Debt-005:** Compensation timing. Inverse payloads can need provider-assigned IDs (e.g. EC2 `InstanceId`) that only exist after dispatch, but registering only after dispatch leaves a crash window with an uncompensated side-effect. Candidate: register a pending handle keyed by `client_token` before dispatch, resolve its identity from the response or `ProbeResult.provider_state`. Must be settled before `AwsResourceAdapter`. The MVP Spec assumes this candidate ("crash-safe registration"); it remains a candidate until settled here.
- **Debt-006:** Adapter trust tiers. `VerifiedEnvelope` proves the guard ran, not that an adapter sends what was verified, so trust follows authorship, not language. Planned split: **trusted** adapters (first-party or reviewed, in-process Rust) may send directly, which providers with request signing such as AWS need; **untrusted** adapters (community/customer, any language) run sandboxed (WASM or isolated process) with no network access, only build the request, and the runtime checks it (e.g., token present) and sends it. MVP ships the trusted tier only; add the sandboxed tier before accepting third-party adapters.
- **Debt-007:** Benchmark model pin. `claude-3-5-sonnet-20241022` is likely retired, which would make the Reference Benchmark Standard unreproducible. Owner decision needed on a replacement pin before `tests/failure_benchmark.rs` runs against a live model.
- **Debt-008 (proposal):** Adapter capability declarations, so weak adapters fail safe. Each adapter declares whether its provider honors idempotency tokens, supports probing, and supports compensation per operation; the kernel derives policy from it (no idempotency → no automatic retry; no probe → indeterminate outcomes escalate to a human; no compensation → approval required before dispatch).
- **Debt-009 (proposal):** Supervision ADR. Define runtime feedback to the agent as structured tool results only (never prompt edits, per ADR-001), and harness process termination after repeated rejected calls.
- **Debt-010:** Duplicate match policy. When the in-flight action hash (ADR-006) matches an earlier in-flight or committed action from a different step, should the runtime return the earlier receipt or require confirmation? Must be settled during Action Hashing. *Proposal 2026-10-05, awaiting owner acceptance:* a committed match is not dispatched and returns the earlier receipt marked "not executed"; an in-flight match returns "already in flight"; an intentional exact repeat requires owner approval through the irreversible-action sign-off path (a model reply is not approval); the blocked attempt is logged as BLOCKED and excluded from duplicate matching.
- **Debt-011:** Secret redaction. The step log stores canonical tool arguments (`args_json`), which can include secrets. Decide redaction before the Audit CLI displays them.
- **Debt-012 (proposal):** Run, session, and step model. *Leaning 2026-10-05:* a **session** is one harness connection and is transient; a **run** is runtime-owned and durable, and one or more sessions attach to it; a **step** is one tool call within a run. The runtime issues `run_id` and step IDs (per-run counter); harness-supplied IDs (`agent_id`, LangGraph `thread_id`, MCP session ID) are audit labels only and never feed keys. The first run opens automatically on a session's first call. Tasks are not an MVP concept. Open: (a) resume token: the runtime issues an unguessable token per run, which the harness's connection code returns in transport metadata (never tool arguments) to reattach after reconnect; the runtime cannot force a harness to keep it, so correctness must not depend on it; (b) whether MCP's HTTP session resumption can carry it (check current spec); (c) whether to ship a local connector that stores it (likely post-MVP).
- **Debt-013 (proposal):** Reconnect duplicates. A harness that reconnects without the resume token and resends a mutation starts a new run, so the mutation gets new keys and is dispatched again (the blind duplicate charge case). Candidate for MVP: a cross-run duplicate check on `action_hash` for the same client credential within a time window. Owner decision needed on adopting it and on the window length.
- **Debt-014 (proposal):** Adapter-derived resource URNs. Add `ResourceAdapter::resource_urn(operation, args)` returning a canonical URN (normalized case and form) or a new `AdapterError::UnresolvableTarget`; unresolvable calls are rejected before dispatch and logged as BLOCKED. Creates name the container (repo, AWS account and region). URN format not yet defined. Amends the signed-off SPI, so it needs review and sign-off.
- **Debt-015:** Rollback trigger and scope. The spec says compensation unwinds "when a workflow fails" but not who decides that; a failed step is not a failed workflow, and a disconnect may be a reconnect. *Leaning:* rollback is always explicit (harness request or a person in the Audit CLI) and scoped to "everything after step N" in a run; the compensation stack is never unwound automatically. Startup recovery only probes PENDING steps.
- **Debt-016 (proposal):** Credential custody. The runtime's guarantees hold only if every side effect goes through it; a harness or agent that also holds provider credentials (Stripe, AWS) can bypass dispatch entirely. Candidate invariant: the runtime holds provider credentials and harnesses never receive them.

---

## 4. Immediate Backlog (MVP Sprint)
- [x] **SPI Core (v1):** Implement `ResourceAdapter` trait in `src/adapter.rs` (`inject_idempotency_token`, `execute`, `verification_probe`, `register_compensation`) and the kernel dispatch path in `src/dispatch.rs`. *Owner signed off 2026-10-02. Planned amendments: Debt-005 (compensation timing), Debt-006 (adapter trust tiers), Debt-008 (capability declarations).*
- [ ] **CI and Test Layers (agreed 2026-10-05):** GitHub Actions workflow running `cargo fmt --check`, `cargo clippy -- -D warnings`, and `cargo test` on push and pull request. Unit tests live in-module (`#[cfg(test)]`) for pure logic; integration tests live in `tests/` against real SQLite files and fake adapters.
- [ ] **Action Hashing:** Implement in-flight semantic action hash ring in `src/hashing.rs` (key derivation per ADR-006; settle Debt-010). *Design note 2026-10-05:* not a consistent-hashing ring; `src/hashing.rs` only derives values (SHA-256 over length-prefixed fields with per-value domain tags; canonical JSON sorts keys and strips whitespace only), and the step log is the lookup. Blocked on Debt-010, Debt-012, Debt-014.
- [ ] **Step Log:** Append-only step log per ADR-005 (SQLite first, Postgres option), written around `dispatch`, with duplicate-call caching from committed or in-flight keys. *Proposed schema 2026-10-05, awaiting owner acceptance:* tables `runs`, `steps` (status PENDING, COMMITTED, FAILED, or BLOCKED; `duplicate_of`; `agent_id` label), and `step_attempts` (EXECUTE and PROBE rows within one step); partial unique indexes on `idempotency_key` (rows not BLOCKED) and `action_hash` (PENDING or COMMITTED), which also settle concurrent identical calls on Postgres; triggers forbid DELETE, attempt edits, and any status change other than one PENDING-to-final transition. Ghost retries add attempts to the same step.
- [ ] **Pre-Dispatch Policy:** Extend the kernel guard from token checks to policy: phase gating, approval/lease for operations adapters mark destructive, approval when no compensation is registrable, and throttling of repeated rejected calls. Rejections return to the harness as structured tool results.
- [ ] **Reference Adapter:** Implement concrete `AwsResourceAdapter` in `src/adapters/aws.rs`.
- [ ] **Failure Benchmark:** Wire `tests/failure_benchmark.rs` contrasting vanilla agent harnesses vs. runtime transactional rollback.
- [ ] **MCP Server:** Expose the runtime to harnesses as an MCP server wrapping real tools and publishing the phase-allowed tool set.
- [ ] **Loop Detection:** Sliding-window detector (tool name + argument hash) returning structured intercept errors.
- [ ] **Audit CLI:** CLI or local dashboard for step status and the audit log.

---

## 5. Session Log & Deltas

Log each session on the local calendar date. Work done before 06:00 local time is appended to the previous day's entry.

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

### [2026-10-02] - MVP Spec Revision & Reconciliation
- **Problem:** The MVP Spec (Google Doc "AI Agent Runtime MVP - 4-6 Week Product Specification") had drifted from this ledger: Python ABC adapters, a three-phase SPI, developer-written compensations as the default, key derivation without `step_id`, an extra suspend/resume feature, conversation-history pruning that crossed ADR-001, and no pre-dispatch policy.
- **Precedence (refines the 2026-09-30 two-tier model):** The MVP Spec owns scope (what is in and out of the MVP, milestones). This ledger owns invariants, ADRs, debt, backlog, and state. On a technical conflict, the ledger wins; scope changes are made in the spec and logged here.
- **Decisions (owner-approved):**
  - Dropped "Async Tool Suspension & Callback Primitives" from the MVP. Suspending and resuming agent execution is harness/workflow-engine territory. Replaced by **pending action tracking** (post-MVP): long-running side effects stay PENDING, resolve by probe or webhook, and keep their compensation on the stack.
  - MVP is three features: idempotency/probing/lost-response reconciliation; step log and LIFO compensation; pre-dispatch policy and guardrails.
  - Compensation defaults to adapter-supplied inverses per provider operation; developers may override or add their own.
  - Adopted ADR-005 (SQLite/Postgres step log) and ADR-006 (key derivation); opened Debt-010 (duplicate match policy).
  - MVP integration is the MCP server. Python client SDK and LangGraph interceptor are post-MVP untrusted clients.
  - Out of MVP: payload pointerizing, distributed leases, agent termination, sandboxed/non-Rust adapters, reworded-duplicate detection, conversation-history pruning (never in scope, per ADR-001).
- **Shipped:** Rewrote the spec in place to match the ledger (four-phase Rust SPI, kernel-owned guard, policy, milestones aligned to the backlog, toned-down claims). The previous text is in the doc's version history.
- **Next Actions:** Unchanged from the previous entry, except item 1: the Google Docs MCP is now connected, but pushing the repo to a remote is still outstanding.
- **Decision (owner-approved):** The canonical MVP Spec is now `docs/MVP_SPEC.md`, converted from the revised Google Doc. The Google Doc is a non-canonical copy; edit the repo file, not the doc.
- **Tooling:** `.cursor/rules/runtime-core.mdc` now has agents read both `PROJECT_LEDGER.md` and `docs/MVP_SPEC.md` at session start, states the precedence rule, and forbids building post-MVP or out-of-scope features without owner direction.
- **Next Actions:**
  1. **Remind owner at session start:** push the repo to a remote; the ledger and spec exist only on the local machine.
  2. Implement in-flight semantic action hash ring in `src/hashing.rs` (design discussion first; settle Debt-010).
  3. Resolve Debt-005, then implement `AwsResourceAdapter` in `src/adapters/aws.rs`.
  4. Decide Debt-007 (benchmark pin), then wire `tests/failure_benchmark.rs`.

### [2026-10-03] - GitHub Remote
- **Decision (owner-approved):** Host the repo on GitHub, not Cursor Origin. Origin was considered and declined; GitHub remains reachable by Cursor agents, including cloud agents and Bugbot.
- **Shipped:** Private repo `https://github.com/wllipar/agent-runtime`. `main` tracks `origin/main`.
- **Next Actions:**
  1. Implement in-flight semantic action hash ring in `src/hashing.rs` (design discussion first; settle Debt-010).
  2. Resolve Debt-005, then implement `AwsResourceAdapter` in `src/adapters/aws.rs`.
  3. Decide Debt-007 (benchmark pin), then wire `tests/failure_benchmark.rs`.

### [2026-10-04] - Gemini Doc Review
- **Decision (owner-approved, corrected):** `docs/MVP_SPEC.md` remains the canonical MVP spec. Google Gemini suggests changes and maintains the Google Doc daily: https://docs.google.com/document/d/1zmfn4eeXisRljL9YYfZT8KzRyJPz3ZTd_w2kOdtRss0. At the start of every Cursor agent session, compare that doc to the local `docs/MVP_SPEC.md` and report agreement or disagreement with each suggested change. Do not apply a suggestion to `docs/MVP_SPEC.md` unless the owner accepts it. `PROJECT_LEDGER.md` remains canonical for invariants, ADRs, debt, backlog, and state.
- **Shipped:** Corrected the Google Doc opening and `.cursor/rules/runtime-core.mdc`, which had compared the doc to the ledger.
- **Next Actions:**
  1. Implement in-flight semantic action hash ring in `src/hashing.rs` (design discussion first; settle Debt-010).
  2. Resolve Debt-005, then implement `AwsResourceAdapter` in `src/adapters/aws.rs`.
  3. Decide Debt-007 (benchmark pin), then wire `tests/failure_benchmark.rs`.

### [2026-10-05] - Session Start, Gemini Doc Comparison
- **Comparison:** Read Gemini's Google Doc against `docs/MVP_SPEC.md`. No body, scope, or milestone changes. `docs/MVP_SPEC.md` unchanged.
- **Difference (opening only):** The Google Doc preamble, dated Revised 2026-10-04, states that `docs/MVP_SPEC.md` is canonical, that Gemini maintains the doc, and that Cursor reviews it each session. It says the doc "covers" MVP scope and drops "scope changes are made here and logged in the ledger." The canonical spec still says Revised 2026-10-02, that it "owns" MVP scope, and that scope changes are made in the spec and logged here.
- **Judgment:** Agree the preamble belongs on the non-canonical Google Doc. Disagree with copying it into `docs/MVP_SPEC.md`, changing "owns" to "covers", dropping the scope-change sentence, or bumping the spec's revision date. The Drive file title still says "4-6 Week"; the body and the canonical spec say 6 weeks. Disagree with widening the timeline; the Drive title is stale metadata.
- **Design discussion (Action Hashing and Step Log):** No code written. Proposed the Debt-010 policy and the step log schema (both awaiting acceptance; see Debt-010 and the Step Log backlog item). Worked through who supplies run IDs, URNs, and task boundaries, and concluded the harness supplies only a tool name and arguments. Recorded the open items as Debt-011 through Debt-016.
- **Decision (owner-agreed):** Add CI and two test layers (backlog item "CI and Test Layers").
- **Positioning check:** Reviewed another model's "why harnesses can't do this" write-up. Agreed on fate-sharing and lost-response probing. Rejected as overclaims: leases on every call (post-MVP), automatic rollback on worker death (Debt-015), solved synthetic idempotency (Debt-004 open), and stripping tool schemas from the context window (violates ADR-001). It also missed credential custody (Debt-016).
- **Plan:** Draft implementation plan "Action hashing and step log" exists in Cursor plans but predates the run/session/step model and the decision to drop tasks; revise it before building.
- **Next Actions:**
  1. Owner decisions: accept or revise the Debt-010 policy and the Step Log schema; settle the run/session/step model and resume token (Debt-012); decide the reconnect duplicate window (Debt-013); review the `resource_urn` SPI amendment (Debt-014); confirm explicit, step-scoped rollback (Debt-015); decide on credential custody as an invariant (Debt-016).
  2. Revise the implementation plan to match those decisions, then add CI and test layers.
  3. Implement in-flight semantic action hash ring in `src/hashing.rs` (settle Debt-010 first), then the Step Log.
  4. Resolve Debt-005, then implement `AwsResourceAdapter` in `src/adapters/aws.rs`.
  5. Decide Debt-007 (benchmark pin), then wire `tests/failure_benchmark.rs`.
