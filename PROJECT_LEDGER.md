<!-- filepath: PROJECT_LEDGER.md -->
# Project Ledger: AI Runtime Engine

## 1. Locked Invariants
- **Deterministic Idempotency:** Client-side idempotency keys (`ClientToken`, `Idempotency-Key`) required for all side-effecting operations prior to network dispatch.
- **Pluggable SPI Architecture:** Decoupled `ResourceAdapter` interface for external providers, strictly defining three phases: token injection, verification probing, and compensation registration.
- **Zero-Token Ghost Retries:** Transient infrastructure and transport network faults must retry at the runtime layer without re-prompting the LLM or burning context tokens.
- **Saga Orchestration:** Use deterministic LIFO compensation stacks for rollback rather than 2PC or distributed transactions across non-deterministic LLM tool loops.
- **State Hygiene:** In-flight semantic action hashing for deduplication; dynamic tool masking based on state machine phase; context payload pointerizing for large blobs.
- **Reference Benchmark Standard:** Standardized on Claude 3.5 Sonnet (`claude-3-5-sonnet-20241022`) for deterministic reproduction in adversarial failure suites.

---

## 2. Settled ADRs (Architecture Decision Records)
- **ADR-001 (Core Architectural Boundary: Runtime vs. Harness):**
  - **The Law:** This project is strictly an **Agent Runtime**, NOT an **Agent Harness**.
  - **Agent Harness (Application-Space Driver):** Governs cognitive loops, prompt formatting, tool schema serialization, and conversational state in volatile memory (e.g., LangGraph, CrewAI, AutoGen). We do not build or replace this layer.
  - **Agent Runtime (OS-Level Execution Environment):** Sits beneath the application harness to govern non-deterministic side-effects across external systems. It enforces write-ahead logging (WAL), distributed resource leases, deterministic client-side idempotency injection, LIFO saga compensation stacks, and zero-token ghost retries.
  - **Design Consequence:** The runtime treats the agent harness as an untrusted client application. It never touches conversational prompts, token generation, or persona definitions; it only mediates side-effect dispatch and state recovery.
- **ADR-002 (Provider Decoupling):** Implemented an SPI adapter contract (`ResourceAdapter`) modeled after Terraform provider lifecycles to isolate provider-specific API quirks from core runtime orchestration.
- **ADR-003 (Failure Benchmark Suite):** Standardized on `test_failure_benchmark.py` simulating 4 core failures: blind duplicate charges, lost connections/indeterminate states, uncompensated side-effects, and rate-limit storms.

---

## 3. Active Technical Debt & Edge-Case Radar
- **Debt-001:** Split-brain mitigation strategy when distributed resource leases expire during in-flight LLM calls.
- **Debt-002:** Formalize the "Search-and-Destroy" tag probe contract when external provider state is indeterminate after dropped connections.
- **Debt-003:** Progressive tool masking schema definition for multi-step agent DAGs.
- **Debt-004:** Synthetic lease/lock fallbacks for legacy third-party APIs that do not support native idempotency tokens.

---

## 4. Immediate Backlog (MVP Sprint)
- [ ] **SPI Core:** Implement abstract base class `ResourceAdapter` in `src/runtime/adapter.py` (`inject_idempotency_token`, `verification_probe`, `register_compensation`).
- [ ] **Action Hashing:** Implement in-flight semantic action hash ring in `src/runtime/hashing.py`.
- [ ] **Reference Adapter:** Implement concrete `AWSResourceAdapter` in `src/runtime/adapters/aws.py`.
- [ ] **Failure Benchmark:** Wire `tests/test_failure_benchmark.py` contrasting vanilla agent harnesses vs. runtime transactional rollback.

---

## 5. Session Log & Deltas

### [2026-09-30] - Architecture Primitives & Context Setup
- **Decisions:** Established two-tier documentation model: formal MVP Spec (static source of truth) vs. Project Ledger (dynamic state machine).
- **Tooling:** Standardized on `.cursor/rules/runtime-core.mdc` and repo-level markdown ledger for LLM context injection.
- **Next Actions:**
  1. Commit `PROJECT_LEDGER.md` to repository root.
  2. Implement abstract base class for `ResourceAdapter` SPI in `src/runtime/adapter.py`.
  3. Wire in-flight semantic action hashing cache.

### [2026-10-01] - SPI Contract & Benchmark Alignment
- **Decisions:** Formulated 3-phase `ResourceAdapter` contract, locked ADR-001 Runtime vs. Harness boundary, and locked Claude 3.5 Sonnet for failure reproduction benchmarks.
- **Tooling:** Automated 6:30 AM daily runtime intelligence digest scanning arXiv and GitHub issues (LangGraph, CrewAI, AutoGen, MCP).