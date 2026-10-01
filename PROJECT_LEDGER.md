<!-- filepath: PROJECT_LEDGER.md -->
# Project Ledger: AI Runtime Engine

## 1. Locked Invariants
- **Deterministic Idempotency:** Client-side idempotency keys (`ClientToken`, `Idempotency-Key`) required for all side-effecting operations prior to dispatch.
- **Pluggable SPI Architecture:** Decoupled `ResourceAdapter` interface for all external tool/cloud providers (modeled after Terraform provider lifecycle).
- **Zero-Token Ghost Retries:** Transient infrastructure/network faults must be retried at the transport layer without re-prompting the LLM or burning context tokens.
- **Saga Orchestration:** Use LIFO compensation stacks for rollback rather than 2PC or distributed saga transactions across non-deterministic LLM outputs.
- **State Hygiene:** In-flight semantic action hashing for deduplication; dynamic tool masking based on state machine phase; context payload pointerizing for large blobs.

---

## 2. Settled ADRs (Architecture Decision Records)
- **ADR-001 (Runtime Boundary):** Define the runtime as a low-level orchestration and failure-prevention harness sitting between the agent cognitive loop and external APIs (analogous to Docker/V8), not a high-level agent framework (LangGraph/CrewAI).
- **ADR-002 (Provider Decoupling):** Implemented an SPI adapter contract (`ResourceAdapter`) to prevent provider-specific failure logic from polluting core state orchestration.

---

## 3. Active Technical Debt & Edge-Case Radar
- **Debt-001:** Split-brain mitigation strategy when distributed resource leases expire during in-flight LLM calls.
- **Debt-002:** Formalize the "Search-and-Destroy" tag probe contract when external provider state is indeterminate after dropped connections.
- **Debt-003:** Progressive tool masking schema definition for multi-step agent graphs.

---

## 4. Session Log & Deltas

### [2026-09-30] - Architecture Primitives & Context Setup
- **Decisions:** Established two-tier documentation model: formal MVP Spec (static source of truth) vs. Project Ledger (dynamic state machine).
- **Tooling:** Standardized on Cursor rules (`.cursor/rules/*.mdc`) and repo-level markdown ledger for LLM context injection.
- **Next Actions:**
  1. Commit `PROJECT_LEDGER.md` to repository root.
  2. Implement abstract base class for `ResourceAdapter` SPI in `src/runtime/adapter.py`.
  3. Wire in-flight semantic action hashing cache.