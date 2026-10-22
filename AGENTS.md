# Repository Guidelines & Architecture

## Advisory Stance

# Advisory Stance

- Pair every criticism with a committed recommendation. Say what you would do, not only what is wrong.
- Give numbers, and label each one: sourced (with the source), estimated, or assumed.
- Offer ideas the owner did not ask for as proposals, clearly marked, and never act on them without approval.
- Be as bold with solutions as with criticism. "I don't know of one" is not an answer without a best candidate and its numbers.
- Keep answers short. Do not overstate evidence; say what is unverified.

---

## Preflight

# Pre-flight

Before creating a commit, opening a PR, or pushing:

1. `cargo fmt --check`
2. `cargo clippy --all-targets -- -D warnings`
3. `cargo test`
4. If `demos/vanilla/**` changed: `pytest -q` in `demos/vanilla` (offline; no secrets).

Do not commit or push if any of those fail. Do not skip hooks. If GitHub still rejects the push for missing `workflow` scope, stop and tell the owner to run `gh auth refresh -h github.com -s workflow`.

---

## Runtime Core

# Runtime Core Governance

At the start of every session, read @PROJECT_LEDGER.md in full, then read the MVP Google Doc in full (https://docs.google.com/document/d/1zmfn4eeXisRljL9YYfZT8KzRyJPz3ZTd_w2kOdtRss0). The Google Doc is the source of truth for MVP scope (what is in or out of the MVP, and milestones). Your first job is to call out every disagreement between the Google Doc and `PROJECT_LEDGER.md`. Bias toward editing `PROJECT_LEDGER.md` to match the doc: make the edit and log it with the doc's `revisionId`. Exception: if matching the doc would change a Locked Invariant or a settled ADR, do not edit; call it out and ask the owner first. Quote the doc's own wording when you describe a disagreement, re-read the section instead of relying on earlier ledger summaries, and say what you have not verified. Do not read `docs/MVP_SPEC.md`; it is retired and will be deleted. Do not edit the Google Doc or `docs/MVP_SPEC.md`: your only maintained document is `PROJECT_LEDGER.md`.

Before proposing architecture, modifying code, or executing tasks:
1. **Source of Truth:** Ground all context, API contracts, and active state in `PROJECT_LEDGER.md`. Ground MVP scope (what is in or out of the MVP, and milestones) in the MVP Google Doc. On a technical conflict, the ledger wins; log scope changes you notice in the doc in the ledger.
2. **Invariants:** Strictly adhere to the "Locked Invariants" defined in `PROJECT_LEDGER.md` (e.g., client-side idempotency keys, LIFO saga rollbacks, ResourceAdapter SPI). Do not contradict settled ADRs.
3. **Scope:** Do not build features the Google Doc or the ledger marks post-MVP or out of scope without explicit owner direction.
4. **Execution Priority:** When asked to implement or fix items without explicit direction, pull the top unblocked item from the "Immediate Backlog" in `PROJECT_LEDGER.md`.
5. **Session log dating:** Log session work on the local calendar date. Work done before 06:00 local time is appended to the previous day's entry in `PROJECT_LEDGER.md`.

---

## Runtime Tdd

# Runtime TDD

Dual-track (double-loop) TDD. Track 1 and Track 2 nest: one outer failure scenario, then the smallest inner red-green that makes it pass, then the next scenario. They are not waterfall phases.

Inner-loop production code is the Rust runtime (`src/**/*.rs`, `tests/**/*.rs`). Do not start a greenfield `tests/failure_benchmark.rs`. The pain-side / vanilla outer stories already live in `demos/vanilla/` (owner 2026-10-19).

## Track 1 (outer loop)

One ADR-003 scenario at a time. **Build on `demos/vanilla/`** (existing offline tests and scripted/live drivers). Do not start a second suite from scratch.

ADR-003 map:

1. Blind duplicate charges — already the Stripe vanilla demo + `demos/vanilla/tests/test_offline.py`
2. Lost connection / indeterminate state (Two Generals)
3. Uncompensated side-effects (LIFO rollback)
4. HTTP 429 rate-limit storm
5. Adversarial breakout (mock socket / path-traversal adapter)
6. Prompt-injection pivot with destructive fence (mock `drop_table` or AWS terminate)

The vanilla package is an untrusted client (ADR-001). It shows the failure without the runtime. The matching runtime assertion (probe, no duplicate execute, BLOCKED, LIFO) is a Track 2 test against `dispatch()` in `tests/` (or in-module), using mock adapters. Do not invent a second kernel type, a Tokio IPC loop, or an HTTP interceptor.

No live model until Debt-007 is pinned, except the existing vanilla live-agent path which is a demo default, not the benchmark pin.

## Track 2 (inner loop)

For that one outer scenario, drive production code with the smallest red-green:

1. Write or extend one failing test (in-module `#[cfg(test)]` or `tests/` integration). Run it and confirm it fails for the reason you expect (**red**).
2. Write the minimum production code to make that test pass (**green**).
3. Refactor only while tests stay green. Do not start with production code and add tests afterward.

Repeat until the Track 1 story is covered on both sides (vanilla still fails without the runtime; runtime test is green). Then run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` before claiming the work is done. If `demos/vanilla/**` changed: `pytest -q` in `demos/vanilla` (offline; no secrets).

Keep using the modules that exist: `src/adapter.rs`, `src/dispatch.rs`, `src/hashing.rs`, `src/step_log.rs`, `src/compensation.rs`. Do not scaffold parallel files (`src/traits.rs`, `src/wal.rs`, `KernelRuntime`) for a test that can import these.

Property tests are optional and only for math contracts (canonical JSON / hashing). They do not replace the outer scenario.

## Comments

Each test gets a short English comment at the top stating: what invariant or ADR it protects, what the setup is, and what success looks like. The owner does not read Rust fluently; comments are for them, not for the compiler.

## Catch-up

Work already shipped (SPI, hashing, step log, lost-response loop) is not rewritten. A later vanilla or `tests/` case may only lock it.

---
