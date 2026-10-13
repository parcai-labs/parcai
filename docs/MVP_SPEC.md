# AI Agent Execution Runtime: 4-Week MVP Product Specification

> **Status:** Revised 2026-10-11. This document owns MVP scope: what is in and out of the MVP, and the milestones. Invariants, architecture decisions (ADRs), the backlog, and current state live in [`PROJECT_LEDGER.md`](../PROJECT_LEDGER.md). Where the two conflict on a technical decision, the ledger wins; scope changes are made here and logged in the ledger.

## Executive Summary

This document defines the scope and delivery plan for the AI Agent Execution Runtime MVP. The runtime is written in Rust. It sits beneath agent harnesses and mediates every side effect an agent takes on external systems. It blocks damage before dispatch, makes retries safe, keeps an action-level audit trail, and automatically undoes what can be undone.

## 1. Problem Statement & Value Proposition

Current agent frameworks (LangGraph, CrewAI, naive ReAct loops, MCP clients) manage prompts, workflow graphs, and in-memory checkpoints. They lack transactional boundaries and safety controls for external tool calls.

When a tool call mutates a third-party service (Stripe, AWS, GitHub, Jira) and a later step fails or the connection drops, or the agent simply chooses the wrong action:

- **Blind retries:** retries run blindly, duplicating resources or double-charging accounts.
- **State desynchronization:** the orchestrator's state no longer matches real-world state.
- **Unresolved side effects:** rolling back an in-memory checkpoint does not undo external side effects.
- **Destructive actions:** nothing stops an agent from taking an irreversible action it should not take, such as deleting a production database.

**Value proposition:** a model-agnostic runtime that sits under any harness, without rewriting the agent, and:

- Blocks damage before dispatch: approval for destructive operations, and no irreversible action without sign-off.
- Makes every side effect safe to retry, using client-side idempotency tokens and verification probes that adapters supply per provider.
- Records every attempted action, including blocked ones, in an append-only audit log.
- Automatically undoes what can be undone, using compensations that adapters supply per provider operation, including for actions the developer never anticipated.

### Differentiation

Durable-execution systems such as Temporal and Restate already provide retries, sagas, and event histories. They require rebuilding the agent as a workflow, leave idempotency and compensation for each developer to hand-write, and trust the calling code. This runtime differs in three ways:

- **No rewrite:** it sits under any harness, primarily as an MCP server whose tools are backed by adapters that call provider APIs directly.
- **Provider safety built in:** adapters supply idempotency, probing, and compensation per provider operation, instead of every team writing them for every API.
- **Untrusted caller:** the agent is treated as untrusted, so the runtime can gate, block, or terminate it.

## 2. Core Mechanisms

### 2.1 Deterministic Idempotency (MVP)

- **Mechanism:** the runtime stamps one idempotency token on every side-effecting action before dispatch. Adapters write it wherever each provider expects it (for example, Stripe's `Idempotency-Key` header, the AWS `ClientToken` body field, or resource tags).
- **Invariant:** no side-effecting request reaches a provider without the idempotency token. The check runs on the runtime's single dispatch path, and adapters cannot skip it.
- **Key derivation:** `hash(run_id + step_id + adapter_id + operation + canonical_json(args) + target_resource_urn)`. Including the step ID means a retry of the same step reuses its token, while a deliberate repeat in a new step gets a new token and is not blocked by the provider.

### 2.2 In-Flight Action Hashing & Duplicate Detection (MVP)

- **Mechanism:** the runtime also hashes each action by caller instead of by run and step: `hash(credential_id + adapter_id + operation + canonical_json(args) + target_resource_urn)`, and tracks which hashes are in flight or committed within a time window the operator configures per operation.
- **Invariant:** when the same caller re-issues an identical mutation in a new step, or in a new run after a reconnect, the runtime flags it as a likely duplicate and applies policy instead of silently dispatching it. A committed match returns the earlier receipt without executing; an in-flight match is reported as already in flight; an intentional repeat needs owner approval.
- **Limits:** canonical JSON (RFC 8785) normalizes key order, whitespace, and number formatting only. Any other change to a value, including punctuation, produces a different hash. Detecting reworded duplicates is out of scope for the MVP.

### 2.3 Zero-Token Ghost Retries (MVP)

- **Mechanism:** transient transport faults (HTTP 429, 502, 503, 504, connection resets, read timeouts) are handled inside the runtime with jittered exponential backoff.
- **Invariant:** a retry happens only when it is safe, meaning the request carries an idempotency token the provider honors, or a verification probe confirms the first attempt did not apply. Raw transport errors are not shown to the agent, so the model never spends tokens re-planning around a network blip.

### 2.4 Pre-Dispatch Policy (MVP) & Phase-Based Tool Masking (post-MVP)

- **Mechanism (MVP):** every call passes a policy check on the single dispatch path. Operations that adapters mark destructive require approval, and actions with no registrable compensation require sign-off.
- **Observe-only mode (MVP):** the operator can set each operation to observe-only. The runtime still stamps the idempotency token, runs the guard, and writes the step log, but nothing is blocked: a call that policy would block, including a duplicate or an irreversible action, is dispatched anyway and flagged in the log as "would have blocked." Teams can adopt the runtime with no change to what their agent does, see what it would have caught, and turn on enforcement per operation. Enforcing is the default; observe-only is opt-in, per operation or for the whole deployment, and the default is a single setting that is easy to change. An operator moves an operation to enforcing by changing the config, which takes effect on restart (ledger Debt-020).
- **Feedback (MVP):** rejections return to the harness as structured tool results (for example, "blocked: requires approval"), never as edits to the prompt or conversation.
- **Phase gating (post-MVP):** tools not allowed in the current phase are rejected at dispatch. Who defines the phases and how they change is undecided (ledger Debt-003).
- **Masking (post-MVP):** the runtime publishes the allowed tool set for the current phase (for example, through its MCP tool list). The harness decides which tool schemas the model sees. Hiding tools reduces token use and bad attempts, but it is not a security boundary; enforcement at dispatch is.

### 2.5 Loop Detection & Supervision (post-MVP)

- **Mechanism:** track a sliding window of recent tool calls (tool name plus argument hash) and flag repeats above a threshold, for example 3 identical failing calls in a window of 5.
- **Invariant:** cycling calls are intercepted with a structured runtime error before they burn token budget. Repeated rejected calls can also escalate to terminating the agent process.

### 2.6 Payload Pointerizing (post-MVP)

- **Mechanism:** tool responses above a size threshold (for example, more than 1,500 tokens or large tables) are stored in an ephemeral object store (`blob://runtime-scratchpad/{run_id}/{tool_call_id}`). The tool result carries a compact descriptor and schema summary instead.
- **Boundary:** the runtime only shapes tool results. It does not prune or rewrite conversation history, which belongs to the harness.

### 2.7 Distributed Resource Leases (post-MVP)

- **Mechanism:** TTL-backed locks on shared external targets (`lock:{provider}:{resource_urn}`).
- **Invariant:** concurrent agents (for example, a triage bot and a deployment agent) cannot race on the same external entity. Locks are released on terminal execution or rollback. Lease expiry during an in-flight call is an open problem (ledger Debt-001).

### 2.8 Pending Action Tracking (post-MVP)

- **Mechanism:** long-running side effects (cloud provisioning, batch jobs) are recorded as PENDING and resolved later by probing or provider webhooks. Their compensation stays on the stack until they resolve, so a rollback still covers them.
- **Boundary:** the runtime tracks the side effect's state and reports it. Whether the agent waits is the harness's decision. Suspending and resuming agent execution is out of scope (it replaces the earlier "Async Tool Suspension & Callback Primitives" feature).

## 3. Target Persona & Integrations

- **Primary target:** engineers building production agent workflows with LangGraph, CrewAI, or direct LLM tool calling (OpenAI, Anthropic) whose agents change state in external systems.
- **MVP integration:** the runtime is an MCP server that hosts the tools itself; each tool is backed by an adapter that calls the provider API directly (not a proxy to other MCP servers), so harnesses adopt the runtime without code changes and the runtime controls the published tool list.
- **Credential custody:** the runtime holds the provider credentials (Stripe, AWS, GitHub) and harnesses never receive them. The runtime's guarantees apply only to calls routed through it. The operator must remove or restrict any provider credentials the agent already has, and turn off the harness's own built-in tools that do the same things; the runtime cannot enforce this itself.
- **After the MVP:** a Python client SDK and a LangGraph tool interceptor. Both are untrusted clients of the Rust runtime, not part of it.

## 4. MVP Scope (4 Weeks)

The MVP is exactly the three features below, delivered on the milestones in Section 6. Everything marked post-MVP in Section 2, and everything in Section 7, is out of scope.

### Feature 1: Idempotency, Probing & Lost-Response Reconciliation

- **Idempotency token:** derived and stamped by the runtime before dispatch (Section 2.1).
- **Step log check before dispatch:** if a call with the same token or action hash already committed or is in flight, the runtime returns the recorded result instead of re-executing.
- **Lost-response reconciliation:** after a timeout or dropped connection, the adapter probes the provider with the idempotency token to tell "never executed" from "succeeded but the response was lost" before any retry.

### Feature 2: Step Log & LIFO Compensation

- **Step log:** an append-only log in SQLite that records PENDING, COMMITTED, and FAILED for each step, written before dispatch. It doubles as the action-level audit trail, including blocked attempts.
- **Adapter-supplied compensation:** adapters define the inverse of each provider operation (for example, `RunInstances` to `TerminateInstances`, `create_branch` to `delete_branch`, charge to refund). Developers can override these or add compensations for their own operations.
- **Crash-safe registration:** a pending compensation is recorded before dispatch and completed with provider-assigned identifiers (for example, an EC2 instance ID) from the response or a probe, so a crash between the action and its registration cannot leave a side effect with no undo.
- **Rollback:** when a workflow fails, the runtime unwinds compensations in LIFO order, dispatching each one through the same guarded path.
- **Idempotent teardown:** compensations are safe to repeat and clean up by tag or workflow ID, so resources that are already gone do not cause cascading failures.
- **Irreversible actions:** operations with no compensation (sent emails, payments to outside parties) require approval before dispatch instead of relying on rollback.

### Feature 3: Pre-Dispatch Policy & Guardrails

- Approval for destructive operations and sign-off for irreversible ones (Section 2.4).
- Transient-error handling with safe retries only (Section 2.3).
- Observe-only mode, set per operation (Section 2.4).
- Low overhead: the runtime must add little latency to an agent's calls. Read-only calls skip compensation recording. The overhead on mutating calls is measured against a target (added runtime time per call, excluding the provider's response time: p99 of 2 ms or less for read-only calls and 15 ms or less for mutating calls) and reported in the failure benchmark.

## 5. Architecture & Data Flow

### 5.1 Execution Flow

1. **Interception:** the harness forwards the model's tool call to the runtime, through its MCP server or a client SDK.
2. **Policy and logging:** the runtime checks policy, records the step as PENDING in the step log with its idempotency token, and records a pending compensation.
3. **Stamp and guard:** the runtime stamps the token and runs the dispatch guard. Nothing proceeds without passing it.
4. **Inject:** the adapter writes the token onto the provider request.
5. **Execute:** the adapter sends the request, and the step becomes COMMITTED or FAILED.
6. **Reconcile:** if the outcome is unknown, the adapter probes the provider using the token, and the runtime decides whether a retry is safe.
7. **Rollback:** if the workflow fails, the runtime unwinds compensations in LIFO order.
8. **Result:** the harness receives the result, or a structured refusal or error, as a tool result. Every step is in the audit log.

### 5.2 Provider Adapter Interface (SPI)

The runtime is written in Rust and contains no provider-specific API logic. Each provider is a `ResourceAdapter` (a Rust trait) that implements four phases:

- **Token injection (`inject_idempotency_token`):** write the runtime's idempotency token onto the provider request (a header, a body field, or a tag), converting its shape if the provider requires. No network I/O, and never invents tokens.
- **Execution (`execute`):** perform the side effect. The only phase allowed to change remote state, and it accepts only a request that passed the runtime guard.
- **Verification probe (`verification_probe`):** read remote state by idempotency token after a lost response, without changing it.
- **Compensation registration (`register_compensation`, `resolve_compensation`):** describe the inverse action for the LIFO stack before dispatch, then complete it with provider-assigned identifiers from the response or a probe. The adapter does not run it; the runtime dispatches it through the same guarded path.

Each adapter also declares a stable adapter ID and derives the URN of the resource each call targets (`resource_urn`); the runtime rejects calls whose target cannot be resolved, and URNs outside the adapter's namespace.

The pre-dispatch guard and the dispatch order belong to the runtime, not to adapters, so no adapter can skip them. The guard produces a verified request type that only the runtime can create, and execution accepts nothing else; the Rust compiler enforces this for in-process adapters.

#### Package Distribution

- **`agent-runtime` (Rust crate):** the dispatch path, step log, compensation stack, policy, and the adapter interface. No provider dependencies.
- **Provider adapters:** a separate crate per provider (for example, AWS, Stripe, GitHub).
- **Client SDKs:** Python first, TypeScript later. They talk to the runtime and are untrusted clients of it.

#### Adapter Adoption Strategy (the Terraform playbook)

- **Phase 1 (MVP):** a first-party AWS reference adapter. Stripe and GitHub adapters follow, and are simulated by mock providers in the MVP failure benchmark.
- **Phase 2 (Community):** third parties write adapters against the interface. These untrusted adapters run sandboxed (WASM or an isolated process) with no network access; they only build requests, and the runtime checks and sends them.
- **Phase 3 (Vendor custody):** as adoption grows, API vendors maintain their own adapters.

## 6. Delivery Milestones (4 Weeks)

### Week 1: Dispatch Path, Step Log & Idempotency

- Rust adapter interface and guarded dispatch path (done 2026-10-02, signed off as SPI Core v1).
- Idempotency token generation and action hashing (implemented, pending review).
- Append-only step log in SQLite, with duplicate-call caching.
- CI and test layers.

### Week 2: Compensation, Probing & AWS Adapter

- Crash-safe compensation registration (implemented 2026-10-10, pending review) and the LIFO rollback loop.
- Lost-response reconciliation and ghost retries.
- AWS reference adapter.

### Week 3: MCP Server & Pre-Dispatch Policy

- MCP server integration.
- Pre-dispatch policy: approval for destructive operations and sign-off for irreversible ones.
- Observe-only mode per operation.
- A plain dump of the step log for status and audit.

### Week 4: Failure Benchmark, Demo & Documentation

- Failure benchmark covering duplicate charges, lost responses, uncompensated side effects, and rate-limit storms, using mock Stripe and GitHub providers.
- Latency overhead measurement for read and mutating calls, reported with the benchmark results.
- Vanilla agent demo.
- Documentation, sample repository, and developer demo.

## 7. Out of Scope for the MVP

- Suspending and resuming agent execution (durable sleep, webhook rehydration). This is harness and workflow-engine territory; only pending action tracking (Section 2.8) is planned, after the MVP.
- Pruning or rewriting conversation history.
- Detecting reworded duplicate actions.
- Payload pointerizing, distributed resource leases, and agent process termination.
- Sandboxed third-party adapters and adapters in languages other than Rust.
- Protection for native tools (local actions such as file operations and shell commands). Planned after the MVP.
- Phase gating and phase-based tool masking (Section 2.4), demoting a persistently failing tool by removing it from the published tool set, and throttling an agent that keeps making rejected calls. These are planned after the MVP (ledger backlog, Debt-003, Debt-009).
- Loop detection (Section 2.5).
- A Postgres step log (SQLite only in the MVP).
- An audit CLI or dashboard (a plain step-log dump ships instead).
- Python client SDK and LangGraph interceptor.
