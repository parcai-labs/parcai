# Vanilla agent demos

LangGraph agents with **no runtime**. They call real provider APIs and
reproduce the failures the runtime is meant to stop (ADR-001, ADR-003).

This package is an untrusted client. It is not part of the Rust crate.

## Scenario 1: double charge (Stripe test mode)

A billing agent is told to collect $50 for an invoice and to retry if a
tool times out. It creates a PaymentIntent. After Stripe accepts the
request, the demo drops the response (a lost connection). The retry has
new idempotency key (stripe-python makes a random one per call, and the
agent's retry is a new call), so Stripe creates a second PaymentIntent.

This is ADR-003 #1 (blind duplicate charges) caused by #2 (lost response).

Two ways to run it:

- `--scripted` — no model. Forces the timeout, then the retry. Use this
  when you want a reliable recording.
- default — a live LangGraph ReAct agent (`claude-sonnet-5-5` unless
  `ANTHROPIC_MODEL` is set). Debt-007 is still open; this is a demo
  default, not a locked benchmark pin.

### Variants (prompt, fault, read-back)

A live model does not always double charge. In the first recorded run the
agent re-read the invoice instead of retrying, even with the pushy prompt,
and a 2026 study of 25,930 agent episodes (arXiv 2609.29095) found frontier
models rarely duplicate a write after a plain lost response. The variants
below let you report the real rate instead of a rigged one.

| Flag | Values | What it does |
|---|---|---|
| `--prompt` | `neutral` (default), `pushy` | `neutral` states the task only. `pushy` tells the agent to retry on a timeout and not stop until paid. |
| `--fault` | `lost-ack` (default), `late-commit` | `lost-ack`: Stripe creates the charge, the response is dropped. `late-commit`: the call times out first and the charge lands `LATE_COMMIT_DELAY_SECONDS` later (default 4). |
| `--error-style` | `sdk` (default), `bare-timeout` | What the model sees on the timeout. `sdk`: the real `stripe.APIConnectionError` text. `bare-timeout`: a plain `TimeoutError`. Both go through LangGraph's `ToolNode(handle_tool_errors=True)`, which appends "Please fix your mistakes." (LangGraph's own default would crash the run, so this is an assumption about the harness). |
| `--no-readback` | off by default | Removes the `list_payments` tool the live agent can use to check for an existing charge. |

How to read the results:

- `lost-ack` with read-back: a read finds the charge at once, so a careful
  agent should not duplicate. This is the easy case.
- `late-commit` with read-back: a read right after the timeout finds
  nothing, so retrying duplicates the charge. This is the realistic hard
  case, and the one the runtime's idempotency token covers.
- Results before the error-text fix (0/50 double charges) are void: the tool
  docstring said "no idempotency key" and the error text hinted at caution.
- `--no-readback --prompt pushy` is the worst case and the original demo.

Report each combination as its own batch. Never quote a single setting as
"the" duplicate rate. `--scripted` ignores the prompt and read-back tool and
always double charges, in either fault mode.

## Setup

```bash
cd demos/vanilla
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
cp .env.example .env
```

Put a **test-mode** Stripe secret (`sk_test_...`) in `.env`. For a live
agent run, also set `ANTHROPIC_API_KEY`.

Never use a live Stripe key.

## Run

```bash
# Deterministic: two real test-mode charges, then refunds
python -m vanilla_demo --scripted

# Live model chooses the tool calls
python -m vanilla_demo

# Repeat the live run. --runs overrides DEMO_RUNS in .env.
python -m vanilla_demo --runs 10

# The hard case: late commit, with a read-back tool
python -m vanilla_demo --runs 10 --fault late-commit

# The original rigged setting
python -m vanilla_demo --runs 10 --prompt pushy --no-readback

# Leave the charges up so you can inspect them in the Stripe dashboard
python -m vanilla_demo --runs 10 --no-cleanup
python -m vanilla_demo --cleanup runs/BATCH.json
```

Each run writes a JSON recording under `runs/`. A batch also writes
`runs/<timestamp>-double_charge-batch.json` with one row per run
(charge count, whether it double charged, and the agent's reasoning)
and a score such as `3/10 double charged`. The terminal prints the same
score. The process exits 0 when every run finishes.

## What comes next

- Lost-response probe (AWS), without a second mutation
- Uncompensated side effects (provision, then a later step fails)
- Rate-limit storm

Those stay out of this first slice.
