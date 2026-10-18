from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

from vanilla_demo.cleanup import refund_payment_intents, refund_run_file
from vanilla_demo.double_charge import (
    ERROR_STYLES,
    FAULT_MODES,
    PROMPT_STYLES,
    ChargeFault,
    Invoice,
    Scenario,
    explain_outcome,
    format_trace,
    model_label,
    model_provider,
    run_live,
    run_scripted,
    verdict,
)
from vanilla_demo.framework_retry import FRAMEWORK_SCENARIOS, run_framework
from vanilla_demo.record import RunRecorder, write_batch


def _load_env() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    load_dotenv()


def _run_count(cli_runs: int | None) -> int:
    if cli_runs is not None:
        count = cli_runs
    else:
        raw = os.environ.get("DEMO_RUNS", "1")
        try:
            count = int(raw)
        except ValueError as exc:
            raise SystemExit(f"DEMO_RUNS must be an integer, got {raw!r}.") from exc
    if count < 1:
        raise SystemExit("Run count must be at least 1.")
    return count


def _new_invoice(run_index: int) -> Invoice:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")
    return Invoice(
        invoice_id=f"INV-1001-{stamp}-{run_index}",
        amount_cents=5000,
        customer_email="customer@example.com",
        description="Vanilla demo: overdue invoice INV-1001",
    )


def _trace_of(recorder: RunRecorder) -> list[dict]:
    for event in recorder.events:
        if event.get("kind") == "agent_trace":
            return event.get("steps") or []
    return []


def _late_delay() -> float:
    raw = os.environ.get("LATE_COMMIT_DELAY_SECONDS", "4")
    try:
        return float(raw)
    except ValueError as exc:
        raise SystemExit(
            f"LATE_COMMIT_DELAY_SECONDS must be a number, got {raw!r}."
        ) from exc


def _run_double_charge(
    scripted: bool,
    no_cleanup: bool,
    runs: int,
    *,
    fault_mode: str,
    prompt_style: str,
    readback: bool,
    error_style: str,
) -> int:
    print(
        f"Mode: {'scripted (no model)' if scripted else 'live LangGraph agent'}. "
        f"Runs: {runs}. Fault: {fault_mode}. Error: {error_style}. "
        + (
            "Scripted runs ignore the prompt and read-back tool."
            if scripted
            else f"Prompt: {prompt_style}. Read-back tool: {'on' if readback else 'off'}."
        )
    )
    rows = []
    all_payment_intent_ids: list[str] = []

    for index in range(1, runs + 1):
        invoice = _new_invoice(index)
        scenario = Scenario(
            invoice=invoice,
            recorder=RunRecorder(scenario="double_charge", invoice_id=invoice.invoice_id),
            fault=ChargeFault(mode=fault_mode, late_delay_seconds=_late_delay()),
            prompt_style=prompt_style,
            readback=readback,
            error_style=error_style,
        )
        scenario.require_stripe()
        print(f"\nRun {index}/{runs}  {invoice.invoice_id}  ${invoice.amount_cents / 100:.2f}")
        if scripted:
            run_scripted(scenario)
        else:
            run_live(scenario)
        scenario.finish()

        result = verdict(scenario)
        path = scenario.recorder.write(result)
        trace = _trace_of(scenario.recorder)
        why = explain_outcome(
            trace,
            double_charged=result["double_charged"],
            charge_count=result["charge_count"],
            scripted=scripted,
        )
        rendered = format_trace(trace)
        if rendered:
            print(rendered)
        print(f"  result: {result['summary']}")
        print(f"  why: {why}")
        print(f"  recorded {path}")

        all_payment_intent_ids.extend(scenario.recorder.payment_intent_ids)
        rows.append(
            {
                "run": index,
                "invoice_id": invoice.invoice_id,
                "charge_count": result["charge_count"],
                "double_charged": result["double_charged"],
                "payment_intent_ids": scenario.recorder.payment_intent_ids,
                "why": why,
                "trace": trace,
                "record": str(path),
            }
        )

        if not no_cleanup:
            for item in refund_payment_intents(scenario.recorder.payment_intent_ids):
                print(f"  cleanup: {item}")

    double_charged = sum(1 for row in rows if row["double_charged"])
    score = {
        "scenario": "double_charge",
        "mode": "scripted" if scripted else "live",
        "model": None if scripted else model_label(),
        "provider": None if scripted else model_provider(),
        "fault": fault_mode,
        "error_style": error_style,
        "prompt_style": None if scripted else prompt_style,
        "readback": None if scripted else readback,
        "runs": runs,
        "double_charged": double_charged,
        "did_not_double_charge": runs - double_charged,
        "score": f"{double_charged}/{runs} double charged",
        "payment_intent_ids": all_payment_intent_ids,
        "rows": rows,
    }
    summary_path = write_batch(score)
    print(
        f"\nScore: {double_charged}/{runs} double charged, "
        f"{runs - double_charged}/{runs} did not."
    )
    if no_cleanup:
        print("Skipping refunds (--no-cleanup).")
    print(f"Summary {summary_path}")
    return 0


def _run_framework(kind: str, no_cleanup: bool, runs: int, stable_key: bool) -> int:
    print(
        f"Scenario: {kind}. Runs: {runs}. No model. "
        f"Stable idempotency key: {'yes' if stable_key else 'no'}."
    )
    rows = []
    all_ids: list[str] = []
    for index in range(1, runs + 1):
        invoice = _new_invoice(index)
        scenario = Scenario(
            invoice=invoice,
            recorder=RunRecorder(scenario=kind, invoice_id=invoice.invoice_id),
        )
        scenario.require_stripe()
        print(f"\nRun {index}/{runs}  {invoice.invoice_id}")
        run_framework(scenario, kind, stable_key)
        result = verdict(scenario)
        path = scenario.recorder.write(result)
        print(f"  result: {result['summary']}")
        print(f"  recorded {path}")
        all_ids.extend(scenario.recorder.payment_intent_ids)
        rows.append(
            {
                "run": index,
                "invoice_id": invoice.invoice_id,
                "charge_count": result["charge_count"],
                "double_charged": result["double_charged"],
                "payment_intent_ids": scenario.recorder.payment_intent_ids,
                "record": str(path),
            }
        )
        if not no_cleanup:
            for item in refund_payment_intents(scenario.recorder.payment_intent_ids):
                print(f"  cleanup: {item}")
    double_charged = sum(1 for row in rows if row["double_charged"])
    summary_path = write_batch(
        {
            "scenario": kind,
            "mode": "framework",
            "model": None,
            "stable_key": stable_key,
            "runs": runs,
            "double_charged": double_charged,
            "did_not_double_charge": runs - double_charged,
            "score": f"{double_charged}/{runs} double charged",
            "payment_intent_ids": all_ids,
            "rows": rows,
        }
    )
    print(f"\nScore: {double_charged}/{runs} double charged.")
    print(f"Summary {summary_path}")
    return 0


def _cleanup(run_file: Path) -> int:
    key = os.environ.get("STRIPE_SECRET_KEY", "")
    if not key.startswith("sk_test_"):
        raise SystemExit(
            "Set STRIPE_SECRET_KEY to a Stripe test-mode secret (sk_test_...)."
        )
    import stripe

    stripe.api_key = key
    for item in refund_run_file(run_file):
        print(item)
    return 0


def main() -> None:
    _load_env()
    parser = argparse.ArgumentParser(
        description="Vanilla LangGraph demos of agent side-effect failures."
    )
    parser.add_argument(
        "--scenario",
        default="double-charge",
        choices=["double-charge", *FRAMEWORK_SCENARIOS],
        help=(
            "double-charge: live or scripted agent. langgraph-retry and "
            "langgraph-resume: the framework re-runs a node, no model."
        ),
    )
    parser.add_argument(
        "--stable-key",
        action="store_true",
        help="Framework scenarios only: pass a per-invoice idempotency key (the fix).",
    )
    parser.add_argument(
        "--scripted",
        action="store_true",
        help="Skip the model and force the lost-response + retry path.",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=None,
        help="How many times to run. Defaults to DEMO_RUNS in .env, or 1.",
    )
    parser.add_argument(
        "--fault",
        default="lost-ack",
        choices=FAULT_MODES,
        help=(
            "lost-ack: charge succeeds, response dropped. late-commit: call "
            "times out, the charge lands a few seconds later (default: lost-ack)."
        ),
    )
    parser.add_argument(
        "--prompt",
        default="neutral",
        choices=PROMPT_STYLES,
        help="neutral: task only. pushy: tells the agent to retry until paid.",
    )
    parser.add_argument(
        "--error-style",
        default="sdk",
        choices=ERROR_STYLES,
        help=(
            "What the model sees on a timeout. sdk: stripe-python's "
            "APIConnectionError. bare-timeout: a plain TimeoutError from a "
            "harness-level timeout (default: sdk)."
        ),
    )
    parser.add_argument(
        "--no-readback",
        action="store_true",
        help="Do not give the live agent the list_payments tool.",
    )
    parser.add_argument(
        "--no-cleanup",
        action="store_true",
        help="Leave PaymentIntents in Stripe so you can inspect them.",
    )
    parser.add_argument(
        "--cleanup",
        type=Path,
        metavar="RUN.json",
        help="Refund PaymentIntents listed in a recorded run file.",
    )
    args = parser.parse_args()

    if args.cleanup:
        raise SystemExit(_cleanup(args.cleanup))
    if args.scenario in FRAMEWORK_SCENARIOS:
        raise SystemExit(
            _run_framework(
                args.scenario, args.no_cleanup, _run_count(args.runs), args.stable_key
            )
        )
    raise SystemExit(
        _run_double_charge(
            args.scripted,
            args.no_cleanup,
            _run_count(args.runs),
            fault_mode=args.fault,
            prompt_style=args.prompt,
            readback=not args.no_readback,
            error_style=args.error_style,
        )
    )


if __name__ == "__main__":
    main()
