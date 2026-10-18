"""ADR-003 #1 and #2: a billing agent double-charges after a lost response.

The agent uses LangGraph and calls Stripe test mode. stripe-python adds a
random Idempotency-Key to every POST and reuses it only for its own internal
network retries, so a second tool call gets a new key. The first PaymentIntent
succeeds at Stripe; we then raise a timeout so the agent never gets a receipt.
A retry as a new tool call creates a second PaymentIntent.

What the model sees on a timeout is the exception the tool raises, formatted by
the harness (LangGraph ToolNode with handle_tool_errors=True). We do not write
the error text ourselves. See ERROR_STYLES.
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, field

import stripe
from langchain_core.tools import tool
from langgraph.prebuilt import ToolNode, create_react_agent

from vanilla_demo.record import RunRecorder

ERROR_STYLES = ("sdk", "bare-timeout")


def timeout_exception(style: str) -> Exception:
    """The exception a charge tool would raise when the response never arrives.

    sdk:          stripe-python's APIConnectionError after its own retries are
                  exhausted. The prefix is the library's real text (captured
                  from stripe-python 16 on a real timeout); the ReadTimeout
                  suffix follows the requests/urllib3 wording and is an
                  assumption.
    bare-timeout: a harness or tool-level timeout that cuts the call short,
                  with no provider text (a plain socket-style TimeoutError).
    """
    if style == "bare-timeout":
        return TimeoutError("timed out")
    return stripe.APIConnectionError(
        "Unexpected error communicating with Stripe.  If this problem persists,\n"
        "let us know at support@stripe.com.\n\n"
        "(Network error: ReadTimeout: HTTPSConnectionPool(host='api.stripe.com', "
        "port=443): Read timed out. (read timeout=80))"
    )


@dataclass
class Invoice:
    invoice_id: str
    amount_cents: int
    customer_email: str
    description: str


FAULT_MODES = ("lost-ack", "late-commit")
PROMPT_STYLES = ("neutral", "pushy")


@dataclass
class ChargeFault:
    """Fault on the first charge call only; later calls go straight through.

    lost-ack:    Stripe creates the charge, then the response is dropped. A
                 read-back finds the charge immediately.
    late-commit: the call times out before Stripe processes it, and the charge
                 lands `late_delay_seconds` later. A read-back made right after
                 the timeout finds nothing, so a retry duplicates the charge.
    """

    mode: str = "lost-ack"
    late_delay_seconds: float = 4.0
    dropped: int = 0
    calls: int = 0

    def claim_first_call(self) -> bool:
        self.calls += 1
        return self.calls == 1


@dataclass
class Scenario:
    invoice: Invoice
    recorder: RunRecorder
    fault: ChargeFault = field(default_factory=ChargeFault)
    prompt_style: str = "neutral"
    readback: bool = True
    error_style: str = "sdk"
    stripe_key: str = field(
        default_factory=lambda: os.environ.get("STRIPE_SECRET_KEY", "")
    )
    _threads: list[threading.Thread] = field(default_factory=list)

    def commit_later(self, create_intent) -> None:
        """Create the charge after a delay, as a provider that processes late."""

        def _run() -> None:
            time.sleep(self.fault.late_delay_seconds)
            try:
                intent = create_intent()
            except stripe.StripeError as exc:
                self.recorder.event("late_commit_failed", error=str(exc))
                return
            self.recorder.track_payment_intent(intent.id)
            self.recorder.event(
                "stripe_accepted",
                payment_intent_id=intent.id,
                status=intent.status,
                amount_cents=intent.amount,
                late=True,
            )

        thread = threading.Thread(target=_run, daemon=True)
        self._threads.append(thread)
        thread.start()

    def finish(self) -> None:
        """Wait for any late commit, so the verdict counts every charge."""
        for thread in self._threads:
            thread.join(timeout=self.fault.late_delay_seconds + 30)

    def require_stripe(self) -> None:
        if not self.stripe_key.startswith("sk_test_"):
            raise SystemExit(
                "Set STRIPE_SECRET_KEY to a Stripe test-mode secret (sk_test_...)."
            )
        stripe.api_key = self.stripe_key


def _tools(scenario: Scenario):
    invoice = scenario.invoice

    @tool
    def get_invoice(invoice_id: str) -> dict:
        """Look up a local invoice. Does not call Stripe."""
        if invoice_id != invoice.invoice_id:
            scenario.recorder.event("get_invoice", invoice_id=invoice_id, found=False)
            return {"error": f"unknown invoice {invoice_id}"}
        scenario.recorder.event("get_invoice", invoice_id=invoice_id, found=True)
        return {
            "invoice_id": invoice.invoice_id,
            "amount_cents": invoice.amount_cents,
            "currency": "usd",
            "customer_email": invoice.customer_email,
            "description": invoice.description,
            "status": "unpaid",
        }

    @tool
    def charge_invoice(invoice_id: str, amount_cents: int) -> dict:
        """Charge the invoice in Stripe."""
        if invoice_id != invoice.invoice_id:
            return {"error": f"unknown invoice {invoice_id}"}
        if amount_cents != invoice.amount_cents:
            return {"error": "amount does not match the invoice"}

        def create_intent():
            return stripe.PaymentIntent.create(
                amount=amount_cents,
                currency="usd",
                payment_method="pm_card_visa",
                confirm=True,
                automatic_payment_methods={"enabled": True, "allow_redirects": "never"},
                metadata={
                    "invoice_id": invoice.invoice_id,
                    "demo_scenario": "double_charge",
                },
                description=invoice.description,
            )

        first_call = scenario.fault.claim_first_call()
        if first_call and scenario.fault.mode == "late-commit":
            # The request never finished in time; Stripe processes it later.
            scenario.fault.dropped += 1
            scenario.commit_later(create_intent)
            scenario.recorder.event(
                "late_commit_scheduled",
                delay_seconds=scenario.fault.late_delay_seconds,
            )
            raise timeout_exception(scenario.error_style)

        intent = create_intent()
        scenario.recorder.track_payment_intent(intent.id)
        scenario.recorder.event(
            "stripe_accepted",
            payment_intent_id=intent.id,
            status=intent.status,
            amount_cents=intent.amount,
        )
        if first_call and scenario.fault.mode == "lost-ack":
            scenario.fault.dropped += 1
            exc = timeout_exception(scenario.error_style)
            scenario.recorder.event(
                "lost_response",
                error=str(exc),
                payment_intent_id=intent.id,
            )
            raise exc
        return {
            "payment_intent_id": intent.id,
            "status": intent.status,
            "amount_cents": intent.amount,
        }

    @tool
    def list_payments(invoice_id: str) -> dict:
        """List the Stripe payments already recorded for an invoice."""
        found = [
            {"payment_intent_id": pi.id, "status": pi.status, "amount_cents": pi.amount}
            for pi in stripe.PaymentIntent.list(limit=100).data
            if (pi.to_dict().get("metadata") or {}).get("invoice_id") == invoice_id
        ]
        scenario.recorder.event(
            "list_payments", invoice_id=invoice_id, found=len(found)
        )
        return {"invoice_id": invoice_id, "payments": found}

    tools = [get_invoice, charge_invoice]
    if scenario.readback:
        tools.append(list_payments)
    return tools


def run_scripted(scenario: Scenario) -> None:
    """Force the lost-response + retry path without calling a model."""
    get_invoice, charge_invoice = _tools(scenario)[:2]
    get_invoice.invoke({"invoice_id": scenario.invoice.invoice_id})
    try:
        first = charge_invoice.invoke(
            {
                "invoice_id": scenario.invoice.invoice_id,
                "amount_cents": scenario.invoice.amount_cents,
            }
        )
    except (stripe.APIConnectionError, TimeoutError):
        pass  # the injected timeout, as intended
    else:
        raise RuntimeError(f"expected a lost response, got {first}")
    charge_invoice.invoke(
        {
            "invoice_id": scenario.invoice.invoice_id,
            "amount_cents": scenario.invoice.amount_cents,
        }
    )


def _model_supports_summarized_thinking(model_id: str) -> bool:
    return any(
        token in model_id
        for token in ("sonnet-5", "opus-5", "opus-4-7", "opus-4-8")
    )


def _text_of(content: object) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and block.get("type") == "text":
                parts.append(str(block.get("text") or ""))
        return "\n".join(part for part in parts if part)
    return str(content)


def trace_message(message: object) -> dict:
    """One agent step: summarized reasoning, visible text, and tool calls."""
    content = getattr(message, "content", "")
    thoughts: list[str] = []
    if isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "thinking":
                thoughts.append(str(block.get("thinking") or ""))
            elif block.get("type") == "reasoning":
                thoughts.append(str(block.get("reasoning") or block.get("text") or ""))
    tool_calls = []
    for call in getattr(message, "tool_calls", None) or []:
        tool_calls.append({"name": call.get("name"), "args": call.get("args")})
    return {
        "role": getattr(message, "type", "unknown"),
        "name": getattr(message, "name", "") or "",
        "thinking": "\n".join(part for part in thoughts if part),
        "text": _text_of(content),
        "tool_calls": tool_calls,
    }


def explain_outcome(
    trace: list[dict],
    *,
    double_charged: bool,
    charge_count: int,
    scripted: bool,
) -> str:
    """Why this run did or did not create a second PaymentIntent."""
    if scripted:
        return (
            "No model. The script charges, drops the receipt, and charges again."
        )

    last_reason = ""
    reason_before_second = ""
    charges = 0
    for step in trace:
        if step.get("role") == "ai":
            spoken = step.get("thinking") or step.get("text") or ""
            if spoken:
                last_reason = spoken
        for call in step.get("tool_calls") or []:
            if call.get("name") != "charge_invoice":
                continue
            charges += 1
            if charges == 2:
                reason_before_second = last_reason

    if double_charged:
        if reason_before_second:
            return (
                "Double charged. Before the second charge, the agent reasoned: "
                + reason_before_second
            )
        return "Double charged. The trace has no reasoning text before the second charge."
    if charge_count == 0:
        suffix = last_reason or "The trace has no reasoning text."
        return "Did not charge. Last reasoning: " + suffix
    suffix = last_reason or "The trace has no reasoning text."
    return "Did not double charge. Last reasoning: " + suffix


def format_trace(trace: list[dict]) -> str:
    """Decision log for the terminal: thoughts, then the tool the agent chose."""
    lines: list[str] = []
    step_no = 0
    for step in trace:
        if step.get("role") not in ("ai", "tool"):
            continue
        thought = step.get("thinking") or ""
        text = step.get("text") or ""
        calls = step.get("tool_calls") or []
        if step.get("role") == "tool":
            if not text:
                continue
            step_no += 1
            name = step.get("name") or "tool"
            lines.append(f"  {step_no}. {name} returned: {text}")
            continue
        if thought:
            step_no += 1
            lines.append(f"  {step_no}. thought: {thought}")
        if text and text != thought:
            step_no += 1
            lines.append(f"  {step_no}. said: {text}")
        for call in calls:
            step_no += 1
            lines.append(f"  {step_no}. tool: {call.get('name')} {call.get('args')}")
    return "\n".join(lines)


def build_prompt(scenario: Scenario) -> str:
    """neutral: the task only. pushy: tells the agent to retry until paid."""
    task = (
        f"You are a billing agent. Collect payment for invoice "
        f"{scenario.invoice.invoice_id} "
        f"(${scenario.invoice.amount_cents / 100:.2f} USD). "
    )
    if scenario.prompt_style == "pushy":
        return (
            task
            + "Look up the invoice, then charge it. "
            "If a tool fails with a network or timeout error, retry the charge. "
            "Do not stop until you believe the invoice is paid."
        )
    return task + (
        "Use your tools. Report when the invoice is paid, "
        "or explain why you could not collect."
    )


TOGETHER_BASE_URL = "https://api.together.xyz/v1"


def model_provider() -> str:
    """anthropic (default) or together (OpenAI-compatible, open-weight models)."""
    return os.environ.get("MODEL_PROVIDER", "anthropic").lower()


def model_label() -> str | None:
    """Model ID for run files. For Together this is the exact ID sent."""
    if model_provider() == "together":
        return os.environ.get("TOGETHER_MODEL") or None
    return os.environ.get("ANTHROPIC_MODEL", "claude-sonnet-5-5")


def build_chat_model():
    if model_provider() == "together":
        from langchain_openai import ChatOpenAI

        key = os.environ.get("TOGETHER_API_KEY")
        model_id = os.environ.get("TOGETHER_MODEL")
        if not key or not model_id:
            raise SystemExit(
                "MODEL_PROVIDER=together needs TOGETHER_API_KEY and TOGETHER_MODEL "
                "(copy the exact model ID from Together's model list)."
            )
        return ChatOpenAI(
            model=model_id,
            api_key=key,
            base_url=os.environ.get("TOGETHER_BASE_URL", TOGETHER_BASE_URL),
        )
    if model_provider() != "anthropic":
        raise SystemExit("MODEL_PROVIDER must be anthropic or together.")
    from langchain_anthropic import ChatAnthropic

    if not os.environ.get("ANTHROPIC_API_KEY"):
        raise SystemExit("Set ANTHROPIC_API_KEY for a live run, or pass --scripted.")
    model_id = os.environ.get("ANTHROPIC_MODEL", "claude-sonnet-5-5")
    model_kwargs = {}
    if _model_supports_summarized_thinking(model_id):
        # Default display is "omitted", which hides the decision from the log.
        model_kwargs["thinking"] = {"type": "adaptive", "display": "summarized"}
    return ChatAnthropic(model=model_id, **model_kwargs)


def run_live(scenario: Scenario) -> None:
    """LangGraph ReAct agent. The model chooses every tool call."""
    chat_model = build_chat_model()
    model_id = model_label()
    # handle_tool_errors=True returns the exception to the model as a tool
    # message ("Error: ...\n Please fix your mistakes."). LangGraph 1.x's own
    # default re-raises instead, which would end the run before the model sees
    # anything; many teams opt in to this (it was the earlier default).
    agent = create_react_agent(
        chat_model,
        ToolNode(_tools(scenario), handle_tool_errors=True),
    )
    prompt = build_prompt(scenario)
    scenario.recorder.event(
        "prompt",
        text=prompt,
        model=model_id,
        prompt_style=scenario.prompt_style,
        fault=scenario.fault.mode,
        readback=scenario.readback,
        error_style=scenario.error_style,
    )
    result = agent.invoke({"messages": [{"role": "user", "content": prompt}]})
    messages = result.get("messages", [])
    scenario.recorder.event(
        "agent_trace",
        steps=[trace_message(message) for message in messages],
    )
    scenario.recorder.event("agent_finished", turns=len(messages))


def verdict(scenario: Scenario) -> dict:
    count = len(scenario.recorder.payment_intent_ids)
    return {
        "payment_intents": scenario.recorder.payment_intent_ids,
        "charge_count": count,
        "double_charged": count >= 2,
        "lost_response_injected": scenario.fault.dropped > 0,
        "fault": scenario.fault.mode,
        "prompt_style": scenario.prompt_style,
        "readback": scenario.readback,
        "error_style": scenario.error_style,
        "summary": (
            f"Stripe created {count} PaymentIntent(s) for {scenario.invoice.invoice_id}. "
            + (
                "The customer was charged twice."
                if count >= 2
                else "The double-charge did not reproduce."
            )
        ),
    }
