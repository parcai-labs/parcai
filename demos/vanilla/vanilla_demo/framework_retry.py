"""Duplicate charges caused by LangGraph itself, with no model in the loop.

Two documented production fault classes (LangGraph issues #7417, #8702, #9185):

retry-policy: a node wraps a side effect and carries a RetryPolicy. The side
    effect succeeds at Stripe, the response is lost, the node raises, and the
    framework re-runs the node.
resume: the worker dies after the side effect but before LangGraph writes the
    node's checkpoint. The operator resumes with invoke(None, config) and the
    framework re-runs the node.

Only the infrastructure event is injected (the lost response, the crash). The
re-execution is LangGraph's own behavior. stripe-python generates a new random
Idempotency-Key on every call, so the re-run creates a second PaymentIntent.
With stable_key=True the node passes a key derived from the invoice (the fix a
careful developer would write) and Stripe returns the first PaymentIntent.
"""

from __future__ import annotations

from typing import TypedDict

import stripe
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import RetryPolicy

from vanilla_demo.double_charge import Scenario, timeout_exception

FRAMEWORK_SCENARIOS = ("langgraph-retry", "langgraph-resume")


class WorkerCrash(RuntimeError):
    """The process died after Stripe accepted the charge."""


class State(TypedDict, total=False):
    payment_intent_id: str
    notified: bool


def _build(scenario: Scenario, kind: str, stable_key: bool):
    invoice = scenario.invoice

    def charge(state: State) -> State:
        kwargs = {}
        if stable_key:
            kwargs["idempotency_key"] = f"charge-{invoice.invoice_id}"
        intent = stripe.PaymentIntent.create(
            amount=invoice.amount_cents,
            currency="usd",
            payment_method="pm_card_visa",
            confirm=True,
            automatic_payment_methods={"enabled": True, "allow_redirects": "never"},
            metadata={"invoice_id": invoice.invoice_id, "demo_scenario": kind},
            description=invoice.description,
            **kwargs,
        )
        if intent.id not in scenario.recorder.payment_intent_ids:
            scenario.recorder.track_payment_intent(intent.id)
        scenario.recorder.event(
            "stripe_accepted",
            payment_intent_id=intent.id,
            status=intent.status,
            amount_cents=intent.amount,
        )
        if scenario.fault.claim_first_call():
            scenario.fault.dropped += 1
            if kind == "langgraph-retry":
                exc: Exception = timeout_exception("sdk")
                scenario.recorder.event("lost_response", error=str(exc))
            else:
                exc = WorkerCrash("worker killed before checkpoint write")
                scenario.recorder.event("worker_crash", error=str(exc))
            raise exc
        return {"payment_intent_id": intent.id}

    def notify(state: State) -> State:
        scenario.recorder.event("notify", payment_intent_id=state["payment_intent_id"])
        return {"notified": True}

    graph = StateGraph(State)
    if kind == "langgraph-retry":
        graph.add_node(
            "charge",
            charge,
            retry_policy=RetryPolicy(
                max_attempts=3,
                initial_interval=0.1,
                jitter=False,
                retry_on=stripe.APIConnectionError,
            ),
        )
    else:
        graph.add_node("charge", charge)
    graph.add_node("notify", notify)
    graph.add_edge(START, "charge")
    graph.add_edge("charge", "notify")
    graph.add_edge("notify", END)
    return graph.compile(checkpointer=InMemorySaver())


def run_framework(scenario: Scenario, kind: str, stable_key: bool = False) -> None:
    app = _build(scenario, kind, stable_key)
    config = {"configurable": {"thread_id": scenario.invoice.invoice_id}}
    scenario.recorder.event("framework_run", fault_class=kind, stable_key=stable_key)
    try:
        app.invoke({}, config)
    except WorkerCrash:
        # An operator or supervisor restarts the run from the last checkpoint.
        scenario.recorder.event("resume", method="invoke(None, config)")
        app.invoke(None, config)
