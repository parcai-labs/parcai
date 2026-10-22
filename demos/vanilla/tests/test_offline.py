"""Offline tests: a fake Stripe, no network, no model, no API keys."""

from __future__ import annotations

import itertools
import types

import pytest
import stripe
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode
from langchain_core.messages import AIMessage

from vanilla_demo.double_charge import (
    ERROR_STYLES,
    FAULT_MODES,
    ChargeFault,
    Invoice,
    Scenario,
    _tools,
    run_scripted,
    verdict,
)
from vanilla_demo.framework_retry import FRAMEWORK_SCENARIOS, run_framework
from vanilla_demo.record import RunRecorder


class FakeStripe:
    """Mimics Stripe idempotency: the same key returns the first intent."""

    def __init__(self) -> None:
        self.ids = itertools.count(1)
        self.by_key: dict[str, object] = {}
        self.intents: list[object] = []

    def create(self, **kwargs):
        key = kwargs.pop("idempotency_key", None)
        if key and key in self.by_key:
            return self.by_key[key]
        intent = types.SimpleNamespace(
            id=f"pi_{next(self.ids)}",
            status="succeeded",
            amount=kwargs["amount"],
            metadata=kwargs["metadata"],
        )
        self.intents.append(intent)
        if key:
            self.by_key[key] = intent
        return intent


@pytest.fixture
def fake_stripe(monkeypatch):
    fake = FakeStripe()
    monkeypatch.setattr(
        stripe, "PaymentIntent", types.SimpleNamespace(create=fake.create)
    )
    return fake


def make_scenario(**kwargs) -> Scenario:
    invoice = Invoice("INV-TEST", 5000, "a@example.com", "test")
    return Scenario(
        invoice=invoice,
        recorder=RunRecorder(scenario="test", invoice_id=invoice.invoice_id),
        **kwargs,
    )


@pytest.mark.parametrize("kind", FRAMEWORK_SCENARIOS)
def test_framework_rerun_double_charges_without_a_key(fake_stripe, kind):
    scenario = make_scenario()
    run_framework(scenario, kind, stable_key=False)
    assert len(fake_stripe.intents) == 2
    assert verdict(scenario)["double_charged"]


@pytest.mark.parametrize("kind", FRAMEWORK_SCENARIOS)
def test_framework_rerun_is_safe_with_a_stable_key(fake_stripe, kind):
    scenario = make_scenario()
    run_framework(scenario, kind, stable_key=True)
    assert len(fake_stripe.intents) == 1
    assert not verdict(scenario)["double_charged"]


@pytest.mark.parametrize("fault", FAULT_MODES)
def test_scripted_retry_double_charges(fake_stripe, fault):
    scenario = make_scenario(fault=ChargeFault(mode=fault, late_delay_seconds=0.05))
    run_scripted(scenario)
    scenario.finish()
    assert verdict(scenario)["charge_count"] == 2


def test_tool_description_does_not_leak_the_hazard():
    scenario = make_scenario()
    charge = next(t for t in _tools(scenario) if t.name == "charge_invoice")
    assert "idempotency" not in charge.description.lower()


@pytest.mark.parametrize("style", ERROR_STYLES)
def test_model_sees_the_real_exception_text(fake_stripe, style):
    scenario = make_scenario(error_style=style)
    graph = StateGraph(MessagesState)
    graph.add_node("tools", ToolNode(_tools(scenario), handle_tool_errors=True))
    graph.add_edge(START, "tools")
    graph.add_edge("tools", END)
    call = AIMessage(
        content="",
        tool_calls=[
            {
                "name": "charge_invoice",
                "args": {"invoice_id": "INV-TEST", "amount_cents": 5000},
                "id": "c1",
            }
        ],
    )
    seen = graph.compile().invoke({"messages": [call]})["messages"][-1].content
    assert seen.startswith("Error: ")
    assert "may or may not" not in seen
    expected = "APIConnectionError" if style == "sdk" else "TimeoutError"
    assert expected in seen


def test_chosen_rewind_leaves_the_later_writes_in_place():
    # The agent's memory goes back to the first step. The providers keep all five writes.
    from vanilla_demo.rewind_gap import ExternalWorld, chosen_rewind

    memory, resources = chosen_rewind(ExternalWorld())
    assert len(memory) == 1
    assert [item[0] for item in resources] == ["aws", "stripe", "github", "jira", "slack"]


def test_terminal_dropoff_leaves_every_write_in_place():
    # The agent dies after the writes. Nothing removes them.
    from vanilla_demo.rewind_gap import ExternalWorld, terminal_dropoff

    memory, resources = terminal_dropoff(ExternalWorld())
    assert memory == []
    assert len(resources) == 5
