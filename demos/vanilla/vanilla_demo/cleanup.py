"""Refund PaymentIntents this demo created so test-mode runs do not pile up."""

from __future__ import annotations

import json
from pathlib import Path

import stripe


def refund_payment_intents(payment_intent_ids: list[str]) -> list[dict]:
    results = []
    for pi_id in payment_intent_ids:
        try:
            refund = stripe.Refund.create(payment_intent=pi_id)
            results.append(
                {"payment_intent_id": pi_id, "refund_id": refund.id, "status": refund.status}
            )
        except stripe.StripeError as exc:
            results.append({"payment_intent_id": pi_id, "error": str(exc)})
    return results


def refund_run_file(path: Path) -> list[dict]:
    payload = json.loads(path.read_text())
    return refund_payment_intents(payload.get("payment_intent_ids", []))
