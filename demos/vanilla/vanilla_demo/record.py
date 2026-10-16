"""Write each demo run to a JSON file so it can be replayed in talks and tests."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _runs_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "runs"


@dataclass
class RunRecorder:
    scenario: str
    invoice_id: str
    events: list[dict[str, Any]] = field(default_factory=list)
    payment_intent_ids: list[str] = field(default_factory=list)
    started_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def event(self, kind: str, **payload: Any) -> None:
        self.events.append({"kind": kind, **payload})

    def track_payment_intent(self, payment_intent_id: str) -> None:
        if payment_intent_id not in self.payment_intent_ids:
            self.payment_intent_ids.append(payment_intent_id)

    def write(self, verdict: dict[str, Any]) -> Path:
        _runs_dir().mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = _runs_dir() / f"{stamp}-{self.scenario}.json"
        path.write_text(
            json.dumps(
                {
                    "scenario": self.scenario,
                    "invoice_id": self.invoice_id,
                    "started_at": self.started_at,
                    "ended_at": datetime.now(timezone.utc).isoformat(),
                    "payment_intent_ids": self.payment_intent_ids,
                    "events": self.events,
                    "verdict": verdict,
                },
                indent=2,
            )
            + "\n"
        )
        return path


def write_batch(payload: dict) -> Path:
    _runs_dir().mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = _runs_dir() / f"{stamp}-double_charge-batch.json"
    path.write_text(json.dumps(payload, indent=2) + "\n")
    return path
