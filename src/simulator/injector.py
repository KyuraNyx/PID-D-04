"""Controlled dirty-data injection plus an isolated ground-truth event log.

Live payloads are never annotated: every record of what was injected lives only
in ``Injector.events`` / the file written by ``write_ground_truth``.
"""
import copy
import json
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

# Physically impossible replacement values per metric (spec "Injection Types").
IMPOSSIBLE = {
    "cpu_pct": 150,
    "mem_pct": 150,
    "inlet_temp_c": 125.0,
    "outlet_temp_c": 125.0,
    "fan_rpm": -100,
    "power_kw": -5.0,
    "current_a": -20.0,
    "voltage_v": -20.0,
    "supply_temp_c": 125.0,
}


@dataclass
class Emission:
    payload: dict
    delay_s: float = 0.0


class Injector:
    def __init__(self, dirty_rate: float, rng: random.Random, weights: dict[str, float] | None = None):
        self.dirty_rate = dirty_rate
        self.rng = rng
        self._handlers = {
            "out_of_range": self._out_of_range,
            "missing": self._missing,
            "duplicate": self._duplicate,
        }
        self.weights = weights or {k: 1.0 for k in self._handlers}
        unknown = set(self.weights) - set(self._handlers)
        if unknown:
            raise ValueError(f"unknown injection type(s) {sorted(unknown)}; valid: {sorted(self._handlers)}")
        self.events: list[dict] = []

    def process(self, payload: dict, now: datetime) -> list[Emission]:
        if self.rng.random() >= self.dirty_rate:
            return [Emission(payload)]
        kinds = list(self.weights)
        kind = self.rng.choices(kinds, weights=[self.weights[k] for k in kinds])[0]
        emissions, params = self._handlers[kind](payload)
        self.events.append({
            "injection_type": kind,
            "device_id": payload["device_id"],
            "timestamp": payload["timestamp"],
            "injected_at": now.isoformat(),
            "parameters": params,
        })
        return emissions

    def resume_from(self, path: str | Path) -> int:
        """Load a previous run's events so a restart appends instead of overwriting.

        Returns the previous total_messages (0 if there is no file).
        """
        path = Path(path)
        if not path.exists():
            return 0
        doc = json.loads(path.read_text())
        self.events = list(doc["events"]) + self.events
        return doc["total_messages"]

    def write_ground_truth(self, path: str | Path, total_messages: int) -> None:
        """Atomically write the audit log; never touches live payloads."""
        counts = {k: 0 for k in self._handlers}
        for ev in self.events:
            counts[ev["injection_type"]] += 1
        doc = {
            "written_at": datetime.now(timezone.utc).isoformat(),
            "dirty_rate": self.dirty_rate,
            "weights": self.weights,
            "total_messages": total_messages,
            "counts": counts,
            "events": self.events,
        }
        path = Path(path)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(doc, indent=2))
        tmp.replace(path)

    def _out_of_range(self, payload: dict):
        metric = self.rng.choice([k for k in payload["metrics"] if k in IMPOSSIBLE])
        original = payload["metrics"][metric]
        payload["metrics"][metric] = IMPOSSIBLE[metric]
        return [Emission(payload)], {
            "metric": metric,
            "original_value": original,
            "injected_value": IMPOSSIBLE[metric],
        }

    def _missing(self, payload: dict):
        metric = self.rng.choice(list(payload["metrics"]))
        original = payload["metrics"][metric]
        mode = self.rng.choice(["null", "dropped"])
        if mode == "null":
            payload["metrics"][metric] = None
        else:
            del payload["metrics"][metric]
        return [Emission(payload)], {"metric": metric, "mode": mode, "original_value": original}

    def _duplicate(self, payload: dict):
        delay = round(self.rng.uniform(0.05, 0.9), 3)
        return [Emission(payload), Emission(copy.deepcopy(payload), delay)], {"delay_s": delay}
