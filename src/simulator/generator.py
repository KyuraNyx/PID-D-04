"""Fleet definition (22 devices) and clean telemetry payload generation."""
import random
from dataclasses import dataclass
from datetime import datetime, timezone

RACKS = 4
SERVERS_PER_RACK = 4
CRACS = 2
ROOM_ID = "ROOM-MAIN"


@dataclass(frozen=True)
class Device:
    device_id: str
    device_type: str  # "server" | "pdu" | "crac"
    rack_id: str | None  # None for CRAC
    room_id: str | None  # set only for CRAC

    @property
    def topic(self) -> str:
        if self.device_type == "crac":
            return f"datacenter/facility/crac/{self.device_id}"
        return f"datacenter/rack/{self.rack_id}/{self.device_type}/{self.device_id}"


def build_fleet() -> list[Device]:
    fleet: list[Device] = []
    for r in range(1, RACKS + 1):
        rack_id = f"RACK-{r:02d}"
        for s in range(1, SERVERS_PER_RACK + 1):
            fleet.append(Device(f"srv-r{r:02d}-{s:02d}", "server", rack_id, None))
        fleet.append(Device(f"pdu-r{r:02d}", "pdu", rack_id, None))
    for c in range(1, CRACS + 1):
        fleet.append(Device(f"crac-{c:02d}", "crac", None, ROOM_ID))
    return fleet


def _server_metrics(rng: random.Random) -> dict:
    inlet = rng.uniform(18.0, 24.0)
    # Spec: outlet 30-40 C. Keep Delta-T in 8-16 so clean data never trips the >20 hotspot rule.
    outlet = rng.uniform(max(30.0, inlet + 8.0), min(40.0, inlet + 16.0))
    return {
        "cpu_pct": round(rng.uniform(20.0, 90.0), 1),
        "mem_pct": round(rng.uniform(30.0, 85.0), 1),
        "inlet_temp_c": round(inlet, 1),
        "outlet_temp_c": round(outlet, 1),
        "fan_rpm": rng.randint(3000, 6000),
    }


def _pdu_metrics(rng: random.Random) -> dict:
    voltage = rng.uniform(220.0, 240.0)
    # 2.5-5.5 kW keeps derived current inside the spec's 10-26 A band at any voltage.
    power_kw = rng.uniform(2.5, 5.5)
    return {
        "power_kw": round(power_kw, 2),
        "current_a": round(power_kw * 1000 / voltage, 1),
        "voltage_v": round(voltage, 1),
    }


def _crac_metrics(rng: random.Random) -> dict:
    return {
        "supply_temp_c": round(rng.uniform(16.0, 20.0), 1),
        "power_kw": round(rng.uniform(10.0, 18.0), 1),
        "status": "RUNNING",
    }


_METRICS = {"server": _server_metrics, "pdu": _pdu_metrics, "crac": _crac_metrics}


def make_payload(device: Device, now: datetime, rng: random.Random) -> dict:
    ts = now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload: dict = {"device_id": device.device_id}
    if device.rack_id:
        payload["rack_id"] = device.rack_id
    else:
        payload["room_id"] = device.room_id
    payload["device_type"] = device.device_type
    payload["timestamp"] = ts
    payload["metrics"] = _METRICS[device.device_type](rng)
    return payload
