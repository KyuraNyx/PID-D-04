"""Fleet definition (22 devices) and clean telemetry payload generation."""
import math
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


# Cumulative counter origin: uptime_s grows monotonically from this instant (no reboot in clean data).
BOOT_EPOCH = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp())

HPC_RACK = "RACK-02"
# A surge fills one whole epoch-aligned 5-minute block so it matches the streaming
# 5-minute window average (> 27 C ASHRAE), not just a single stray sample.
SURGE_BLOCK_SECONDS = 300
SURGE_EVERY_BLOCKS = 10  # ~10% of the time


# Other racks run mild, rare thermal excursions (inlet just over the 27 C ASHRAE limit), staggered in
# time and never coinciding with an HPC surge block. 3 racks x 1/200 blocks ~ 1.5% of blocks combined,
# so RACK-02 stays the source of ~87% of hotspot blocks.
MILD_SPIKE_EVERY_BLOCKS = 200
MILD_SPIKE_BLOCK_OFFSETS = {"RACK-01": 37, "RACK-03": 97, "RACK-04": 157}

# Periodic fan degradation on one non-HPC rack: fan_rpm drops and Delta-T rises above peer racks
# (still <= 20 C absolute) so peer-relative Delta-T detection fires cleanly without false inlet alarms.
FAN_FAULT_RACK = "RACK-03"
FAN_FAULT_EVERY_BLOCKS = 24  # 5 minutes every 2 hours; 0 disables
FAN_FAULT_BLOCK_OFFSET = 5


def _block(now: datetime) -> int:
    return int(now.timestamp()) // SURGE_BLOCK_SECONDS


def is_hpc_surge(now: datetime, every_blocks: int = SURGE_EVERY_BLOCKS) -> bool:
    return _block(now) % every_blocks == 0


def is_mild_spike(rack_id: str | None, now: datetime) -> bool:
    offset = MILD_SPIKE_BLOCK_OFFSETS.get(rack_id)
    return offset is not None and _block(now) % MILD_SPIKE_EVERY_BLOCKS == offset


def is_fan_fault(
    rack_id: str | None,
    now: datetime,
    every_blocks: int = FAN_FAULT_EVERY_BLOCKS,
    fault_rack: str = FAN_FAULT_RACK,
) -> bool:
    return (
        every_blocks > 0
        and rack_id == fault_rack
        and _block(now) % every_blocks == (FAN_FAULT_BLOCK_OFFSET % every_blocks)
    )


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _diurnal_load(now: datetime) -> float:
    """Smooth diurnal compute-load wave in [0.0, 1.0], peaking at ~14:00 UTC."""
    utc = now.astimezone(timezone.utc)
    hour_of_day = (utc.hour * 3600 + utc.minute * 60 + utc.second) / 3600.0
    return 0.5 * (1.0 + math.cos(2.0 * math.pi * (hour_of_day - 14.0) / 24.0))


def rack_load(rack_id: str | None, now: datetime, surge_every: int = SURGE_EVERY_BLOCKS) -> float:
    """Shared normalized rack workload in [0.15, 0.95] driving CPU, temperature, and power."""
    if rack_id == HPC_RACK and is_hpc_surge(now, surge_every):
        return 0.95
    if is_mild_spike(rack_id, now):
        return 0.78
    diurnal = _diurnal_load(now)
    if rack_id == HPC_RACK:
        return 0.55 + 0.30 * diurnal
    return 0.15 + 0.70 * diurnal


def _server_metrics(rng: random.Random, device: Device, now: datetime, surge_every: int,
                    fan_fault_every: int = FAN_FAULT_EVERY_BLOCKS,
                    fan_fault_rack: str = FAN_FAULT_RACK) -> dict:
    hpc = device.rack_id == HPC_RACK
    surge = hpc and is_hpc_surge(now, surge_every)
    load = rack_load(device.rack_id, now, surge_every)
    fan_fault = False
    if surge:
        inlet = rng.uniform(27.5, 29.5)
        cpu = rng.uniform(86.0, 99.0)
    elif is_mild_spike(device.rack_id, now):
        inlet = rng.uniform(27.1, 27.6)
        cpu = _clamp(75.0 + 10.0 * load + rng.uniform(-3.0, 3.0), 70.0, 90.0)
    elif is_fan_fault(device.rack_id, now, fan_fault_every, fan_fault_rack):
        fan_fault = True
        inlet = _clamp(19.5 + 1.5 * load + rng.uniform(-0.3, 0.3), 18.0, 22.0)
        cpu = _clamp(45.0 + 35.0 * load + rng.uniform(-3.0, 3.0), 30.0, 85.0)
    else:
        inlet = _clamp(18.6 + 4.8 * load + rng.uniform(-0.4, 0.4), 18.0, 24.0)
        cpu = _clamp(20.0 + 70.0 * load + rng.uniform(-4.0, 4.0), 60.0 if hpc else 20.0, 90.0)

    if fan_fault:
        outlet = _clamp(inlet + rng.uniform(18.0, 19.4), 37.5, 40.0)
        fan_rpm = rng.randint(1200, 1800)
    else:
        # Outlet rises with CPU load via Delta-T while keeping Delta-T in 8-16 C and outlet in 30-40 C.
        target_delta = 10.0 + 5.5 * ((cpu - 20.0) / 80.0) + rng.uniform(-0.5, 0.5)
        outlet = _clamp(inlet + target_delta, max(30.0, inlet + 8.0), min(40.0, inlet + 16.0))
        fan_rpm = int(round(_clamp(3200 + 2500 * ((cpu - 20.0) / 80.0) + rng.uniform(-200, 200), 3000, 6000)))
    return {
        "cpu_pct": round(cpu, 1),
        "mem_pct": round(_clamp(35.0 + 45.0 * load + rng.uniform(-6.0, 6.0), 30.0, 85.0), 1),
        "inlet_temp_c": round(inlet, 1),
        "outlet_temp_c": round(outlet, 1),
        "fan_rpm": fan_rpm,
        "uptime_s": int(now.timestamp()) - BOOT_EPOCH,
    }


def _pdu_metrics(rng: random.Random, device: Device, now: datetime, surge_every: int, *_) -> dict:
    load = rack_load(device.rack_id, now, surge_every)
    voltage = rng.uniform(220.0, 240.0)
    # 3.5-5.0 kW keeps derived current inside the spec's 10-26 A band while tracking rack CPU load.
    power_kw = _clamp(3.60 + 1.30 * load + rng.uniform(-0.08, 0.08), 3.5, 5.0)
    return {
        "power_kw": round(power_kw, 2),
        "current_a": round(power_kw * 1000 / voltage, 1),
        "voltage_v": round(voltage, 1),
    }


def _crac_metrics(rng: random.Random, _device: Device, now: datetime, surge_every: int, *_) -> dict:
    facility_load = sum(rack_load(f"RACK-{r:02d}", now, surge_every) for r in range(1, RACKS + 1)) / RACKS
    return {
        "supply_temp_c": round(_clamp(19.5 - 3.0 * facility_load + rng.uniform(-0.3, 0.3), 16.0, 20.0), 1),
        "power_kw": round(_clamp(1.55 + 0.85 * facility_load + rng.uniform(-0.06, 0.06), 1.5, 2.5), 1),
        "status": "RUNNING",
    }


_METRICS = {"server": _server_metrics, "pdu": _pdu_metrics, "crac": _crac_metrics}


def make_payload(device: Device, now: datetime, rng: random.Random,
                 surge_every: int = SURGE_EVERY_BLOCKS,
                 fan_fault_every: int = FAN_FAULT_EVERY_BLOCKS,
                 fan_fault_rack: str = FAN_FAULT_RACK) -> dict:
    ts = now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload: dict = {"device_id": device.device_id}
    if device.rack_id:
        payload["rack_id"] = device.rack_id
    else:
        payload["room_id"] = device.room_id
    payload["device_type"] = device.device_type
    payload["timestamp"] = ts
    payload["metrics"] = _METRICS[device.device_type](
        rng, device, now, surge_every, fan_fault_every, fan_fault_rack
    )
    return payload
