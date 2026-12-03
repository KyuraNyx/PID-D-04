"""Pure streaming rules (no Spark/DB/Kafka) so alert lifecycle and PUE math are unit-testable."""
from dataclasses import dataclass
from datetime import datetime

from constants import (FACILITY_OVERHEAD_FACTOR, HOTSPOT_DELTA_T_C, HOTSPOT_INLET_C,
                       HOTSPOT_RELATIVE_DELTA_T_C)


def hotspot_reason(
    avg_inlet_temp_c: float,
    max_delta_t_c: float,
    avg_delta_t_c: float | None = None,
    peer_avg_delta_t_c: float | None = None,
) -> str | None:
    """Return 'INLET', 'DELTA_T', 'INLET_AND_DELTA_T', or None when a rack window is healthy."""
    inlet_breach = avg_inlet_temp_c > HOTSPOT_INLET_C
    relative_breach = (
        avg_delta_t_c is not None
        and peer_avg_delta_t_c is not None
        and (avg_delta_t_c - peer_avg_delta_t_c) > HOTSPOT_RELATIVE_DELTA_T_C
    )
    delta_breach = max_delta_t_c > HOTSPOT_DELTA_T_C or relative_breach
    if inlet_breach and delta_breach:
        return "INLET_AND_DELTA_T"
    if inlet_breach:
        return "INLET"
    if delta_breach:
        return "DELTA_T"
    return None


def is_hotspot(
    avg_inlet_temp_c: float,
    max_delta_t_c: float,
    avg_delta_t_c: float | None = None,
    peer_avg_delta_t_c: float | None = None,
) -> bool:
    return hotspot_reason(avg_inlet_temp_c, max_delta_t_c, avg_delta_t_c, peer_avg_delta_t_c) is not None


def rolling_pue(total_it_kw: float, total_cooling_kw: float) -> float:
    if total_it_kw <= 0:
        raise ValueError(f"total_it_kw must be positive, got {total_it_kw}")
    return FACILITY_OVERHEAD_FACTOR * (1.0 + total_cooling_kw / total_it_kw)


@dataclass(frozen=True)
class HotspotWindow:
    rack_id: str
    start: datetime
    end: datetime
    avg_inlet_temp_c: float
    max_delta_t_c: float
    avg_delta_t_c: float | None = None

    @property
    def breached(self) -> bool:
        return is_hotspot(self.avg_inlet_temp_c, self.max_delta_t_c)


@dataclass(frozen=True)
class HotspotAction:
    kind: str  # "ALERT" | "RESOLVE"
    window: HotspotWindow
    reason: str | None = None
    peer_avg_delta_t_c: float | None = None


def hotspot_actions(
    windows: list[HotspotWindow],
    peer_baselines: dict[datetime, dict[str, float]] | None = None,
) -> list[HotspotAction]:
    """Order a micro-batch of updated windows into alert upserts and rack resolutions.

    A non-breaching window means the rack is cool as of that window: every ACTIVE alert whose window
    started at or before it is resolved. Processing in window_start order keeps a later breach ACTIVE;
    one RESOLVE per rack (the latest cool window) subsumes earlier ones.
    """
    by_start: dict[datetime, dict[str, float]] = {}
    if peer_baselines:
        for start, rack_map in peer_baselines.items():
            by_start[start] = dict(rack_map)
    for w in windows:
        if w.avg_delta_t_c is not None:
            by_start.setdefault(w.start, {})[w.rack_id] = w.avg_delta_t_c

    ordered = sorted(windows, key=lambda w: (w.start, w.rack_id))
    evaluated: list[tuple[HotspotWindow, str | None, float | None]] = []
    last_cool: dict[str, HotspotWindow] = {}
    for w in ordered:
        peers = [dt for r, dt in by_start.get(w.start, {}).items() if r != w.rack_id]
        peer_avg = sum(peers) / len(peers) if peers else None
        reason = hotspot_reason(w.avg_inlet_temp_c, w.max_delta_t_c, w.avg_delta_t_c, peer_avg)
        evaluated.append((w, reason, peer_avg))
        if reason is None:
            last_cool[w.rack_id] = w

    return [
        HotspotAction("ALERT" if reason is not None else "RESOLVE", w, reason=reason, peer_avg_delta_t_c=peer_avg)
        for w, reason, peer_avg in evaluated
        if reason is not None or last_cool[w.rack_id] is w
    ]
