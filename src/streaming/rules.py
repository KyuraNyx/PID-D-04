"""Pure streaming rules (no Spark/DB/Kafka) so alert lifecycle and PUE math are unit-testable."""
from dataclasses import dataclass
from datetime import datetime

from constants import FACILITY_OVERHEAD_FACTOR


# ASHRAE A1 recommended limit and the Delta-T ceiling from the assignment spec.
HOTSPOT_INLET_C = 27.0
HOTSPOT_DELTA_T_C = 20.0


def is_hotspot(avg_inlet_temp_c: float, max_delta_t_c: float) -> bool:
    return avg_inlet_temp_c > HOTSPOT_INLET_C or max_delta_t_c > HOTSPOT_DELTA_T_C


def rolling_pue(total_it_kw: float, total_cooling_kw: float) -> float:
    return FACILITY_OVERHEAD_FACTOR * (1.0 + total_cooling_kw / total_it_kw)


@dataclass(frozen=True)
class HotspotWindow:
    rack_id: str
    start: datetime
    end: datetime
    avg_inlet_temp_c: float
    max_delta_t_c: float

    @property
    def breached(self) -> bool:
        return is_hotspot(self.avg_inlet_temp_c, self.max_delta_t_c)


@dataclass(frozen=True)
class HotspotAction:
    kind: str  # "ALERT" | "RESOLVE"
    window: HotspotWindow


def hotspot_actions(windows: list[HotspotWindow]) -> list[HotspotAction]:
    """Order a micro-batch of updated windows into alert upserts and rack resolutions.

    A non-breaching window means the rack is cool as of that window: every ACTIVE alert whose window
    started at or before it is resolved. Processing in window_start order keeps a later breach ACTIVE;
    one RESOLVE per rack (the latest cool window) subsumes earlier ones.
    """
    ordered = sorted(windows, key=lambda w: (w.start, w.rack_id))
    last_cool: dict[str, HotspotWindow] = {}
    for w in ordered:
        if not w.breached:
            last_cool[w.rack_id] = w
    return [HotspotAction("ALERT" if w.breached else "RESOLVE", w)
            for w in ordered if w.breached or last_cool[w.rack_id] is w]
