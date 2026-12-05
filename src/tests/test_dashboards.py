"""Validasi statis struktur konfigurasi dashboard Grafana PID-D-04."""

import json
from pathlib import Path

DASHBOARD_DIR = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards"


def _load_dashboard(filename: str) -> dict:
    path = DASHBOARD_DIR / filename
    assert path.exists(), f"Dashboard tidak ditemukan: {path}"
    return json.loads(path.read_text(encoding="utf-8"))


def test_realtime_dashboard_structure():
    data = _load_dashboard("realtime.json")
    assert data.get("uid") == "dc-realtime"
    assert data.get("title") == "Data Center - Real-Time Telemetry"
    panels = data.get("panels", [])
    assert len(panels) == 12
    for panel in panels:
        assert panel.get("datasource", {}).get("uid") == "dw-postgres"

    titles = " ".join(p.get("title", "") for p in panels)
    assert "Hotspot" in titles
    assert "PUE" in titles
    assert "Heartbeat" in titles


def test_historical_dashboard_structure():
    data = _load_dashboard("historical.json")
    assert data.get("uid") == "dc-historical"
    assert data.get("title") == "Data Center - Historical Analytics (7 Hari)"
    panels = data.get("panels", [])
    assert len(panels) == 11
    for panel in panels:
        assert panel.get("datasource", {}).get("uid") == "dw-postgres"

    titles = " ".join(p.get("title", "") for p in panels)
    assert "PUE Harian" in titles
    assert "Korelasi Beban CPU" in titles
    assert "Karantina" in titles
