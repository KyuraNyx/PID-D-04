"""Silent-device watchdog: a device with no telemetry for > 2 minutes raises a heartbeat alert.

Silence produces no stream events, so it cannot be detected by a streaming aggregation; the Spark job
records device_last_seen and this loop compares it with the wall clock.
"""
import logging
import os
import threading
from datetime import datetime, timezone

import psycopg

from streaming.sink import publish

log = logging.getLogger("watchdog")

SILENCE = "2 minutes"
CHECK_INTERVAL_S = 15.0

# A recovered device (seen again within SILENCE) closes its open alert.
RECOVER = f"""
UPDATE alert_device_heartbeat a SET status = 'RECOVERED', resolved_at = now()
FROM device_last_seen s
WHERE a.device_id = s.device_id AND a.status = 'SILENT' AND s.last_seen >= now() - interval '{SILENCE}'
RETURNING a.device_id, s.last_seen, a.alert_time
"""
# Never-seen devices are measured from watchdog start so a cold stack is not flagged instantly.
# The partial unique index on open alerts makes ON CONFLICT skip devices already SILENT.
RAISE = f"""
INSERT INTO alert_device_heartbeat (device_id, last_seen, alert_time, status)
SELECT d.device_id, s.last_seen, now(), 'SILENT'
FROM dim_device d LEFT JOIN device_last_seen s USING (device_id)
WHERE coalesce(s.last_seen, %s) < now() - interval '{SILENCE}'
ON CONFLICT DO NOTHING
RETURNING device_id, last_seen, alert_time
"""


def _iso(value: datetime | None) -> str | None:
    return value.astimezone(timezone.utc).isoformat() if value else None


def check_once(started_at: datetime) -> None:
    """Publish before commit: a Kafka failure rolls back and the next pass retries (at-least-once)."""
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        recovered = conn.execute(RECOVER).fetchall()
        silent = conn.execute(RAISE, (started_at,)).fetchall()
        publish([("alerts.heartbeat", device_id, {
                  "device_id": device_id, "status": status, "last_seen": _iso(last_seen),
                  "alert_time": _iso(alert_time)})
                 for status, rows in (("RECOVERED", recovered), ("SILENT", silent))
                 for device_id, last_seen, alert_time in rows])
    if recovered or silent:
        log.info("heartbeat silent=%d recovered=%d", len(silent), len(recovered))


def run_forever(stop: threading.Event) -> None:
    started_at = datetime.now(timezone.utc)
    while not stop.is_set():
        try:
            check_once(started_at)
        except Exception:  # a watchdog that dies silently is worse than one that retries
            log.exception("heartbeat check failed; retrying")
        stop.wait(CHECK_INTERVAL_S)
