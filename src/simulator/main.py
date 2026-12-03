"""Simulator entrypoint: publishes 22 devices at ~1 msg/s each to MQTT."""
import json
import logging
import os
import random
import signal
import threading
import time
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt

from simulator.generator import (FAN_FAULT_EVERY_BLOCKS, FAN_FAULT_RACK, SURGE_EVERY_BLOCKS,
                                 build_fleet, make_payload)
from simulator.injector import Injector

log = logging.getLogger("simulator")


def parse_weights(raw: str) -> dict[str, float] | None:
    """Parse "out_of_range=1,missing=1,duplicate=2"; empty string means defaults."""
    return {k.strip(): float(v) for k, v in (p.split("=") for p in raw.split(",") if p)} or None


def parse_surge_every(raw: str) -> int:
    """HPC_SURGE_EVERY=N: RACK-02 surges one 5-minute block in every N; empty keeps the default."""
    if not raw.strip():
        return SURGE_EVERY_BLOCKS
    value = int(raw)
    if value < 1:
        raise ValueError("HPC_SURGE_EVERY must be >= 1")
    return value


def parse_fan_fault_every(raw: str) -> int:
    """FAN_FAULT_EVERY=N: non-HPC rack fan fault 1 of N blocks; 0 disables, empty keeps default."""
    if not raw.strip():
        return FAN_FAULT_EVERY_BLOCKS
    value = int(raw)
    if value < 0:
        raise ValueError("FAN_FAULT_EVERY must be >= 0")
    return value


def is_in_outage(now: datetime, interval_s: float, duration_s: float) -> bool:
    """Return whether wall-clock time falls in the epoch-aligned outage window."""
    return now.timestamp() % interval_s < duration_s


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    host = os.environ.get("MQTT_HOST", "localhost")
    port = int(os.environ.get("MQTT_PORT", "1883"))
    dirty_rate = float(os.environ.get("DIRTY_RATE", "0.05"))
    interval = float(os.environ.get("PUBLISH_INTERVAL_S", "1.0"))
    gt_path = os.environ.get("GROUND_TRUTH_PATH", "dirty_injection_ground_truth.json")
    gt_flush_s = float(os.environ.get("GROUND_TRUTH_FLUSH_S", "10"))
    seed = os.environ.get("SIM_SEED")
    dropout_interval_s = float(os.environ.get("SIM_DROPOUT_INTERVAL_S", "1800"))
    dropout_duration_s = float(os.environ.get("SIM_DROPOUT_DURATION_S", "150"))
    dropout_device = os.environ.get("SIM_DROPOUT_DEVICE", "srv-r03-04")
    if dropout_interval_s <= 0 or not 0 <= dropout_duration_s < dropout_interval_s:
        raise ValueError("SIM_DROPOUT_DURATION_S must be >= 0 and < SIM_DROPOUT_INTERVAL_S (> 0)")

    rng = random.Random(int(seed)) if seed else random.Random()
    injector = Injector(dirty_rate, rng, parse_weights(os.environ.get("DIRTY_WEIGHTS", "")))
    total = injector.resume_from(gt_path)  # restart appends to the previous audit log
    surge_every = parse_surge_every(os.environ.get("HPC_SURGE_EVERY", ""))
    fan_fault_every = parse_fan_fault_every(os.environ.get("FAN_FAULT_EVERY", ""))
    fan_fault_rack = os.environ.get("FAN_FAULT_RACK", FAN_FAULT_RACK).strip() or FAN_FAULT_RACK
    fleet = build_fleet()
    topics = {d.device_id: d.topic for d in fleet}

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pid-simulator")
    client.connect_async(host, port)
    client.loop_start()

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    def publish(payload: dict) -> None:
        client.publish(topics[payload["device_id"]], json.dumps(payload), qos=1)

    timers: list[threading.Timer] = []
    start = datetime.now(timezone.utc)
    tick = 0
    last_flush = time.monotonic()
    log.info("publishing %d devices to %s:%d dirty_rate=%s resumed_total=%d",
             len(fleet), host, port, dirty_rate, total)
    next_tick = time.monotonic()
    outage_active = False
    while not stop.is_set():
        # Timestamp derives from the tick index, not the wall clock, so two ticks can never
        # share a second (a clean message must not look like a duplicate downstream).
        now = start + timedelta(seconds=tick * interval)
        tick += 1
        wall_now = datetime.now(timezone.utc)
        in_outage = is_in_outage(wall_now, dropout_interval_s, dropout_duration_s)
        if in_outage != outage_active:
            if in_outage:
                log.info("Simulating device outage for %s (duration %ds)", dropout_device, dropout_duration_s)
                window_start_s = int(wall_now.timestamp() // dropout_interval_s) * int(dropout_interval_s)
                injector.record_dropout(dropout_device, wall_now, dropout_duration_s, window_start_s=window_start_s)
                injector.write_ground_truth(gt_path, total)
                last_flush = time.monotonic()
            else:
                log.info("Device %s recovered from outage, resuming telemetry", dropout_device)
            outage_active = in_outage
        for dev in fleet:
            if in_outage and dev.device_id == dropout_device:
                continue
            total += 1
            for em in injector.process(
                make_payload(dev, now, rng, surge_every, fan_fault_every, fan_fault_rack),
                now,
            ):
                if em.delay_s > 0:
                    t = threading.Timer(em.delay_s, publish, args=(em.payload,))
                    timers.append(t)
                    t.start()
                else:
                    publish(em.payload)
        timers = [t for t in timers if t.is_alive()]
        if time.monotonic() - last_flush >= gt_flush_s:
            injector.write_ground_truth(gt_path, total)
            last_flush = time.monotonic()
        next_tick += interval
        stop.wait(max(0.0, next_tick - time.monotonic()))

    # Deliver pending duplicates before closing: they are already counted in the ground truth.
    for t in timers:
        t.join()
    injector.write_ground_truth(gt_path, total)
    client.loop_stop()
    client.disconnect()
    log.info("stopped; %d messages generated, %d injected", total, len(injector.events))


if __name__ == "__main__":
    main()
