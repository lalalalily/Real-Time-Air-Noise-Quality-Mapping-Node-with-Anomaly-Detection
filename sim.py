"""City telemetry simulator and deterministic dataset generator."""

import argparse
import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import random
import ssl
from typing import Iterator
from zoneinfo import ZoneInfo

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

if load_dotenv is not None:
    load_dotenv()


UTC = timezone.utc
BAKU = ZoneInfo("Asia/Baku")
STEP_SECONDS = 5
NODE_COUNT = 12
ZONES = (
    ("highway", 0.80, 68.0),
    ("industrial", 0.75, 62.0),
    ("residential", 0.95, 42.0),
    ("park", 1.00, 28.0),
)
EVENT_LABELS = (
    "Combustion / chemical fumes",
    "Heavy traffic",
    "Horn / siren / impulsive noise",
    "General multivariate anomaly",
)


@dataclass(frozen=True)
class SyntheticEvent:
    event_id: int
    label: str
    nodes: tuple[int, ...]
    start_step: int
    end_step: int


class SimulationClock:
    def __init__(self, start: datetime, speed: float = 1.0):
        if not math.isfinite(speed) or speed <= 0:
            raise ValueError("speed must be a positive finite number")
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("simulation start must include a UTC timezone")
        self.now = start.astimezone(UTC)
        self.wall_delay = STEP_SECONDS / speed

    def advance(self) -> None:
        self.now += timedelta(seconds=STEP_SECONDS)


def utc_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def node_coordinates(index: int) -> tuple[float, float]:
    if not 0 <= index < NODE_COUNT:
        raise ValueError("node index must be between 0 and 11")
    return (
        round(40.5897 + 0.004 * (index // 4), 5),
        round(49.6686 + 0.005 * (index % 4), 5),
    )


def rush_hour_intensity(timestamp: datetime) -> float:
    local_time = timestamp.astimezone(BAKU)
    hour = local_time.hour + local_time.minute / 60 + local_time.second / 3600
    morning = math.exp(-0.5 * ((hour - 8.5) / 0.8) ** 2)
    evening = math.exp(-0.5 * ((hour - 18.0) / 1.0) ** 2)
    return max(morning, evening)


def make_packet(
    index: int,
    timestamp: datetime,
    seq: int,
    rng: random.Random,
    event: SyntheticEvent | None = None,
) -> dict:
    _, base_gas_ratio, base_noise = ZONES[index % 4]
    rush = rush_hour_intensity(timestamp)
    gas_ratio = min(1.0, max(0.0, base_gas_ratio - 0.08 * rush + rng.gauss(0, 0.012)))
    noise_idx = min(100.0, max(0.0, base_noise + 14.0 * rush + rng.gauss(0, 2.0)))
    temp = 18.0 + 7.0 * math.sin(2 * math.pi * (timestamp.hour / 24)) + rng.gauss(0, 0.8)
    rh = min(100.0, max(20.0, 58.0 + rng.gauss(0, 5.0)))
    noise_hits = 0
    event_id = None

    if event is not None:
        event_id = event.event_id
        if event.label == "Combustion / chemical fumes":
            gas_ratio = rng.uniform(0.38, 0.52)
            noise_idx = min(noise_idx, 65.0)
        elif event.label == "Heavy traffic":
            gas_ratio = rng.uniform(0.65, 0.77)
            noise_idx = rng.uniform(72.0, 79.0)
        elif event.label == "Horn / siren / impulsive noise":
            gas_ratio = max(gas_ratio, 0.70)
            noise_idx = min(noise_idx, 65.0)
            noise_hits = rng.randint(1, 4)
        else:
            temp = rng.uniform(38.0, 43.0)
            rh = rng.uniform(25.0, 45.0)
            noise_idx = min(noise_idx, 65.0)

    gas_voltage = min(2.50, max(0.0, gas_ratio * 2.00))
    gas_raw = round((gas_voltage / 2.50) * 4095)
    noise_idx = round(noise_idx, 2)
    noise_peak = max(noise_idx, round(noise_idx + abs(rng.gauss(0, 3.0)), 2))
    if event is not None and event.label == "Horn / siren / impulsive noise":
        noise_peak = max(noise_peak, round(noise_idx + rng.uniform(22.0, 35.0), 2))

    lat, lon = node_coordinates(index)
    packet = {
        "schema_version": 1,
        "seq": seq,
        "node_id": "sim-{0:02d}".format(index),
        "ts": utc_timestamp(timestamp),
        "time_src": "sim",
        "mode": "fixed",
        "lat": lat,
        "lon": lon,
        "fix": True,
        "sats": 8,
        "gas_raw": gas_raw,
        "gas_ratio": round(gas_ratio, 4),
        "temp": round(temp, 2),
        "rh": round(rh, 2),
        "noise_idx": noise_idx,
        "noise_peak": noise_peak,
        "noise_hits": noise_hits,
        "edge_alert": False,
        "sim": True,
    }
    return packet


def make_events(
    days: int, start: datetime, event_count: int, seed: int
) -> tuple[list[SyntheticEvent], dict[tuple[int, int], SyntheticEvent]]:
    total_steps = days * 24 * 60 * 60 // STEP_SECONDS
    if event_count < 0:
        raise ValueError("events must not be negative")
    if event_count > total_steps:
        raise ValueError("events cannot exceed the number of simulation steps")

    rng = random.Random(seed)
    events: list[SyntheticEvent] = []
    schedule: dict[tuple[int, int], SyntheticEvent] = {}
    for event_number in range(event_count):
        segment_start = event_number * total_steps // event_count
        segment_end = (event_number + 1) * total_steps // event_count
        start_step = rng.randrange(segment_start, segment_end)
        duration = min(rng.randint(6, 18), total_steps - start_step)
        node_count = rng.randint(1, 3)
        nodes = tuple(sorted(rng.sample(range(NODE_COUNT), node_count)))
        event = SyntheticEvent(
            event_id=event_number + 1,
            label=rng.choice(EVENT_LABELS),
            nodes=nodes,
            start_step=start_step,
            end_step=start_step + duration,
        )
        events.append(event)
        for step in range(event.start_step, event.end_step):
            for node in event.nodes:
                schedule[(step, node)] = event
    return events, schedule


def event_labels(events: list[SyntheticEvent], start: datetime) -> list[dict]:
    labels = []
    for event in events:
        labels.append(
            {
                "event_id": event.event_id,
                "label": event.label,
                "nodes": ["sim-{0:02d}".format(node) for node in event.nodes],
                "start_ts": utc_timestamp(
                    start + timedelta(seconds=event.start_step * STEP_SECONDS)
                ),
                "end_ts": utc_timestamp(
                    start + timedelta(seconds=(event.end_step - 1) * STEP_SECONDS)
                ),
            }
        )
    return labels


def parse_utc(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("start must be an ISO-8601 UTC timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise argparse.ArgumentTypeError("start must be an ISO-8601 UTC timestamp")
    return parsed.astimezone(UTC)


def positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must be a positive integer") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("value must be a positive integer")
    return parsed


def nonnegative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must not be negative") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError("value must not be negative")
    return parsed


def positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("speed must be a positive finite number") from exc
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("speed must be a positive finite number")
    return parsed


def write_dataset(
    days: int,
    start: datetime,
    seed: int,
    event_count: int,
    output: Path,
    labels_path: Path | None = None,
) -> None:
    if days <= 0:
        raise ValueError("days must be positive")
    steps = days * 24 * 60 * 60 // STEP_SECONDS
    events, schedule = make_events(days, start, event_count, seed)
    rng = random.Random(seed)
    clock = SimulationClock(start)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="\n") as dataset:
        seq = 0
        for step in range(steps):
            for node in range(NODE_COUNT):
                seq += 1
                packet = make_packet(node, clock.now, seq, rng, schedule.get((step, node)))
                dataset.write(json.dumps(packet, separators=(",", ":"), allow_nan=False))
                dataset.write("\n")
            clock.advance()
    if labels_path is not None:
        labels_path.parent.mkdir(parents=True, exist_ok=True)
        with labels_path.open("w", encoding="utf-8", newline="\n") as labels_file:
            json.dump(event_labels(events, start), labels_file, indent=2)
            labels_file.write("\n")


def iter_live_steps(
    clock: SimulationClock, rng: random.Random
) -> Iterator[list[tuple[dict, str]]]:
    seq = 0
    while True:
        messages = []
        for node in range(NODE_COUNT):
            seq += 1
            packet = make_packet(node, clock.now, seq, rng)
            ground_truth = {
                "node_id": packet["node_id"],
                "ts": packet["ts"],
                "label": "Normal",
            }
            messages.append((packet, json.dumps(ground_truth, separators=(",", ":"))))
        yield messages
        clock.advance()


def env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in ("1", "true", "yes", "on"):
        return True
    if normalized in ("0", "false", "no", "off"):
        return False
    raise ValueError("{0} must be a boolean value".format(name))


async def run_live(speed: float) -> None:
    try:
        import aiomqtt
    except ImportError as exc:
        raise RuntimeError("aiomqtt is required for live MQTT publishing") from exc

    host = os.getenv("MQTT_HOST", "localhost")
    try:
        port = int(os.getenv("MQTT_PORT", "1883"))
    except ValueError as exc:
        raise ValueError("MQTT_PORT must be an integer") from exc
    if not 1 <= port <= 65535:
        raise ValueError("MQTT_PORT must be between 1 and 65535")
    tls_context = (
        ssl.create_default_context()
        if env_bool("MQTT_TLS") or port == 8883
        else None
    )
    client_options = {
        "hostname": host,
        "port": port,
        "username": os.getenv("MQTT_USER") or None,
        "password": os.getenv("MQTT_PASS") or None,
        "tls_context": tls_context,
    }
    clock = SimulationClock(datetime.now(UTC), speed=speed)
    messages = iter_live_steps(clock, random.Random())
    async with aiomqtt.Client(**client_options) as client:
        for step in messages:
            for packet, ground_truth in step:
                await client.publish(
                    "city/{0}/data".format(packet["node_id"]),
                    json.dumps(packet, separators=(",", ":"), allow_nan=False),
                    qos=1,
                )
                await client.publish("city/gt", ground_truth, qos=1)
            await asyncio.sleep(clock.wall_delay)


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Simulate city air and noise telemetry")
    parser.add_argument("--speed", type=positive_float, default=1.0)
    subparsers = parser.add_subparsers(dest="command")
    dataset = subparsers.add_parser("dataset", help="generate a deterministic JSONL dataset")
    dataset.add_argument("--days", type=positive_int, required=True)
    dataset.add_argument("--start", type=parse_utc, required=True)
    dataset.add_argument("--seed", type=int, required=True)
    dataset.add_argument("--events", type=nonnegative_int, required=True)
    dataset.add_argument("--out", type=Path, required=True)
    dataset.add_argument("--labels", type=Path)
    return parser


def main() -> None:
    args = make_parser().parse_args()
    if args.command == "dataset":
        write_dataset(
            args.days,
            args.start,
            args.seed,
            args.events,
            args.out,
            args.labels,
        )
    else:
        asyncio.run(run_live(args.speed))


if __name__ == "__main__":
    main()
