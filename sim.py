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
import secrets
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
DATASET_EVENT_LABELS = EVENT_LABELS + (
    "Hardware / sensor fault",
    "Humidity / thermal drift",
)


@dataclass(frozen=True)
class SyntheticEvent:
    event_id: int
    label: str
    nodes: tuple[int, ...]
    start_step: int
    end_step: int
    local: bool = False
    primary_node: int | None = None
    attenuations: tuple[float, ...] = ()
    subtype: str | None = None
    step_effects: tuple[dict[str, float], ...] = ()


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


def node_distance_m(first: int, second: int) -> float:
    lat1, lon1 = node_coordinates(first)
    lat2, lon2 = node_coordinates(second)
    radius = 6_371_000.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    haversine = (
        math.sin(delta_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2
    )
    return 2.0 * radius * math.asin(math.sqrt(haversine))


LIVE_CENTER = (40.3765, 49.8355)
LIVE_BOUNDS = (40.3720, 40.3810, 49.8250, 49.8460)
LIVE_NEIGHBOR_RADIUS_METERS = 550.0
LIVE_PLUME_RADIUS_METERS = 650.0
LIVE_MIN_INITIAL_DISTANCE_METERS = 60.0
LIVE_MIN_MOVING_DISTANCE_METERS = 40.0
LIVE_MOBILE_LEASH_METERS = 150.0


def coordinate_distance_m(
    first: tuple[float, float], second: tuple[float, float]
) -> float:
    lat1, lon1 = first
    lat2, lon2 = second
    radius = 6_371_000.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    haversine = (
        math.sin(delta_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2
    )
    return 2.0 * radius * math.asin(math.sqrt(haversine))


def live_neighbor_counts(
    layout: list[tuple[float, float]],
    radius_m: float = LIVE_NEIGHBOR_RADIUS_METERS,
) -> list[int]:
    return [
        sum(
            coordinate_distance_m(point, other) <= radius_m
            for other_index, other in enumerate(layout)
            if other_index != index
        )
        for index, point in enumerate(layout)
    ]


def _layout_is_connected(layout: list[tuple[float, float]]) -> bool:
    if not layout:
        return False
    reached = {0}
    frontier = [0]
    while frontier:
        current = frontier.pop()
        for other in range(len(layout)):
            if (
                other not in reached
                and coordinate_distance_m(layout[current], layout[other])
                <= LIVE_NEIGHBOR_RADIUS_METERS
            ):
                reached.add(other)
                frontier.append(other)
    return len(reached) == len(layout)


def _layout_meets_spatial_constraints(
    layout: list[tuple[float, float]],
    bounds: tuple[float, float, float, float],
    minimum_distance_m: float,
) -> bool:
    lat_min, lat_max, lon_min, lon_max = bounds
    if len(layout) != NODE_COUNT or any(
        not all(math.isfinite(value) for value in point)
        or not lat_min <= point[0] <= lat_max
        or not lon_min <= point[1] <= lon_max
        for point in layout
    ):
        return False
    if any(
        coordinate_distance_m(layout[first], layout[second]) < minimum_distance_m
        for first in range(NODE_COUNT)
        for second in range(first + 1, NODE_COUNT)
    ):
        return False
    if min(live_neighbor_counts(layout), default=0) < 2:
        return False
    return _layout_is_connected(layout)


def build_live_layout(
    rng: random.Random,
    center: tuple[float, float] = LIVE_CENTER,
    bounds: tuple[float, float, float, float] = LIVE_BOUNDS,
    max_attempts: int = 20_000,
) -> list[tuple[float, float]]:
    lat_min, lat_max, lon_min, lon_max = bounds
    if (
        not all(math.isfinite(value) for value in (*center, *bounds))
        or lat_min >= lat_max
        or lon_min >= lon_max
        or not lat_min <= center[0] <= lat_max
        or not lon_min <= center[1] <= lon_max
    ):
        raise ValueError("live center and bounds must be finite and ordered")

    for _ in range(max_attempts):
        layout = [
            (
                round(center[0] + rng.uniform(lat_min - center[0], lat_max - center[0]), 5),
                round(center[1] + rng.uniform(lon_min - center[1], lon_max - center[1]), 5),
            )
            for _node in range(NODE_COUNT)
        ]
        if not _layout_meets_spatial_constraints(
            layout, bounds, LIVE_MIN_INITIAL_DISTANCE_METERS
        ):
            continue
        nearest = [
            min(
                coordinate_distance_m(point, other)
                for other_index, other in enumerate(layout)
                if other_index != index
            )
            for index, point in enumerate(layout)
        ]
        mean = sum(nearest) / len(nearest)
        variance = sum((distance - mean) ** 2 for distance in nearest) / len(nearest)
        if (
            len({point[0] for point in layout}) < 8
            or len({point[1] for point in layout}) < 8
            or math.sqrt(variance) < 20.0
        ):
            continue
        return layout
    raise RuntimeError("could not generate a valid non-grid live node layout")


def _move_toward(
    start: tuple[float, float],
    target: tuple[float, float],
    distance_m: float,
) -> tuple[float, float]:
    total_distance = coordinate_distance_m(start, target)
    if total_distance <= distance_m or total_distance == 0:
        return target
    ratio = distance_m / total_distance
    return (
        round(start[0] + (target[0] - start[0]) * ratio, 5),
        round(start[1] + (target[1] - start[1]) * ratio, 5),
    )


def _offset_position(
    position: tuple[float, float], east_m: float, north_m: float
) -> tuple[float, float]:
    latitude, longitude = position
    return (
        round(latitude + north_m / 111_320.0, 5),
        round(
            longitude
            + east_m
            / (111_320.0 * math.cos(math.radians(latitude))),
            5,
        ),
    )


def _valid_mobile_step(
    layout: list[tuple[float, float]],
    anchors: list[tuple[float, float]],
    mobile_nodes: tuple[int, ...],
    bounds: tuple[float, float, float, float],
) -> bool:
    if not _layout_meets_spatial_constraints(
        layout, bounds, LIVE_MIN_MOVING_DISTANCE_METERS
    ):
        return False
    return all(
        coordinate_distance_m(layout[node], anchors[node])
        <= LIVE_MOBILE_LEASH_METERS
        for node in mobile_nodes
    )


def advance_live_layout(
    layout: list[tuple[float, float]],
    anchors: list[tuple[float, float]],
    mobile_nodes: tuple[int, ...],
    headings: dict[int, float],
    rng: random.Random,
    speed: float,
    bounds: tuple[float, float, float, float] = LIVE_BOUNDS,
) -> list[tuple[float, float]]:
    if not math.isfinite(speed) or speed <= 0:
        raise ValueError("simulation speed must be positive and finite")
    next_layout = list(layout)
    lat_min, lat_max, lon_min, lon_max = bounds
    step_distance = rng.uniform(1.0, 1.5) * STEP_SECONDS / speed

    for node in mobile_nodes:
        current = next_layout[node]
        anchor = anchors[node]
        heading = headings[node] + rng.gauss(0.0, 0.45)
        headings[node] = heading
        candidate = _offset_position(
            current,
            math.sin(heading) * step_distance,
            math.cos(heading) * step_distance,
        )
        candidate = (
            min(lat_max, max(lat_min, candidate[0])),
            min(lon_max, max(lon_min, candidate[1])),
        )
        if coordinate_distance_m(candidate, anchor) > LIVE_MOBILE_LEASH_METERS:
            candidate = _move_toward(candidate, anchor, LIVE_MOBILE_LEASH_METERS)

        trial = list(next_layout)
        trial[node] = candidate
        if _valid_mobile_step(trial, anchors, mobile_nodes, bounds):
            next_layout = trial
            continue

        north = (anchor[0] - current[0]) * 111_320.0
        east = (
            (anchor[1] - current[1])
            * 111_320.0
            * math.cos(math.radians(current[0]))
        )
        headings[node] = math.atan2(east, north)
        distance_to_anchor = coordinate_distance_m(current, anchor)
        for fraction in (1.0, 0.5, 0.25, 0.1):
            returning = _move_toward(
                current,
                anchor,
                min(distance_to_anchor, step_distance * fraction),
            )
            trial = list(next_layout)
            trial[node] = returning
            if _valid_mobile_step(trial, anchors, mobile_nodes, bounds):
                next_layout = trial
                break

    return next_layout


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
    event_effects: dict[str, float] | None = None,
    attenuation: float = 1.0,
    lat: float | None = None,
    lon: float | None = None,
) -> dict:
    _, base_gas_ratio, base_noise = ZONES[index % 4]
    rush = rush_hour_intensity(timestamp)
    gas_ratio = min(1.20, max(0.0, base_gas_ratio - 0.08 * rush + rng.gauss(0, 0.012)))
    noise_idx = min(100.0, max(0.0, base_noise + 14.0 * rush + rng.gauss(0, 2.0)))
    hour = (
        timestamp.hour
        + timestamp.minute / 60.0
        + timestamp.second / 3600.0
        + timestamp.microsecond / 3_600_000_000.0
    )
    temp = 18.0 + 7.0 * math.sin(2 * math.pi * (hour / 24)) + rng.gauss(0, 0.8)
    rh = min(100.0, max(20.0, 58.0 + rng.gauss(0, 5.0)))
    noise_hits = 0
    event_id = None
    noise_peak_delta = 0.0

    if event is not None:
        event_id = event.event_id
        if event_effects is None:
            if event.label == "Combustion / chemical fumes":
                event_effects = {
                    "gas_factor": rng.uniform(0.55, 0.70),
                    "temp_delta": rng.uniform(2.0, 4.0),
                }
            elif event.label == "Heavy traffic":
                event_effects = {
                    "noise_delta": rng.uniform(10.0, 18.0),
                    "gas_delta": -rng.uniform(0.06, 0.12),
                }
            elif event.label == "Horn / siren / impulsive noise":
                event_effects = {"noise_peak_delta": rng.uniform(22.0, 35.0)}
            elif event.label == "General multivariate anomaly":
                event_effects = {
                    "temp_delta": rng.uniform(8.0, 15.0),
                    "rh_delta": rng.uniform(15.0, 25.0),
                    "noise_delta": rng.uniform(4.0, 8.0),
                }
            elif event.label == "Hardware / sensor fault":
                if event.subtype == "flatline":
                    event_effects = {
                        "gas_ratio": rng.uniform(0.55, 0.95),
                        "noise_idx": rng.uniform(35.0, 75.0),
                    }
                else:
                    event_effects = {}
            elif event.label == "Humidity / thermal drift":
                event_effects = {"rh": rng.uniform(88.0, 95.0)}

        if event.label == "Combustion / chemical fumes":
            gas_ratio += gas_ratio * (event_effects["gas_factor"] - 1.0) * attenuation
            temp += event_effects["temp_delta"] * attenuation
        elif event.label == "Heavy traffic":
            gas_ratio += event_effects["gas_delta"] * attenuation
            noise_idx += event_effects["noise_delta"] * attenuation
        elif event.label == "Horn / siren / impulsive noise":
            noise_hits = rng.randint(1, 4)
            noise_peak_delta = event_effects["noise_peak_delta"]
        elif event.label == "General multivariate anomaly":
            temp += event_effects["temp_delta"]
            rh += event_effects["rh_delta"]
            noise_idx += event_effects["noise_delta"]
        elif event.label == "Hardware / sensor fault":
            if event.subtype == "flatline":
                gas_ratio = event_effects["gas_ratio"]
                noise_idx = event_effects["noise_idx"]
            elif event.subtype == "rail":
                gas_ratio = 1.25
            elif event.subtype == "temp_spike":
                temp += 15.0
        elif event.label == "Humidity / thermal drift":
            rh = event_effects["rh"]
            gas_ratio += event_effects.get("gas_delta", 0.0)

    gas_ratio = min(
        1.25 if event is not None and event.subtype == "rail" else 1.20,
        max(0.0, gas_ratio),
    )
    gas_voltage = min(2.50, max(0.0, gas_ratio * 2.00))
    gas_raw = round((gas_voltage / 2.50) * 4095)
    noise_idx = round(noise_idx, 2)
    noise_peak = max(noise_idx, round(noise_idx + abs(rng.gauss(0, 3.0)), 2))
    if event is not None and event.label == "Horn / siren / impulsive noise":
        noise_peak = max(noise_peak, round(noise_idx + noise_peak_delta, 2))
    if event is not None and event.label == "Hardware / sensor fault" and event.subtype == "rail":
        gas_raw = 4095

    if lat is None and lon is None:
        packet_lat, packet_lon = node_coordinates(index)
    elif lat is None or lon is None:
        raise ValueError("lat and lon overrides must be provided together")
    else:
        packet_lat, packet_lon = lat, lon
    packet = {
        "schema_version": 1,
        "seq": seq,
        "node_id": "sim-{0:02d}".format(index),
        "ts": utc_timestamp(timestamp),
        "time_src": "sim",
        "mode": "fixed",
        "lat": packet_lat,
        "lon": packet_lon,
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
    if event_count >= 40:
        labels: list[tuple[str, str | None]] = []
        hardware_subtypes = ["flatline"] * 3 + ["rail"] * 3 + ["temp_spike"] * 3
        rng.shuffle(hardware_subtypes)
        labels.extend((DATASET_EVENT_LABELS[4], subtype) for subtype in hardware_subtypes)
        labels.extend((DATASET_EVENT_LABELS[5], None) for _ in range(9))
        original_count = event_count - 18
        labels.extend(
            (EVENT_LABELS[index % len(EVENT_LABELS)], None)
            for index in range(original_count)
        )
        rng.shuffle(labels)
    else:
        labels = [(rng.choice(EVENT_LABELS), None) for _ in range(event_count)]

    events: list[SyntheticEvent] = []
    schedule: dict[tuple[int, int], SyntheticEvent] = {}
    occupied_steps: set[int] = set()
    start_utc = start.astimezone(UTC)

    def valid_traffic_step(step: int, duration: int) -> bool:
        first = start_utc + timedelta(seconds=step * STEP_SECONDS)
        last = start_utc + timedelta(seconds=(step + duration - 1) * STEP_SECONDS)
        return (
            7 <= first.astimezone(BAKU).hour <= 21
            and 7 <= last.astimezone(BAKU).hour <= 21
        )

    def available(starts: range, duration: int, traffic_only: bool) -> list[int]:
        return [
            step for step in starts
            if step + duration <= total_steps
            and (not traffic_only or valid_traffic_step(step, duration))
            and not any(active in occupied_steps
                        for active in range(step, step + duration))
        ]

    for event_number, (label, subtype) in enumerate(labels):
        segment_start = event_number * total_steps // event_count
        segment_end = (event_number + 1) * total_steps // event_count
        if label == "Humidity / thermal drift":
            duration = rng.randint(24, 48)
        elif label == "Hardware / sensor fault" and subtype == "flatline":
            duration = rng.randint(12, 18)
        else:
            duration = rng.randint(6, 18)
        duration = min(duration, total_steps)
        traffic_only = label == "Heavy traffic"
        starts = available(range(segment_start, segment_end), duration, traffic_only)
        if not starts:
            starts = available(range(total_steps - duration + 1), duration, traffic_only)
        if not starts:
            raise ValueError("unable to schedule event within the requested simulation period")
        start_step = rng.choice(starts)
        end_step = start_step + duration
        for active_step in range(start_step, end_step):
            occupied_steps.add(active_step)

        primary = rng.randrange(NODE_COUNT)
        local = (
            label in ("Combustion / chemical fumes", "Heavy traffic")
            and rng.random() < 0.20
        )
        if label in ("Combustion / chemical fumes", "Heavy traffic") and not local:
            nodes = tuple(sorted(
                node for node in range(NODE_COUNT)
                if node == primary or node_distance_m(primary, node) <= 450.0
            ))
        else:
            nodes = (primary,)
        attenuations = tuple(
            1.0 if node == primary
            else max(0.0, 1.0 - node_distance_m(primary, node) / 900.0)
            for node in nodes
        )

        if label == "Hardware / sensor fault" and subtype == "flatline":
            shared_effect = {
                "gas_ratio": rng.uniform(0.55, 0.95),
                "noise_idx": rng.uniform(35.0, 75.0),
            }
            step_effects = tuple(dict(shared_effect) for _ in range(duration))
        else:
            step_effects = []
            for tick in range(duration):
                if label == "Combustion / chemical fumes":
                    effect = {
                        "gas_factor": rng.uniform(0.55, 0.70),
                        "temp_delta": rng.uniform(2.0, 4.0),
                    }
                elif label == "Heavy traffic":
                    effect = {
                        "noise_delta": rng.uniform(10.0, 18.0),
                        "gas_delta": -rng.uniform(0.06, 0.12),
                    }
                elif label == "Horn / siren / impulsive noise":
                    effect = {"noise_peak_delta": rng.uniform(22.0, 35.0)}
                elif label == "General multivariate anomaly":
                    effect = {
                        "temp_delta": rng.uniform(8.0, 15.0),
                        "rh_delta": rng.uniform(15.0, 25.0),
                        "noise_delta": rng.uniform(4.0, 8.0),
                    }
                elif label == "Hardware / sensor fault":
                    effect = {}
                else:
                    effect = {
                        "rh": rng.uniform(88.0, 95.0),
                        "gas_delta": -0.10 * tick / max(1, duration - 1),
                    }
                step_effects.append(effect)
            step_effects = tuple(step_effects)

        event = SyntheticEvent(
            event_id=event_number + 1,
            label=label,
            nodes=nodes,
            start_step=start_step,
            end_step=end_step,
            local=local,
            primary_node=primary,
            attenuations=attenuations,
            subtype=subtype,
            step_effects=step_effects,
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
                "local": event.local,
                "start_ts": utc_timestamp(
                    start + timedelta(seconds=event.start_step * STEP_SECONDS)
                ),
                "end_ts": utc_timestamp(
                    start + timedelta(seconds=(event.end_step - 1) * STEP_SECONDS)
                ),
                **({"subtype": event.subtype} if event.subtype is not None else {}),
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
                event = schedule.get((step, node))
                if event is None:
                    packet = make_packet(node, clock.now, seq, rng)
                else:
                    event_effects = event.step_effects[step - event.start_step]
                    attenuation = event.attenuations[event.nodes.index(node)]
                    packet = make_packet(
                        node,
                        clock.now,
                        seq,
                        rng,
                        event,
                        event_effects,
                        attenuation,
                    )
                dataset.write(json.dumps(packet, separators=(",", ":"), allow_nan=False))
                dataset.write("\n")
            clock.advance()
    if labels_path is not None:
        labels_path.parent.mkdir(parents=True, exist_ok=True)
        with labels_path.open("w", encoding="utf-8", newline="\n") as labels_file:
            json.dump(event_labels(events, start), labels_file, indent=2)
            labels_file.write("\n")


class LiveEventScheduler:
    def __init__(self, rng: random.Random):
        self.rng = rng
        self.next_event_step = rng.randint(8, 18)
        self.active_event: tuple[int, str, int, int, int, bool] | None = None
        self.next_event_id = 1

    def events_for_step(
        self,
        step: int,
        layout: list[tuple[float, float]],
        timestamp: datetime | None = None,
    ) -> dict[int, tuple[SyntheticEvent, dict[str, float], float]]:
        if self.active_event is not None and step >= self.active_event[4]:
            self.active_event = None
        if self.active_event is None and step >= self.next_event_step:
            duration = self.rng.randint(8, 15)
            valid_traffic_time = timestamp is None
            if timestamp is not None:
                first = timestamp.astimezone(BAKU)
                last = (
                    timestamp + timedelta(seconds=(duration - 1) * STEP_SECONDS)
                ).astimezone(BAKU)
                valid_traffic_time = (
                    7 <= first.hour <= 21 and 7 <= last.hour <= 21
                )
            labels = tuple(
                label
                for label in EVENT_LABELS
                if label != "Heavy traffic" or valid_traffic_time
            )
            label = self.rng.choice(labels)
            primary = self.rng.randrange(NODE_COUNT)
            local = (
                label in ("Combustion / chemical fumes", "Heavy traffic")
                and self.rng.random() < 0.20
            )
            self.active_event = (
                self.next_event_id,
                label,
                primary,
                step,
                step + duration,
                local,
            )
            self.next_event_id += 1
            self.next_event_step = step + duration + self.rng.randint(18, 30)

        if self.active_event is None:
            return {}

        event_id, label, primary, start_step, end_step, local = self.active_event
        is_plume = label in ("Combustion / chemical fumes", "Heavy traffic")
        nodes = tuple(
            index
            for index, position in enumerate(layout)
            if index == primary
            or (
                is_plume
                and not local
                and coordinate_distance_m(layout[primary], position)
                <= LIVE_PLUME_RADIUS_METERS
            )
        )
        attenuations = tuple(
            1.0
            if node == primary
            else max(
                0.0,
                1.0
                - coordinate_distance_m(layout[primary], layout[node]) / 900.0,
            )
            for node in nodes
        )
        event = SyntheticEvent(
            event_id=event_id,
            label=label,
            nodes=nodes,
            start_step=start_step,
            end_step=end_step,
            local=local,
            primary_node=primary,
            attenuations=attenuations,
        )
        if label == "Combustion / chemical fumes":
            effects = {
                "gas_factor": self.rng.uniform(0.55, 0.70),
                "temp_delta": self.rng.uniform(2.0, 4.0),
            }
        elif label == "Heavy traffic":
            effects = {
                "noise_delta": self.rng.uniform(10.0, 18.0),
                "gas_delta": -self.rng.uniform(0.06, 0.12),
            }
        elif label == "Horn / siren / impulsive noise":
            effects = {"noise_peak_delta": self.rng.uniform(22.0, 35.0)}
        else:
            effects = {
                "temp_delta": self.rng.uniform(8.0, 15.0),
                "rh_delta": self.rng.uniform(15.0, 25.0),
                "noise_delta": self.rng.uniform(4.0, 8.0),
            }
        return {
            node: (event, effects, attenuation)
            for node, attenuation in zip(nodes, attenuations)
        }


def iter_live_steps(
    clock: SimulationClock,
    rng: random.Random,
    layout: list[tuple[float, float]] | None = None,
    mobile_nodes: tuple[int, ...] = (),
    speed: float = 1.0,
    bounds: tuple[float, float, float, float] = LIVE_BOUNDS,
) -> Iterator[list[tuple[dict, str]]]:
    positions = list(layout) if layout is not None else [
        node_coordinates(node) for node in range(NODE_COUNT)
    ]
    anchors = list(positions)
    headings = {node: rng.uniform(-math.pi, math.pi) for node in mobile_nodes}
    scheduler = LiveEventScheduler(rng)
    seq = 0
    step_index = 0
    while True:
        if step_index:
            positions = advance_live_layout(
                positions,
                anchors,
                mobile_nodes,
                headings,
                rng,
                speed,
                bounds,
            )
        scheduled_events = scheduler.events_for_step(
            step_index,
            positions,
            timestamp=clock.now,
        )
        messages = []
        for node in range(NODE_COUNT):
            seq += 1
            event_info = scheduled_events.get(node)
            if event_info is None:
                packet = make_packet(
                    node,
                    clock.now,
                    seq,
                    rng,
                    lat=positions[node][0],
                    lon=positions[node][1],
                )
                event_label = "Normal"
            else:
                event, event_effects, attenuation = event_info
                packet = make_packet(
                    node,
                    clock.now,
                    seq,
                    rng,
                    event,
                    event_effects,
                    attenuation,
                    lat=positions[node][0],
                    lon=positions[node][1],
                )
                event_label = event.label
            if node in mobile_nodes:
                packet["mode"] = "mobile"
            ground_truth = {
                "node_id": packet["node_id"],
                "ts": packet["ts"],
                "label": event_label,
            }
            messages.append((packet, json.dumps(ground_truth, separators=(",", ":"))))
        yield messages
        clock.advance()
        step_index += 1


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


async def run_live(
    speed: float,
    seed: int | None = None,
    mobile_count: int = 4,
    center: tuple[float, float] = LIVE_CENTER,
    bounds: tuple[float, float, float, float] = LIVE_BOUNDS,
) -> None:
    try:
        import aiomqtt
    except ImportError as exc:
        raise RuntimeError("aiomqtt is required for live MQTT publishing") from exc

    if not 0 <= mobile_count <= NODE_COUNT:
        raise ValueError("mobile count must be between 0 and {0}".format(NODE_COUNT))
    run_seed = secrets.randbits(64) if seed is None else seed
    rng = random.Random(run_seed)
    layout = build_live_layout(rng, center, bounds)
    mobile_nodes = tuple(sorted(rng.sample(range(NODE_COUNT), mobile_count)))
    print("Live simulation seed: {0}".format(run_seed), flush=True)
    print(
        "Live layout: {0}".format(
            ", ".join(
                "sim-{0:02d}=({1:.5f}, {2:.5f})".format(index, *position)
                for index, position in enumerate(layout)
            )
        ),
        flush=True,
    )
    print(
        "Mobile nodes: {0}".format(
            ", ".join("sim-{0:02d}".format(node) for node in mobile_nodes)
            or "none"
        ),
        flush=True,
    )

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
    messages = iter_live_steps(
        clock,
        rng,
        layout=layout,
        mobile_nodes=mobile_nodes,
        speed=speed,
        bounds=bounds,
    )
    loop = asyncio.get_running_loop()
    next_tick = loop.time()
    async with aiomqtt.Client(**client_options) as client:
        for step in messages:
            for packet, ground_truth in step:
                await client.publish(
                    "city/{0}/data".format(packet["node_id"]),
                    json.dumps(packet, separators=(",", ":"), allow_nan=False),
                    qos=1,
                )
                await client.publish("city/gt", ground_truth, qos=1)
            next_tick += clock.wall_delay
            delay = next_tick - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            else:
                now_utc = datetime.now(UTC)
                if (now_utc - clock.now).total_seconds() > 15.0:
                    clock.now = now_utc - timedelta(seconds=STEP_SECONDS)
                    next_tick = loop.time()


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Simulate city air and noise telemetry")
    parser.add_argument("--speed", type=positive_float, default=1.0)
    parser.add_argument(
        "--seed",
        dest="live_seed",
        type=int,
        default=int(os.environ["LIVE_SEED"]) if os.getenv("LIVE_SEED") else None,
    )
    parser.add_argument(
        "--mobile",
        type=nonnegative_int,
        default=int(os.getenv("LIVE_MOBILE", "4")),
    )
    parser.add_argument(
        "--center-lat",
        type=float,
        default=float(os.getenv("LIVE_CENTER_LAT", str(LIVE_CENTER[0]))),
    )
    parser.add_argument(
        "--center-lon",
        type=float,
        default=float(os.getenv("LIVE_CENTER_LON", str(LIVE_CENTER[1]))),
    )
    parser.add_argument(
        "--lat-min",
        type=float,
        default=float(os.getenv("LIVE_LAT_MIN", str(LIVE_BOUNDS[0]))),
    )
    parser.add_argument(
        "--lat-max",
        type=float,
        default=float(os.getenv("LIVE_LAT_MAX", str(LIVE_BOUNDS[1]))),
    )
    parser.add_argument(
        "--lon-min",
        type=float,
        default=float(os.getenv("LIVE_LON_MIN", str(LIVE_BOUNDS[2]))),
    )
    parser.add_argument(
        "--lon-max",
        type=float,
        default=float(os.getenv("LIVE_LON_MAX", str(LIVE_BOUNDS[3]))),
    )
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
        asyncio.run(
            run_live(
                args.speed,
                seed=args.live_seed,
                mobile_count=args.mobile,
                center=(args.center_lat, args.center_lon),
                bounds=(args.lat_min, args.lat_max, args.lon_min, args.lon_max),
            )
        )


if __name__ == "__main__":
    main()
