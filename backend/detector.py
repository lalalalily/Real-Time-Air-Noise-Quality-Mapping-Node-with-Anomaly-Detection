"""Pure in-memory telemetry quality and anomaly detection."""

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
import json
import math
from numbers import Real
from pathlib import Path
import random
from typing import Any
from zoneinfo import ZoneInfo

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest


UTC = timezone.utc
BAKU = ZoneInfo("Asia/Baku")
SENSOR_CHANNELS = (
    "gas_raw",
    "gas_ratio",
    "temp",
    "rh",
    "noise_idx",
    "noise_peak",
    "noise_hits",
)
ROLLING_CHANNELS = ("gas_ratio", "noise_idx", "noise_peak", "temp")
L1_THRESHOLDS = {
    "gas_ratio": ("gas_ratio", lambda value: value < 0.55),
    "noise_idx": ("noise_idx", lambda value: value > 75.0),
    "temp": ("temp", lambda value: value > 35.0),
}
BASELINE_CHANNELS = ("gas_ratio", "noise_idx", "temp")
L4_CHANNELS = ("gas_ratio", "noise_idx", "noise_peak", "temp", "rh")
L3_WINDOW_SIZE = 300
L4_MAX_TRAINING_ROWS = 50_000
L5_RADIUS_METERS = 650.0

last_live_ts: dict[str, datetime] = {}
_flatline_windows: dict[tuple[str, str], deque[float]] = defaultdict(
    lambda: deque(maxlen=10)
)
_rolling_windows: dict[tuple[str, str], deque[tuple[datetime, float]]] = defaultdict(
    lambda: deque(maxlen=60)
)
_l1_streaks: dict[tuple[str, str], tuple[int, datetime, datetime]] = {}
_l3_baselines: dict[tuple[str, int, bool], dict[str, deque[float]]] = {}
_l4_model: IsolationForest | None = None
_l4_score_threshold: float | None = None
_l4_streaks: dict[str, tuple[int, datetime]] = {}
_spatial_history: dict[str, dict[str, Any]] = {}


def reset_detector_state() -> None:
    """Clear in-memory detector history, primarily for isolated replay runs."""
    last_live_ts.clear()
    _flatline_windows.clear()
    _rolling_windows.clear()
    _l1_streaks.clear()
    _l3_baselines.clear()
    _l4_streaks.clear()
    _spatial_history.clear()
    global _l4_model, _l4_score_threshold
    _l4_model = None
    _l4_score_threshold = None


def _baku_context(timestamp: datetime) -> tuple[int, bool]:
    local_time = timestamp.astimezone(BAKU)
    return local_time.hour, local_time.weekday() >= 5


def _feature_vector(packet: dict[str, Any], timestamp: datetime) -> list[float] | None:
    values = [_finite_number(packet.get(field)) for field in L4_CHANNELS]
    if any(value is None for value in values):
        return None
    hour, weekend = _baku_context(timestamp)
    radians = 2.0 * math.pi * hour / 24.0
    return [
        *[float(value) for value in values if value is not None],
        math.sin(radians),
        math.cos(radians),
        float(weekend),
    ]


def _clean_training_row(packet: dict[str, Any]) -> tuple[datetime, list[float]] | None:
    try:
        timestamp = _packet_timestamp(packet["ts"])
    except (KeyError, ValueError):
        return None
    if packet.get("edge_alert") is True:
        return None
    if _finite_number(packet.get("gas_raw")) in (None, 0.0, 4095.0):
        return None
    if any(
        _finite_number(packet.get(field)) is None
        for field in (*L4_CHANNELS, "gas_raw")
    ):
        return None
    features = _feature_vector(packet, timestamp)
    return (timestamp, features) if features is not None else None


def initialize_detector(
    training_path: str | Path = "/app/data/train_data.jsonl",
    baseline_path: str | Path = "/app/data/detector_baseline.joblib",
) -> None:
    """Load cached model state or fit and cache clean training baselines."""
    global _l4_model, _l4_score_threshold
    cache_path = Path(baseline_path)
    if cache_path.is_file():
        state = joblib.load(cache_path)
        _l3_baselines.update(state["l3_baselines"])
        _l4_model = state["l4_model"]
        _l4_score_threshold = float(state["l4_score_threshold"])
        return

    clean_rows: list[tuple[datetime, dict[str, Any], list[float]]] = []
    with Path(training_path).open(encoding="utf-8") as training_file:
        for line in training_file:
            packet = json.loads(line)
            clean = _clean_training_row(packet)
            if clean is not None:
                clean_rows.append((clean[0], packet, clean[1]))
    if len(clean_rows) < 2:
        raise ValueError("at least two clean training rows are required")

    rng = random.Random(42)
    if len(clean_rows) > L4_MAX_TRAINING_ROWS:
        clean_rows = rng.sample(clean_rows, L4_MAX_TRAINING_ROWS)

    baselines: dict[tuple[str, int, bool], dict[str, deque[float]]] = {}
    for timestamp, packet, _ in clean_rows:
        hour, weekend = _baku_context(timestamp)
        key = (packet["node_id"], hour, weekend)
        buckets = baselines.setdefault(
            key, {channel: deque(maxlen=L3_WINDOW_SIZE) for channel in BASELINE_CHANNELS}
        )
        for channel in BASELINE_CHANNELS:
            value = _finite_number(packet.get(channel))
            if value is not None:
                buckets[channel].append(value)
    training_features = np.asarray([row[2] for row in clean_rows], dtype=float)
    model = IsolationForest(
        n_estimators=100, contamination="auto", random_state=42
    )
    model.fit(training_features)
    threshold = float(np.percentile(model.decision_function(training_features), 0.1))

    _l3_baselines.update(baselines)
    _l4_model = model
    _l4_score_threshold = threshold
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {
            "l3_baselines": dict(_l3_baselines),
            "l4_model": _l4_model,
            "l4_score_threshold": _l4_score_threshold,
        },
        cache_path,
    )


def _logical_anomalous_channels(
    l5_channels: set[str],
    l2_channels: dict[str, bool],
    l3_channels: dict[str, bool],
) -> set[str]:
    logical_channels = {
        "gas_ratio": "gas_ratio",
        "noise_idx": "noise",
        "noise_peak": "noise",
        "noise": "noise",
        "temp": "temp",
    }
    anomalous = {
        logical_channels[channel]
        for channel in l5_channels
        if channel in logical_channels
    }
    for channel, triggered in (*l2_channels.items(), *l3_channels.items()):
        if triggered and channel in logical_channels:
            anomalous.add(logical_channels[channel])
    return anomalous


def save_detector_baseline(
    baseline_path: str | Path = "/app/data/detector_baseline.joblib",
) -> None:
    """Persist the current rolling L3 and fitted L4 state."""
    if _l4_model is None or _l4_score_threshold is None:
        raise RuntimeError("detector must be initialized before saving its baseline")
    cache_path = Path(baseline_path)
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {
            "l3_baselines": dict(_l3_baselines),
            "l4_model": _l4_model,
            "l4_score_threshold": _l4_score_threshold,
        },
        cache_path,
    )


def _l3_bucket(
    node_id: str, channel: str, timestamp: datetime
) -> deque[float] | None:
    hour, weekend = _baku_context(timestamp)
    return _l3_baselines.get((node_id, hour, weekend), {}).get(channel)


def _l3_results(
    packet: dict[str, Any], timestamp: datetime, faulty_channels: set[str]
) -> tuple[set[str], dict[str, bool]]:
    node_id = packet["node_id"]
    channel_results: dict[str, bool] = {}
    for channel in BASELINE_CHANNELS:
        value = _finite_number(packet.get(channel))
        bucket = _l3_bucket(node_id, channel, timestamp)
        triggered = False
        if (
            value is not None
            and bucket is not None
            and channel not in faulty_channels
            and not (channel == "gas_ratio" and "gas_raw" in faulty_channels)
            and len(bucket) >= 30
        ):
            samples = np.asarray(bucket, dtype=float)
            median = float(np.median(samples))
            mad = float(np.median(np.abs(samples - median)))
            if mad > 0.0:
                delta = median - value if channel == "gas_ratio" else value - median
                triggered = delta / (1.4826 * mad) > 3.5
        channel_results[channel] = triggered
    return ({"L3"} if any(channel_results.values()) else set()), channel_results


def _l4_result(
    packet: dict[str, Any],
    timestamp: datetime,
    corroborated: bool,
    valid: bool,
) -> bool:
    node_id = packet["node_id"]
    if not valid or _l4_model is None or _l4_score_threshold is None:
        _l4_streaks.pop(node_id, None)
        return False
    features = _feature_vector(packet, timestamp)
    if features is None:
        _l4_streaks.pop(node_id, None)
        return False
    score = float(_l4_model.decision_function([features])[0])
    if score < _l4_score_threshold:
        previous = _l4_streaks.get(node_id)
        if previous is None or (timestamp - previous[1]).total_seconds() > 15:
            count = 1
        else:
            count = previous[0] + 1
        _l4_streaks[node_id] = (count, timestamp)
        return corroborated or count >= 3
    _l4_streaks.pop(node_id, None)
    return False


def _haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius = 6_371_000.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    haversine = (
        math.sin(delta_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2
    )
    return 2.0 * radius * math.asin(math.sqrt(haversine))


def _l5_result(
    packet: dict[str, Any], timestamp: datetime
) -> tuple[bool, bool, set[str]]:
    if packet.get("sim") is not True:
        return False, False, set()
    lat = _finite_number(packet.get("lat"))
    lon = _finite_number(packet.get("lon"))
    if lat is None or lon is None:
        return False, False, set()

    node_id = packet["node_id"]
    residuals: dict[str, float] = {}
    scales: dict[str, float] = {}
    thresholds = {"gas_ratio": 0.10, "noise_idx": 8.0, "temp": 5.0}
    for channel in BASELINE_CHANNELS:
        value = _finite_number(packet.get(channel))
        bucket = _l3_bucket(node_id, channel, timestamp)
        if value is None or bucket is None or not bucket:
            continue
        baseline = float(np.median(bucket))
        residuals[channel] = value - baseline
        values = np.asarray(bucket, dtype=float)
        mad = float(np.median(np.abs(values - baseline)))
        scales[channel] = max(thresholds[channel], 3.5 * 1.4826 * mad)

    neighbors = []
    for other_id, other in _spatial_history.items():
        if other_id == node_id or (timestamp - other["timestamp"]).total_seconds() > 30:
            continue
        distance = _haversine_meters(lat, lon, other["lat"], other["lon"])
        if distance <= L5_RADIUS_METERS:
            neighbors.append((distance, other["residuals"]))

    is_fault = False
    is_plume = False
    anomalous_channels: set[str] = set()
    for channel, residual in residuals.items():
        if channel == "gas_ratio":
            anomalous = residual < -scales[channel]
        else:
            anomalous = residual > scales[channel]
        if not anomalous:
            continue
        anomalous_channels.add(channel)

        channel_neighbors = [
            (distance, neighbor[channel])
            for distance, neighbor in neighbors
            if channel in neighbor
        ]
        weighted_neighbors = [
            (distance, neighbor[channel])
            for distance, neighbor in neighbors
            if channel in neighbor and distance > 1e-6
        ]
        supported = [
            value
            for _, value in channel_neighbors
            if (
                value < -scales[channel]
                if channel == "gas_ratio"
                else value > scales[channel]
            )
        ]
        shared_shift_candidate = (
            len(channel_neighbors) == 1 and len(weighted_neighbors) == 1
        ) or (
            len(channel_neighbors) >= 2
            and len(supported) >= 2
            and len(weighted_neighbors) >= 2
        )
        if shared_shift_candidate:
            weights = [
                1.0 / (distance * distance)
                for distance, _ in weighted_neighbors
            ]
            values = [value for _, value in weighted_neighbors]
            if channel == "noise_idx":
                weighted_residual = 10.0 * math.log10(
                    sum(weight * 10.0 ** (value / 10.0) for weight, value in zip(weights, values))
                    / sum(weights)
                )
            else:
                weighted_residual = sum(
                    weight * value for weight, value in zip(weights, values)
                ) / sum(weights)
            same_direction = (
                weighted_residual < -scales[channel]
                if channel == "gas_ratio"
                else weighted_residual > scales[channel]
            )
            if same_direction:
                is_plume = True
                continue
        if channel_neighbors:
            is_fault = True

    _spatial_history[node_id] = {
        "timestamp": timestamp,
        "lat": lat,
        "lon": lon,
        "residuals": residuals,
    }
    return is_fault, is_plume, anomalous_channels


def _update_l3(
    packet: dict[str, Any],
    timestamp: datetime,
    is_fault: bool,
    is_anomaly: bool,
) -> None:
    if is_fault or is_anomaly:
        return
    node_id = packet["node_id"]
    hour, weekend = _baku_context(timestamp)
    key = (node_id, hour, weekend)
    buckets = _l3_baselines.setdefault(
        key, {channel: deque(maxlen=L3_WINDOW_SIZE) for channel in BASELINE_CHANNELS}
    )
    for channel in BASELINE_CHANNELS:
        value = _finite_number(packet.get(channel))
        if value is not None:
            buckets[channel].append(value)


def _packet_timestamp(value: Any) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("ts must be an ISO-8601 UTC timestamp") from exc
    if not isinstance(value, datetime):
        raise ValueError("ts must be an ISO-8601 UTC timestamp")
    offset = value.utcoffset()
    if value.tzinfo is None or offset is None:
        raise ValueError("ts must be an ISO-8601 UTC timestamp")
    if offset != timedelta(0):
        raise ValueError("ts must be an ISO-8601 UTC timestamp")
    return value.astimezone(UTC)


def _finite_number(value: Any) -> float | None:
    if not isinstance(value, Real):
        return None
    numeric = float(value)
    return numeric if math.isfinite(numeric) else None


def _value_is_faulty(packet: dict[str, Any], field: str) -> bool:
    return _finite_number(packet.get(field)) is None


def _l0_checks(
    packet: dict[str, Any],
    timestamp: datetime,
    now: datetime,
    backfill: bool,
    replay_mode: bool,
    update_history: bool,
) -> tuple[set[str], bool]:
    node_id = packet["node_id"]
    faulty_channels = {
        field for field in SENSOR_CHANNELS if _value_is_faulty(packet, field)
    }

    gas_raw = _finite_number(packet.get("gas_raw"))
    if gas_raw in (0.0, 4095.0):
        faulty_channels.update(("gas_raw", "gas_ratio"))
    if "gas_raw" in faulty_channels:
        faulty_channels.add("gas_ratio")

    for channel in ("gas_raw", "noise_idx"):
        value = _finite_number(packet.get(channel))
        if value is None:
            if update_history:
                _flatline_windows[(node_id, channel)].clear()
            continue
        if channel == "gas_raw" and channel in faulty_channels:
            continue
        if channel == "noise_idx" and channel in faulty_channels:
            continue
        if update_history:
            window = _flatline_windows[(node_id, channel)]
            window.append(value)
            if len(window) == 10 and float(np.std(window)) == 0.0:
                faulty_channels.add(channel)
                if channel == "gas_raw":
                    faulty_channels.add("gas_ratio")

    if not backfill and not replay_mode and (now - timestamp).total_seconds() > 30:
        faulty_channels.add("timestamp")

    if packet.get("mode") == "mobile" and (
        not packet.get("fix") or packet.get("lat") is None or packet.get("lon") is None
    ):
        faulty_channels.add("location")

    return faulty_channels, bool(faulty_channels)


def _l1_results(
    packet: dict[str, Any],
    timestamp: datetime,
    faulty_channels: set[str],
) -> set[str]:
    node_id = packet["node_id"]
    triggered: set[str] = set()
    for rule, (channel, predicate) in L1_THRESHOLDS.items():
        key = (node_id, rule)
        value = _finite_number(packet.get(channel))
        masked = channel in faulty_channels
        if channel == "gas_ratio" and "gas_raw" in faulty_channels:
            masked = True
        if value is None or masked or not predicate(value):
            _l1_streaks.pop(key, None)
            continue

        previous = _l1_streaks.get(key)
        if previous is None or (timestamp - previous[2]).total_seconds() > 15:
            count, start = 1, timestamp
        elif (
            previous[0] < 3
            and (timestamp - previous[1]).total_seconds() > 15
        ):
            count, start = 1, timestamp
        else:
            count, start = previous[0] + 1, previous[1]
        _l1_streaks[key] = (count, start, timestamp)
        if count >= 3:
            triggered.add(rule)
    return triggered


def _rolling_results(
    packet: dict[str, Any],
    timestamp: datetime,
    faulty_channels: set[str],
) -> tuple[set[str], dict[str, bool]]:
    node_id = packet["node_id"]
    l2_channels = {channel: False for channel in ROLLING_CHANNELS}

    for channel in ROLLING_CHANNELS:
        value = _finite_number(packet.get(channel))
        masked = channel in faulty_channels
        if channel == "gas_ratio" and "gas_raw" in faulty_channels:
            masked = True
        if value is None or masked:
            continue

        key = (node_id, channel)
        window = _rolling_windows[key]
        cutoff = timestamp - timedelta(seconds=300)
        while window and window[0][0] < cutoff:
            window.popleft()
        window.append((timestamp, value))
        if packet.get("sim") is True:
            values = np.asarray([sample for _, sample in window], dtype=float)
            if len(values) < 20:
                continue
            median = float(np.median(values))
            mad = float(np.median(np.abs(values - median)))
            if mad == 0.0:
                continue
            directional_delta = (
                median - value if channel == "gas_ratio" else value - median
            )
            l2_channels[channel] = 0.6745 * directional_delta / mad > 3.5
    if packet.get("sim") is not True and packet.get("edge_alert") is True:
        l2_channels["edge_alert"] = True

    l2_triggered = any(l2_channels.values())
    return ({"L2"} if l2_triggered else set()), l2_channels


def _five_minute_change(
    node_id: str, channel: str, current: float | None, timestamp: datetime
) -> float | None:
    if current is None:
        return None
    window = _rolling_windows.get((node_id, channel))
    if not window:
        return None
    cutoff = timestamp - timedelta(seconds=300)
    baseline = next((value for ts, value in window if ts >= cutoff), None)
    if baseline is None:
        return None
    return current - baseline


def _classify(
    packet: dict[str, Any],
    timestamp: datetime,
    faulty_channels: set[str],
    l1_channels: set[str],
    l2_channels: dict[str, bool],
    l3_channels: dict[str, bool],
    l4_triggered: bool,
) -> tuple[str, bool]:
    if faulty_channels:
        return "Hardware / sensor fault", False

    gas_ratio = _finite_number(packet.get("gas_ratio"))
    noise_idx = _finite_number(packet.get("noise_idx"))
    noise_peak = _finite_number(packet.get("noise_peak"))
    rh = _finite_number(packet.get("rh"))
    temp = _finite_number(packet.get("temp"))
    node_id = packet["node_id"]
    gas_anomaly = (
        (gas_ratio is not None and gas_ratio < 0.55)
        or "gas_ratio" in l1_channels
        or l2_channels.get("gas_ratio", False)
        or l3_channels.get("gas_ratio", False)
    )
    gas_change = _five_minute_change(node_id, "gas_ratio", gas_ratio, timestamp)
    temp_change = _five_minute_change(node_id, "temp", temp, timestamp)
    gas_layer_triggered = (
        "gas_ratio" in l1_channels
        or l2_channels.get("gas_ratio", False)
        or l3_channels.get("gas_ratio", False)
    )
    non_gas_layer_triggered = (
        bool({"noise_idx", "temp"} & l1_channels)
        or any(
            triggered
            for channel, triggered in l2_channels.items()
            if channel != "gas_ratio"
        )
        or any(
            triggered
            for channel, triggered in l3_channels.items()
            if channel != "gas_ratio"
        )
        or l4_triggered
    )
    drift_context = (
        (rh is not None and rh > 85.0)
        or (temp_change is not None and temp_change > 3.0)
    )
    if (
        gas_anomaly
        and gas_layer_triggered
        and not non_gas_layer_triggered
        and drift_context
        and gas_change is not None
        and abs(gas_change) < 0.15
    ):
        return "Humidity / thermal drift", True

    if gas_anomaly and noise_idx is not None and noise_idx < 70.0:
        return "Combustion / chemical fumes", False

    baku_hour = timestamp.astimezone(BAKU).hour
    if (
        noise_idx is not None
        and noise_idx > 68.0
        and gas_ratio is not None
        and gas_ratio < 0.78
        and 7 <= baku_hour <= 21
    ):
        return "Heavy traffic", False

    if (
        noise_peak is not None
        and noise_idx is not None
        and noise_peak > 80.0
        and noise_peak - noise_idx >= 20.0
        and gas_ratio is not None
        and gas_ratio >= 0.65
    ):
        return "Horn / siren / impulsive noise", False

    if l4_triggered:
        return "General multivariate anomaly", False
    return "Normal", False


def process_packet(
    packet: dict[str, Any],
    now: datetime | None = None,
    backfill: bool = False,
    replay_mode: bool = False,
) -> dict[str, Any]:
    """Enrich a telemetry packet without performing I/O."""
    timestamp = _packet_timestamp(packet["ts"])
    current_time = now or datetime.now(UTC)
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=UTC)
    current_time = current_time.astimezone(UTC)
    node_id = packet["node_id"]

    if not backfill:
        previous = last_live_ts.get(node_id)
        if previous is not None and timestamp <= previous:
            return {"duplicate": True}
        last_live_ts[node_id] = timestamp

    faulty_channels, is_fault = _l0_checks(
        packet,
        timestamp,
        current_time,
        backfill,
        replay_mode,
        update_history=not backfill,
    )
    l0_fault = is_fault

    if backfill:
        triggered_layers = ["L0"] if is_fault else []
        event_label = "Hardware / sensor fault" if is_fault else "Normal"
    else:
        l1_channels = _l1_results(packet, timestamp, faulty_channels)
        l2_layers, l2_channels = _rolling_results(
            packet, timestamp, faulty_channels
        )
        l3_layers, l3_channels = _l3_results(
            packet, timestamp, faulty_channels
        )
        l4_triggered = _l4_result(
            packet,
            timestamp,
            corroborated=bool(l2_layers or l3_layers),
            valid=not any(
                channel in faulty_channels
                for channel in ("gas_ratio", "noise_idx", "temp", "rh")
            ),
        )
        l5_fault, l5_plume, anomalous_channels = _l5_result(packet, timestamp)
        logical_anomalous_channels = _logical_anomalous_channels(
            anomalous_channels, l2_channels, l3_channels
        )
        isolated_l5_fault = (
            l5_fault and len(logical_anomalous_channels) <= 1 and not l4_triggered
        )
        if isolated_l5_fault:
            is_fault = True
            faulty_channels.add("spatial")
        layers = []
        if l0_fault:
            layers.append("L0")
        if l1_channels:
            layers.append("L1")
        if l2_layers:
            layers.append("L2")
        if l3_layers:
            layers.append("L3")
        if l4_triggered:
            layers.append("L4")
        if l5_fault or l5_plume:
            layers.append("L5")
        triggered_layers = layers
        event_label, suppressed = _classify(
            packet,
            timestamp,
            faulty_channels,
            l1_channels,
            l2_channels,
            l3_channels,
            l4_triggered,
        )
        if suppressed:
            event_label = "Humidity / thermal drift"
        _update_l3(
            packet,
            timestamp,
            is_fault=is_fault,
            is_anomaly=event_label != "Normal" or bool(l1_channels or l2_layers or l3_layers),
        )
        if not triggered_layers:
            event_label = "Normal"

    result = dict(packet)
    result.update(
        {
            "is_fault": is_fault,
            "triggered_layers": ",".join(triggered_layers),
            "event_label": event_label,
        }
    )
    if replay_mode and not backfill:
        result["l2_channels"] = l2_channels
    return result
