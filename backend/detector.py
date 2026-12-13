"""Pure in-memory telemetry quality and anomaly detection."""

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
import math
from numbers import Real
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np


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
ROLLING_CHANNELS = ("gas_ratio", "noise_idx", "temp")
L1_THRESHOLDS = {
    "gas_ratio": ("gas_ratio", lambda value: value < 0.55),
    "noise_idx": ("noise_idx", lambda value: value > 75.0),
    "temp": ("temp", lambda value: value > 35.0),
}

last_live_ts: dict[str, datetime] = {}
_flatline_windows: dict[tuple[str, str], deque[float]] = defaultdict(
    lambda: deque(maxlen=10)
)
_rolling_windows: dict[tuple[str, str], deque[tuple[datetime, float]]] = defaultdict(
    lambda: deque(maxlen=60)
)
_l1_streaks: dict[tuple[str, str], tuple[int, datetime, datetime]] = {}


def reset_detector_state() -> None:
    """Clear in-memory detector history, primarily for isolated replay runs."""
    last_live_ts.clear()
    _flatline_windows.clear()
    _rolling_windows.clear()
    _l1_streaks.clear()


def _packet_timestamp(value: Any) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("ts must be an ISO-8601 UTC timestamp") from exc
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("ts must be an ISO-8601 UTC timestamp")
    if value.utcoffset() != timedelta(0):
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
        if (
            previous is None
            or (timestamp - previous[2]).total_seconds() > 15
            or (timestamp - previous[1]).total_seconds() > 15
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
    )
    non_gas_anomaly = bool(
        {"noise_idx", "temp"} & l1_channels
        or l2_channels.get("noise_idx", False)
        or l2_channels.get("temp", False)
    )

    gas_change = _five_minute_change(node_id, "gas_ratio", gas_ratio, timestamp)
    temp_change = _five_minute_change(node_id, "temp", temp, timestamp)
    drift_context = (
        (rh is not None and rh > 85.0)
        or (temp_change is not None and temp_change > 3.0)
    )
    if (
        gas_anomaly
        and not non_gas_anomaly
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

    if backfill:
        triggered_layers = ["L0"] if is_fault else []
        event_label = "Hardware / sensor fault" if is_fault else "Normal"
    else:
        l1_channels = _l1_results(packet, timestamp, faulty_channels)
        l2_layers, l2_channels = _rolling_results(
            packet, timestamp, faulty_channels
        )
        layers = []
        if is_fault:
            layers.append("L0")
        if l1_channels:
            layers.append("L1")
        if l2_layers:
            layers.append("L2")
        triggered_layers = layers
        event_label, suppressed = _classify(
            packet, timestamp, faulty_channels, l1_channels, l2_channels
        )
        if suppressed:
            event_label = "Humidity / thermal drift"

    result = dict(packet)
    result.update(
        {
            "is_fault": is_fault,
            "triggered_layers": ",".join(triggered_layers),
            "event_label": event_label,
        }
    )
    return result
