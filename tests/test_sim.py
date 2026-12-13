import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import random
import re
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import sim

from sim import (
    NODE_COUNT,
    SimulationClock,
    SyntheticEvent,
    make_packet,
    node_coordinates,
)


def test_grid_coordinates_use_integer_rows_and_columns():
    assert [node_coordinates(i) for i in range(NODE_COUNT)] == [
        (40.5897, 49.6686),
        (40.5897, 49.6736),
        (40.5897, 49.6786),
        (40.5897, 49.6836),
        (40.5937, 49.6686),
        (40.5937, 49.6736),
        (40.5937, 49.6786),
        (40.5937, 49.6836),
        (40.5977, 49.6686),
        (40.5977, 49.6736),
        (40.5977, 49.6786),
        (40.5977, 49.6836),
    ]


def test_speed_ten_keeps_virtual_timestamps_unique_per_node():
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    clock = SimulationClock(start, speed=10)
    seen = set()
    timestamps = {}
    rng = random.Random(7)
    seq = 0

    for _ in range(4):
        for node in range(NODE_COUNT):
            seq += 1
            packet = make_packet(node, clock.now, seq, rng)
            key = (packet["node_id"], packet["ts"])
            assert key not in seen
            seen.add(key)
            timestamps.setdefault(packet["node_id"], []).append(packet["ts"])
        clock.advance()

    assert clock.wall_delay == 0.5
    for node_timestamps in timestamps.values():
        parsed = [datetime.fromisoformat(value.replace("Z", "+00:00")) for value in node_timestamps]
        assert all((right - left) == timedelta(seconds=5) for left, right in zip(parsed, parsed[1:]))


def test_noise_peak_is_at_least_noise_index_during_bursts():
    event = SyntheticEvent(
        event_id=1,
        label="Horn / siren / impulsive noise",
        nodes=(0,),
        start_step=0,
        end_step=1,
    )
    packet = make_packet(
        0,
        datetime(2026, 12, 1, 8, 30, tzinfo=timezone.utc),
        1,
        random.Random(1),
        event,
    )
    assert packet["noise_peak"] >= packet["noise_idx"]
    assert packet["noise_peak"] - packet["noise_idx"] >= 20


@pytest.mark.parametrize("node_index", [3, 7, 11])
def test_park_clean_air_has_adc_headroom(node_index):
    class ZeroNoise:
        @staticmethod
        def gauss(_mean, _standard_deviation):
            return 0.0

    packet = make_packet(
        node_index,
        datetime(2026, 12, 1, tzinfo=timezone.utc),
        1,
        ZeroNoise(),
    )

    assert packet["gas_ratio"] == 1.0
    assert packet["gas_raw"] == 3276
    assert packet["gas_raw"] < 4095


def test_packets_have_utc_timestamps_and_schema_fields():
    packet = make_packet(
        5,
        datetime(2026, 12, 1, 12, tzinfo=timezone.utc),
        42,
        random.Random(2),
    )
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", packet["ts"])
    assert datetime.fromisoformat(packet["ts"].replace("Z", "+00:00")).utcoffset() == timedelta(0)
    assert {
        "schema_version",
        "seq",
        "node_id",
        "ts",
        "time_src",
        "mode",
        "lat",
        "lon",
        "fix",
        "sats",
        "gas_raw",
        "gas_ratio",
        "temp",
        "rh",
        "noise_idx",
        "noise_peak",
        "noise_hits",
        "edge_alert",
        "sim",
    } == packet.keys()
    assert packet["schema_version"] == 1
    assert isinstance(packet["seq"], int)
    gas_voltage = min(2.50, max(0.0, packet["gas_ratio"] * 2.00))
    expected_gas_raw = round((gas_voltage / 2.50) * 4095)
    assert abs(packet["gas_raw"] - expected_gas_raw) <= 1


@pytest.mark.parametrize(
    ("mqtt_port", "mqtt_tls"),
    [("8883", "false"), ("1883", "true")],
)
def test_run_live_enables_tls_for_secure_port_or_flag(
    monkeypatch, mqtt_port, mqtt_tls
):
    captured = {}

    class FakeClient:
        def __init__(self, **options):
            captured["options"] = options

        async def __aenter__(self):
            return self

        async def __aexit__(self, _exc_type, _exc, _traceback):
            return False

        async def publish(self, *_args, **_kwargs):
            return None

    async def stop_after_one_step(_delay):
        raise asyncio.CancelledError

    monkeypatch.setitem(sys.modules, "aiomqtt", SimpleNamespace(Client=FakeClient))
    monkeypatch.setenv("MQTT_HOST", "localhost")
    monkeypatch.setenv("MQTT_PORT", mqtt_port)
    monkeypatch.setenv("MQTT_TLS", mqtt_tls)
    monkeypatch.setattr(sim.ssl, "create_default_context", lambda: "tls-context")
    monkeypatch.setattr(sim.asyncio, "sleep", stop_after_one_step)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(sim.run_live(1.0))

    assert captured["options"]["tls_context"] == "tls-context"
