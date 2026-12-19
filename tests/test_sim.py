import asyncio
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path
import random
import re
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import sim

from sim import (
    BAKU,
    NODE_COUNT,
    SimulationClock,
    SyntheticEvent,
    LiveEventScheduler,
    advance_live_layout,
    build_live_layout,
    coordinate_distance_m,
    event_labels,
    live_neighbor_counts,
    make_events,
    make_packet,
    node_coordinates,
    node_distance_m,
    write_dataset,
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


def test_make_packet_uses_optional_position_without_changing_default():
    timestamp = datetime(2026, 12, 1, tzinfo=timezone.utc)
    default_packet = make_packet(0, timestamp, 1, random.Random(7))
    positioned_packet = make_packet(
        0,
        timestamp,
        1,
        random.Random(7),
        lat=40.376543,
        lon=49.835678,
    )

    assert (default_packet["lat"], default_packet["lon"]) == node_coordinates(0)
    assert (positioned_packet["lat"], positioned_packet["lon"]) == (
        40.376543,
        49.835678,
    )


def test_live_layout_constraints_hold_across_200_seeds():
    bounds = sim.LIVE_BOUNDS
    for seed in range(200):
        layout = build_live_layout(random.Random(seed))
        assert len(layout) == NODE_COUNT
        assert min(live_neighbor_counts(layout)) >= 2
        assert min(
            coordinate_distance_m(layout[first], layout[second])
            for first in range(NODE_COUNT)
            for second in range(first + 1, NODE_COUNT)
        ) >= 60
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
        assert math.sqrt(variance) >= 20
        assert len({point[0] for point in layout}) >= 8
        assert len({point[1] for point in layout}) >= 8
        assert all(
            round(latitude, 5) == latitude
            and round(longitude, 5) == longitude
            and bounds[0] <= latitude <= bounds[1]
            and bounds[2] <= longitude <= bounds[3]
            for latitude, longitude in layout
        )
        visited = {0}
        frontier = [0]
        while frontier:
            current = frontier.pop()
            for other in range(NODE_COUNT):
                if (
                    other not in visited
                    and coordinate_distance_m(layout[current], layout[other]) <= 550
                ):
                    visited.add(other)
                    frontier.append(other)
        assert len(visited) == NODE_COUNT


def test_live_layout_reproduces_from_same_seed():
    first = build_live_layout(random.Random(314159))
    second = build_live_layout(random.Random(314159))

    assert first == second


def test_live_mobile_nodes_keep_leash_and_spatial_constraints_for_2000_steps():
    rng = random.Random(98421)
    layout = build_live_layout(rng)
    anchors = list(layout)
    mobile_nodes = tuple(sorted(rng.sample(range(NODE_COUNT), 4)))
    headings = {node: rng.uniform(-math.pi, math.pi) for node in mobile_nodes}
    bounds = sim.LIVE_BOUNDS
    ever_moved = False

    for _ in range(2000):
        layout = advance_live_layout(
            layout,
            anchors,
            mobile_nodes,
            headings,
            rng,
            speed=1.0,
            bounds=bounds,
        )
        assert min(live_neighbor_counts(layout)) >= 2
        assert sim._layout_is_connected(layout)
        assert min(
            coordinate_distance_m(layout[first], layout[second])
            for first in range(NODE_COUNT)
            for second in range(first + 1, NODE_COUNT)
        ) >= 40
        assert all(
            coordinate_distance_m(layout[node], anchors[node]) <= 150
            for node in mobile_nodes
        )
        assert all(
            bounds[0] <= latitude <= bounds[1]
            and bounds[2] <= longitude <= bounds[3]
            for latitude, longitude in layout
        )
        assert all(layout[node] == anchors[node] for node in range(NODE_COUNT) if node not in mobile_nodes)
        ever_moved = ever_moved or any(
            coordinate_distance_m(layout[node], anchors[node]) > 1
            for node in mobile_nodes
        )
    assert ever_moved


def test_live_plume_footprint_uses_current_layout_positions():
    scheduler = LiveEventScheduler(random.Random(1))
    scheduler.active_event = (
        1,
        "Combustion / chemical fumes",
        0,
        0,
        10,
        False,
    )
    scheduler.next_event_step = 100
    layout = [(40.3765, 49.8355)] + [
        (40.3840, 49.8355) for _ in range(NODE_COUNT - 1)
    ]

    outside = scheduler.events_for_step(1, layout)
    layout[1] = (40.3800, 49.8355)
    inside = scheduler.events_for_step(2, layout)

    assert 1 not in outside
    assert 1 in inside


def test_live_steps_tag_only_selected_nodes_as_mobile():
    rng = random.Random(31)
    layout = build_live_layout(rng)
    mobile_nodes = (2, 8, 11)
    steps = sim.iter_live_steps(
        SimulationClock(datetime(2026, 12, 1, tzinfo=timezone.utc)),
        rng,
        layout=layout,
        mobile_nodes=mobile_nodes,
    )

    first_step = next(steps)

    assert {
        index
        for index, (packet, _ground_truth) in enumerate(first_step)
        if packet["mode"] == "mobile"
    } == set(mobile_nodes)
    assert [
        (packet["lat"], packet["lon"])
        for packet, _ground_truth in first_step
    ] == layout


def test_live_and_dataset_seed_options_are_separate():
    live_args = sim.make_parser().parse_args(["--seed", "31", "--mobile", "3"])
    dataset_args = sim.make_parser().parse_args(
        [
            "dataset",
            "--days",
            "1",
            "--start",
            "2026-12-01T00:00:00Z",
            "--seed",
            "42",
            "--events",
            "0",
            "--out",
            "unused.jsonl",
        ]
    )

    assert live_args.live_seed == 31
    assert live_args.mobile == 3
    assert dataset_args.seed == 42
    assert dataset_args.live_seed is None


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


def test_gas_ratio_clamps_at_one_point_two_with_adc_headroom():
    class PositiveNoise:
        @staticmethod
        def gauss(_mean, _standard_deviation):
            return 0.5

    packet = make_packet(
        3,
        datetime(2026, 12, 1, tzinfo=timezone.utc),
        1,
        PositiveNoise(),
    )

    assert packet["gas_ratio"] == 1.2
    assert packet["gas_raw"] < 4095


def test_heavy_traffic_adds_noise_to_the_same_background_packet():
    event = SyntheticEvent(
        event_id=1,
        label="Heavy traffic",
        nodes=(0,),
        start_step=0,
        end_step=1,
    )
    at_rush_hour = datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)
    background = make_packet(0, at_rush_hour, 1, random.Random(12))
    affected = make_packet(0, at_rush_hour, 1, random.Random(12), event)

    assert 10.0 <= affected["noise_idx"] - background["noise_idx"] <= 18.0
    assert affected["gas_ratio"] < background["gas_ratio"]


def test_propagation_is_orthogonal_and_uses_distance_attenuation():
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    events, _ = make_events(1, start, 60, 7)
    propagated = [
        event for event in events
        if event.label in ("Combustion / chemical fumes", "Heavy traffic")
        and not event.local
    ]
    assert propagated
    for event in propagated:
        assert event.primary_node in event.nodes
        for node, attenuation in zip(event.nodes, event.attenuations):
            distance = node_distance_m(event.primary_node, node)
            assert node == event.primary_node or distance <= 450.0
            assert attenuation == pytest.approx(max(0.0, 1.0 - distance / 900.0))
            if node != event.primary_node:
                assert attenuation < 1.0
                if event.label == "Heavy traffic":
                    timestamp = start + timedelta(seconds=event.start_step * sim.STEP_SECONDS)
                    effects = event.step_effects[0]
                    background = make_packet(node, timestamp, 1, random.Random(9))
                    affected = make_packet(
                        node,
                        timestamp,
                        1,
                        random.Random(9),
                        event,
                        effects,
                        attenuation,
                    )
                    assert affected["noise_idx"] - background["noise_idx"] == pytest.approx(
                        effects["noise_delta"] * attenuation, abs=0.02
                    )
                    assert affected["gas_ratio"] - background["gas_ratio"] == pytest.approx(
                        effects["gas_delta"] * attenuation, abs=0.0001
                    )
                    break


def test_event_labels_list_primary_and_all_affected_nodes():
    events, _ = make_events(
        1, datetime(2026, 12, 1, tzinfo=timezone.utc), 60, 7
    )
    labels = event_labels(events, datetime(2026, 12, 1, tzinfo=timezone.utc))
    for event, label in zip(events, labels):
        assert label["nodes"] == ["sim-{0:02d}".format(node) for node in event.nodes]
        if event.label in ("Combustion / chemical fumes", "Heavy traffic"):
            assert "sim-{0:02d}".format(event.primary_node) in label["nodes"]


def test_local_combustion_and_traffic_events_are_single_node():
    events, _ = make_events(
        1, datetime(2026, 12, 1, tzinfo=timezone.utc), 60, 7
    )
    local_events = [event for event in events if event.local]

    assert local_events
    assert all(
        event.label in ("Combustion / chemical fumes", "Heavy traffic")
        and len(event.nodes) == 1
        for event in local_events
    )
    assert all(not event.local for event in events if len(event.nodes) > 1)
    propagated_class_events = [
        event for event in events
        if event.label in ("Combustion / chemical fumes", "Heavy traffic")
    ]
    assert 0.10 <= sum(event.local for event in propagated_class_events) / len(
        propagated_class_events
    ) <= 0.35


def test_heavy_traffic_event_start_and_end_are_within_baku_hours():
    start = datetime(2026, 12, 2, tzinfo=timezone.utc)
    events, _ = make_events(1, start, 60, 7)
    traffic_events = [event for event in events if event.label == "Heavy traffic"]

    assert traffic_events
    for event in traffic_events:
        start_hour = (start + timedelta(seconds=event.start_step * sim.STEP_SECONDS)).astimezone(BAKU).hour
        end_hour = (start + timedelta(seconds=(event.end_step - 1) * sim.STEP_SECONDS)).astimezone(BAKU).hour
        assert 7 <= start_hour <= 21
        assert 7 <= end_hour <= 21


def test_sixty_events_include_exactly_nine_hardware_and_nine_humidity_events():
    events, _ = make_events(
        1, datetime(2026, 12, 2, tzinfo=timezone.utc), 60, 7
    )
    hardware = [event for event in events if event.label == "Hardware / sensor fault"]
    humidity = [event for event in events if event.label == "Humidity / thermal drift"]

    assert len(hardware) == 9
    assert {subtype: sum(event.subtype == subtype for event in hardware)
            for subtype in ("flatline", "rail", "temp_spike")} == {
                "flatline": 3, "rail": 3, "temp_spike": 3,
            }
    assert len(humidity) == 9
    assert all(len(event.nodes) == 1 for event in hardware + humidity)
    assert all(event.end_step - event.start_step >= 12
               for event in hardware if event.subtype == "flatline")
    assert all(24 <= event.end_step - event.start_step <= 48 for event in humidity)


def test_temperature_curve_uses_continuous_time():
    class ZeroNoise:
        @staticmethod
        def gauss(_mean, _standard_deviation):
            return 0.0

    before = make_packet(
        0, datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc), 1, ZeroNoise()
    )
    after = make_packet(
        0, datetime(2026, 12, 1, 12, 30, tzinfo=timezone.utc), 1, ZeroNoise()
    )
    expected = 18.0 + 7.0 * math.sin(2 * math.pi * (12.5 / 24))

    assert after["temp"] == pytest.approx(round(expected, 2))
    assert after["temp"] != before["temp"]


def test_repeated_seed_writes_byte_identical_dataset(tmp_path, monkeypatch):
    monkeypatch.setattr(sim, "NODE_COUNT", 2)
    monkeypatch.setattr(sim, "STEP_SECONDS", 3600)
    start = datetime(2026, 12, 2, tzinfo=timezone.utc)
    first = tmp_path / "first.jsonl"
    second = tmp_path / "second.jsonl"

    write_dataset(1, start, 7, 1, first)
    write_dataset(1, start, 7, 1, second)

    assert first.read_bytes() == second.read_bytes()


def test_combustion_horn_and_general_events_are_additive():
    timestamp = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    for label, effects in (
        ("Combustion / chemical fumes", {"gas_factor": 0.6, "temp_delta": 3.0}),
        ("Horn / siren / impulsive noise", {"noise_peak_delta": 27.0}),
        (
            "General multivariate anomaly",
            {"temp_delta": 10.0, "rh_delta": 20.0, "noise_delta": 6.0},
        ),
    ):
        event = SyntheticEvent(2, label, (0,), 0, 1)
        background = make_packet(0, timestamp, 1, random.Random(21))
        affected = make_packet(
            0, timestamp, 1, random.Random(21), event, effects
        )
        if label == "Combustion / chemical fumes":
            assert affected["gas_ratio"] == pytest.approx(
                round(background["gas_ratio"] * 0.6, 4)
            )
            assert affected["temp"] == pytest.approx(background["temp"] + 3.0)
            assert affected["noise_idx"] == background["noise_idx"]
        elif label == "Horn / siren / impulsive noise":
            assert affected["gas_ratio"] == background["gas_ratio"]
            assert affected["noise_idx"] == background["noise_idx"]
            assert affected["noise_peak"] - affected["noise_idx"] >= 27.0
        else:
            assert affected["temp"] == pytest.approx(background["temp"] + 10.0)
            assert affected["rh"] == pytest.approx(background["rh"] + 20.0)
            assert affected["noise_idx"] == pytest.approx(
                background["noise_idx"] + 6.0
            )


def test_hardware_fault_subtypes_and_humidity_profile():
    timestamp = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    flatline = SyntheticEvent(
        1, "Hardware / sensor fault", (0,), 0, 12, subtype="flatline"
    )
    flatline_effect = {"gas_ratio": 0.7, "noise_idx": 51.0}
    flatline_packets = [
        make_packet(
            0,
            timestamp + timedelta(seconds=tick * 5),
            tick,
            random.Random(tick),
            flatline,
            flatline_effect,
        )
        for tick in range(12)
    ]
    assert len({packet["gas_raw"] for packet in flatline_packets}) == 1
    assert len({packet["noise_idx"] for packet in flatline_packets}) == 1

    rail = SyntheticEvent(2, "Hardware / sensor fault", (0,), 0, 1, subtype="rail")
    rail_packet = make_packet(0, timestamp, 1, random.Random(1), rail, {})
    assert rail_packet["gas_ratio"] == 1.25
    assert rail_packet["gas_raw"] == 4095

    spike = SyntheticEvent(
        3, "Hardware / sensor fault", (0,), 0, 1, subtype="temp_spike"
    )
    normal = make_packet(0, timestamp, 1, random.Random(2))
    spiked = make_packet(0, timestamp, 1, random.Random(2), spike, {})
    assert spiked["temp"] == pytest.approx(normal["temp"] + 15.0)
    assert spiked["gas_ratio"] == normal["gas_ratio"]
    assert spiked["rh"] == normal["rh"]
    assert spiked["noise_idx"] == normal["noise_idx"]

    events, _ = make_events(1, timestamp, 60, 7)
    humidity = next(
        event for event in events if event.label == "Humidity / thermal drift"
    )
    first_time = timestamp + timedelta(seconds=humidity.start_step * 5)
    first_effect = humidity.step_effects[0]
    last_effect = humidity.step_effects[-1]
    background = make_packet(0, first_time, 1, random.Random(3))
    first = make_packet(
        0, first_time, 1, random.Random(3), humidity, first_effect
    )
    last = make_packet(
        0,
        first_time,
        1,
        random.Random(3),
        humidity,
        last_effect,
    )
    assert 88.0 <= first["rh"] <= 95.0
    assert first["gas_ratio"] == background["gas_ratio"]
    assert last["gas_ratio"] == pytest.approx(
        round(background["gas_ratio"] - 0.10, 4)
    )
