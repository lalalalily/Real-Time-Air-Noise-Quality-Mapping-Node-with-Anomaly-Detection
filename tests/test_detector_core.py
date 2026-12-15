from datetime import datetime, timedelta, timezone
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend.detector import process_packet, reset_detector_state
import backend.detector as detector


UTC = timezone.utc
START = datetime(2026, 12, 13, 8, 0, tzinfo=UTC)


def packet(node_id="test-node", seconds=0, **overrides):
    timestamp = START + timedelta(seconds=seconds)
    result = {
        "schema_version": 1,
        "seq": seconds // 5,
        "node_id": node_id,
        "ts": timestamp.isoformat().replace("+00:00", "Z"),
        "time_src": "gps",
        "mode": "stationary",
        "lat": 40.5897,
        "lon": 49.6686,
        "fix": True,
        "sats": 8,
        "gas_raw": 1420,
        "gas_ratio": 0.8,
        "temp": 20.0,
        "rh": 60.0,
        "noise_idx": 40.0,
        "noise_peak": 60.0,
        "noise_hits": 0,
        "edge_alert": False,
        "sim": False,
    }
    result.update(overrides)
    return result


def process(sample, *, backfill=False, now=None):
    timestamp = datetime.fromisoformat(sample["ts"].replace("Z", "+00:00"))
    return process_packet(
        sample,
        now=now or timestamp + timedelta(seconds=1),
        backfill=backfill,
    )


def setup_function():
    reset_detector_state()


def test_duplicate_live_packet_is_dropped_without_reprocessing():
    sample = packet(seconds=5)

    first = process(sample)
    duplicate = process(sample)

    assert first["event_label"] == "Normal"
    assert duplicate == {"duplicate": True}


def test_backfill_does_not_change_live_dedup_or_detection_state():
    process(packet(seconds=0))
    backfilled = process(packet(seconds=5, gas_ratio=0.4), backfill=True)

    assert backfilled["is_fault"] is False
    assert process(packet(seconds=0)) == {"duplicate": True}
    live = process(packet(seconds=5, gas_ratio=0.8))
    assert live["event_label"] == "Normal"
    assert live["triggered_layers"] == ""


def test_zero_layer_rush_hour_noise_and_gas_stays_normal():
    result = process(
        packet(
            seconds=0,
            gas_ratio=0.7,
            noise_idx=70.0,
            noise_peak=75.0,
        )
    )

    assert result["triggered_layers"] == ""
    assert result["event_label"] == "Normal"


def test_l0_fault_still_classifies_as_hardware_fault():
    result = process(packet(seconds=0, gas_raw=0))

    assert result["triggered_layers"] == "L0"
    assert result["event_label"] == "Hardware / sensor fault"


def test_flatline_fault_does_not_mask_other_sensor_rules():
    result = None
    for second in range(0, 50, 5):
        result = process(
            packet(
                seconds=second,
                gas_raw=1420,
                gas_ratio=0.8 + (second % 10) / 1000,
                temp=36.0 if second >= 35 else 20.0,
            )
        )

    assert result is not None
    assert result["is_fault"] is True
    assert result["event_label"] == "Hardware / sensor fault"
    assert result["triggered_layers"] == "L0,L1"


def test_l1_requires_three_consecutive_packets_within_fifteen_seconds():
    for second in (0, 10, 20):
        result = process(packet(seconds=second, temp=36.0))

    assert "L1" not in result["triggered_layers"]


def test_l1_latch_stays_triggered_for_sustained_packets():
    results = [
        process(packet(seconds=second, temp=36.0))
        for second in (0, 5, 10, 15, 20, 25)
    ]

    assert "L1" not in results[0]["triggered_layers"]
    assert "L1" not in results[1]["triggered_layers"]
    assert all("L1" in result["triggered_layers"] for result in results[2:])


def test_l1_gap_and_nonviolating_packet_reset_latch():
    for second in (0, 5, 10):
        result = process(packet(seconds=second, temp=36.0))
    assert "L1" in result["triggered_layers"]

    result = process(packet(seconds=26, temp=36.0))
    assert "L1" not in result["triggered_layers"]
    result = process(packet(seconds=31, temp=36.0))
    assert "L1" not in result["triggered_layers"]
    result = process(packet(seconds=36, temp=36.0))
    assert "L1" in result["triggered_layers"]

    result = process(packet(seconds=41, temp=20.0))
    assert "L1" not in result["triggered_layers"]
    for second in (46, 51):
        result = process(packet(seconds=second, temp=36.0))
        assert "L1" not in result["triggered_layers"]
    result = process(packet(seconds=56, temp=36.0))
    assert "L1" in result["triggered_layers"]


def test_l2_channel_flags_are_exposed_only_during_replay():
    ordinary = process_packet(
        packet(seconds=0), now=START + timedelta(seconds=1)
    )
    replayed = process_packet(
        packet(seconds=5),
        now=START + timedelta(seconds=6),
        replay_mode=True,
    )
    backfill = process_packet(
        packet(seconds=10),
        now=START + timedelta(seconds=11),
        backfill=True,
        replay_mode=True,
    )

    assert "l2_channels" not in ordinary
    assert isinstance(replayed["l2_channels"], dict)
    assert set(replayed["l2_channels"]) == {
        "gas_ratio", "noise_idx", "noise_peak", "temp"
    }
    assert "l2_channels" not in backfill


def test_l1_noise_threshold_ignores_normal_highway_peak():
    for second, noise in ((0, 82.0), (5, 82.2), (10, 82.1)):
        result = process(
            packet(seconds=second, noise_idx=noise, noise_peak=noise + 2.0)
        )
    assert "L1" not in result["triggered_layers"]

    for second, noise in ((15, 86.0), (20, 86.2), (25, 86.1)):
        result = process(
            packet(seconds=second, noise_idx=noise, noise_peak=noise + 2.0)
        )
    assert "L1" in result["triggered_layers"]


def test_classifier_prioritizes_traffic_plume_and_preserves_combustion():
    traffic = process(
        packet(
            seconds=0,
            gas_ratio=0.70,
            noise_idx=69.0,
            noise_peak=74.0,
            edge_alert=True,
        )
    )
    combustion = process(
        packet(
            node_id="combustion-node",
            seconds=0,
            gas_ratio=0.50,
            noise_idx=69.0,
            noise_peak=74.0,
            edge_alert=True,
        )
    )

    assert traffic["event_label"] == "Heavy traffic"
    assert combustion["event_label"] == "Combustion / chemical fumes"


def test_classifier_uses_l2_horn_flags_and_general_layer_fallback():
    packet_data = packet(seconds=0, gas_ratio=0.80, noise_idx=55.0, noise_peak=79.0)
    horn = detector._classify(
        packet_data,
        START,
        set(),
        set(),
        {"gas_ratio": False, "noise_idx": False, "noise_peak": True, "temp": False},
        {"gas_ratio": False, "noise_idx": False, "temp": False},
        False,
        {"L2"},
    )
    fallback = detector._classify(
        packet_data,
        START,
        set(),
        set(),
        {"gas_ratio": False, "noise_idx": True, "noise_peak": False, "temp": True},
        {"gas_ratio": False, "noise_idx": False, "temp": False},
        False,
        {"L2"},
    )

    assert horn == ("Horn / siren / impulsive noise", False)
    assert fallback == ("General multivariate anomaly", False)


def test_classifier_uses_large_gas_drop_to_select_combustion_over_traffic():
    detector._rolling_windows[("dropping-gas", "gas_ratio")].append(
        (START - timedelta(seconds=5), 0.90)
    )
    combustion = detector._classify(
        packet(
            "dropping-gas",
            gas_ratio=0.70,
            noise_idx=69.0,
            noise_peak=74.0,
        ),
        START,
        set(),
        set(),
        {"gas_ratio": True, "noise_idx": False, "noise_peak": False, "temp": False},
        {"gas_ratio": False, "noise_idx": False, "temp": False},
        False,
        {"L2"},
    )

    assert combustion == ("Combustion / chemical fumes", False)


def test_simulated_l2_detects_directional_gas_ratio_drop():
    result = None
    for index in range(20):
        value = 0.78 if index % 2 == 0 else 0.82
        result = process(
            packet(
                seconds=index * 5,
                sim=True,
                gas_ratio=value,
                gas_raw=round(value * 4095),
                noise_idx=40.0 + (index % 2) / 10,
            )
        )

    result = process(
        packet(
            seconds=100,
            sim=True,
            gas_ratio=0.5,
            gas_raw=2048,
            noise_idx=40.1,
        )
    )

    assert result["triggered_layers"] == "L2"
    assert result["event_label"] == "Combustion / chemical fumes"


def test_simulated_l2_detects_impulsive_noise_peak():
    result = None
    for index in range(20):
        gas_ratio = 0.78 if index % 2 == 0 else 0.82
        noise_idx = 50.0 if index % 2 == 0 else 50.1
        noise_peak = 55.0 if index % 2 == 0 else 55.1
        result = process(
            packet(
                node_id="horn-burst",
                seconds=index * 5,
                sim=True,
                gas_ratio=gas_ratio,
                gas_raw=round(gas_ratio * 4095),
                noise_idx=noise_idx,
                noise_peak=noise_peak,
            )
        )

    result = process(
        packet(
            node_id="horn-burst",
            seconds=100,
            sim=True,
            gas_ratio=0.8,
            gas_raw=3276,
            noise_idx=50.0,
            noise_peak=90.0,
        )
    )

    assert result is not None
    assert "L2" in result["triggered_layers"]
    assert result["event_label"] == "Horn / siren / impulsive noise"


def test_high_humidity_suppresses_gas_only_sustained_anomaly():
    for index in range(3):
        process(
            packet(
                seconds=index * 5,
                gas_ratio=0.6,
                gas_raw=2457,
                rh=90.0,
            )
        )
    result = process(
        packet(seconds=15, gas_ratio=0.52, gas_raw=2130, rh=90.0)
    )
    result = process(
        packet(seconds=20, gas_ratio=0.52, gas_raw=2130, rh=90.0)
    )
    result = process(
        packet(seconds=25, gas_ratio=0.52, gas_raw=2130, rh=90.0)
    )

    assert "L1" in result["triggered_layers"]
    assert result["event_label"] == "Humidity / thermal drift"


def test_slow_gas_drift_with_high_humidity_is_suppressed():
    result = None
    for index, gas_ratio in enumerate((0.60, 0.58, 0.56, 0.54, 0.52, 0.52)):
        result = process(
            packet(
                seconds=index * 5,
                gas_ratio=gas_ratio,
                gas_raw=round(gas_ratio * 4095),
                rh=90.0,
            )
        )

    assert result is not None
    assert "L1" in result["triggered_layers"]
    assert result["event_label"] == "Humidity / thermal drift"


def test_sharp_gas_spike_with_high_humidity_is_not_suppressed():
    process(packet(seconds=0, gas_ratio=0.70, gas_raw=2867, rh=90.0))
    result = None
    for second in (5, 10, 15):
        result = process(
            packet(seconds=second, gas_ratio=0.45, gas_raw=1843, rh=90.0)
        )

    assert result is not None
    assert result["event_label"] == "Combustion / chemical fumes"


def test_gas_anomaly_without_drift_context_is_not_suppressed():
    process(packet(seconds=0, gas_ratio=0.70, gas_raw=2867, rh=60.0))
    result = None
    for second in (5, 10, 15):
        result = process(
            packet(seconds=second, gas_ratio=0.52, gas_raw=2130, rh=60.0)
        )

    assert result is not None
    assert result["event_label"] == "Combustion / chemical fumes"


def test_classifier_distinguishes_traffic_and_horn_with_traffic_precedence():
    traffic = process(
        packet(
            seconds=0,
            gas_ratio=0.7,
            noise_idx=70.0,
            noise_peak=75.0,
            edge_alert=True,
        )
    )
    horn = process(
        packet(
            node_id="horn-node",
            seconds=0,
            gas_ratio=0.7,
            noise_idx=50.0,
            noise_peak=90.0,
            edge_alert=True,
        )
    )
    overlapping = process(
        packet(
            node_id="overlap-node",
            seconds=0,
            gas_ratio=0.7,
            noise_idx=70.0,
            noise_peak=95.0,
            edge_alert=True,
        )
    )

    assert traffic["event_label"] == "Heavy traffic"
    assert horn["event_label"] == "Horn / siren / impulsive noise"
    assert overlapping["event_label"] == "Heavy traffic"
