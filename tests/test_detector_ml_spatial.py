from collections import deque
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import backend.detector as detector
import eval as evaluator


UTC = timezone.utc
START = datetime(2026, 12, 13, 4, 0, tzinfo=UTC)


def packet(node_id="sim-00", seconds=0, **overrides):
    return {
        "schema_version": 1,
        "seq": seconds // 5,
        "node_id": node_id,
        "ts": (START + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z"),
        "time_src": "sim",
        "mode": "fixed",
        "lat": 40.5897,
        "lon": 49.6686,
        "fix": True,
        "sats": 8,
        "gas_raw": 3276,
        "gas_ratio": 0.8,
        "temp": 20.0,
        "rh": 60.0,
        "noise_idx": 40.0,
        "noise_peak": 60.0,
        "noise_hits": 0,
        "edge_alert": False,
        "sim": True,
    } | overrides


def prime_baseline(node_id):
    detector._l3_baselines[(node_id, 8, 0, True)] = {
        "gas_ratio": deque([0.79, 0.81] * 30, maxlen=detector.L3_WINDOW_SIZE),
        "noise_idx": deque([40.0, 41.0] * 30, maxlen=detector.L3_WINDOW_SIZE),
        "temp": deque([19.9, 20.1] * 30, maxlen=detector.L3_WINDOW_SIZE),
    }


def setup_function():
    detector.reset_detector_state()


def test_l3_uses_per_node_baku_rush_hour_baselines():
    prime_baseline("rush-node")
    prime_baseline("quiet-node")
    detector._l3_baselines[("rush-node", 8, 0, True)]["noise_idx"] = deque(
        [64.0, 65.0] * 30, maxlen=detector.L3_WINDOW_SIZE
    )

    rush = detector.process_packet(
        packet("rush-node", noise_idx=65.0, noise_peak=70.0),
        now=START + timedelta(seconds=1),
    )
    quiet = detector.process_packet(
        packet("quiet-node", noise_idx=65.0, noise_peak=70.0),
        now=START + timedelta(seconds=1),
    )

    assert "L3" not in rush["triggered_layers"]
    assert "L3" in quiet["triggered_layers"]
    assert rush["event_label"] == "Normal"


def test_l3_baselines_are_partitioned_into_baku_quarter_hours():
    prime_baseline("quarter-node")
    before_boundary = START + timedelta(minutes=14, seconds=55)
    after_boundary = START + timedelta(minutes=15)

    assert detector._l3_bucket(
        "quarter-node", "gas_ratio", before_boundary
    ) is not None
    assert detector._l3_bucket(
        "quarter-node", "gas_ratio", after_boundary
    ) is None


def test_l3_moderate_spikes_need_two_packets_and_strong_spike_is_immediate():
    prime_baseline("l3-moderate")
    moderate_packet = packet("l3-moderate", gas_ratio=0.74, gas_raw=3029)
    first_layers, first_channels = detector._l3_results(
        moderate_packet, START, set()
    )
    second_layers, second_channels = detector._l3_results(
        packet("l3-moderate", seconds=5, gas_ratio=0.74, gas_raw=3029),
        START + timedelta(seconds=5),
        set(),
    )
    assert first_layers == set()
    assert first_channels["gas_ratio"] is False
    assert second_layers == {"L3"}
    assert second_channels["gas_ratio"] is True

    detector.reset_detector_state()
    prime_baseline("l3-gap")
    first_layers, _ = detector._l3_results(
        packet("l3-gap", gas_ratio=0.74, gas_raw=3029), START, set()
    )
    after_gap_layers, after_gap_channels = detector._l3_results(
        packet("l3-gap", seconds=20, gas_ratio=0.74, gas_raw=3029),
        START + timedelta(seconds=20),
        set(),
    )
    assert first_layers == set()
    assert after_gap_layers == set()
    assert after_gap_channels["gas_ratio"] is False

    prime_baseline("l3-strong")
    strong_layers, strong_channels = detector._l3_results(
        packet("l3-strong", gas_ratio=0.70, gas_raw=2867),
        START,
        set(),
    )
    assert strong_layers == {"L3"}
    assert strong_channels["gas_ratio"] is True


def test_l2_moderate_scores_need_two_packets_but_noise_peak_is_immediate():
    moderate_channels = (
        ("gas_ratio", [0.79, 0.81] * 10, 0.73),
        ("noise_idx", [40.0, 41.0] * 10, 43.8),
        ("temp", [20.0, 21.0] * 10, 24.5),
    )
    for channel, baseline_values, anomaly_value in moderate_channels:
        node_id = "l2-moderate-" + channel
        detector._rolling_windows[(node_id, channel)].extend(
            (START - timedelta(seconds=100 - index * 5), value)
            for index, value in enumerate(baseline_values)
        )
        base_packet = packet(node_id, sim=True, **{channel: anomaly_value})
        if channel == "gas_ratio":
            base_packet["gas_raw"] = 2984
        first = detector._rolling_results(base_packet, START, set())[1]
        second_packet = packet(
            node_id,
            seconds=5,
            sim=True,
            **{channel: anomaly_value},
        )
        if channel == "gas_ratio":
            second_packet["gas_raw"] = 2984
        second = detector._rolling_results(
            second_packet, START + timedelta(seconds=5), set()
        )[1]
        assert first[channel] is False
        assert second[channel] is True

        gap_node = "l2-gap-" + channel
        detector._rolling_windows[(gap_node, channel)].extend(
            (START - timedelta(seconds=100 - index * 5), value)
            for index, value in enumerate(baseline_values)
        )
        first_gap_packet = packet(gap_node, sim=True, **{channel: anomaly_value})
        if channel == "gas_ratio":
            first_gap_packet["gas_raw"] = 2984
        detector._rolling_results(first_gap_packet, START, set())
        second_gap_packet = packet(
            gap_node, seconds=20, sim=True, **{channel: anomaly_value}
        )
        if channel == "gas_ratio":
            second_gap_packet["gas_raw"] = 2984
        after_gap = detector._rolling_results(
            second_gap_packet, START + timedelta(seconds=20), set()
        )[1]
        assert after_gap[channel] is False

    peak_node = "l2-peak"
    detector._rolling_windows[(peak_node, "noise_peak")].extend(
        (START - timedelta(seconds=100 - index * 5), value)
        for index, value in enumerate([60.0, 61.0] * 10)
    )
    peak = detector._rolling_results(
        packet(peak_node, sim=True, noise_peak=64.0),
        START,
        set(),
    )[1]

    assert peak["noise_peak"] is True


def test_l2_strong_directional_score_fires_immediately():
    node_id = "l2-strong"
    detector._rolling_windows[(node_id, "gas_ratio")].extend(
        (START - timedelta(seconds=100 - index * 5), value)
        for index, value in enumerate([0.79, 0.81] * 10)
    )
    flags = detector._rolling_results(
        packet(node_id, sim=True, gas_ratio=0.70, gas_raw=2867),
        START,
        set(),
    )[1]

    assert flags["gas_ratio"] is True


def test_l5_uses_three_channel_minimum_scales_and_excludes_rh():
    prime_baseline("sim-00")
    detector._spatial_history["sim-01"] = {
        "timestamp": START,
        "lat": 40.5897,
        "lon": 49.6736,
        "residuals": {"gas_ratio": 0.0, "noise_idx": 0.0, "temp": 0.0},
    }

    below_scales = detector._l5_result(
        packet("sim-00", gas_ratio=0.71, noise_idx=48.4, temp=25.0),
        START + timedelta(seconds=1),
    )
    assert below_scales[2] == set()

    detector.reset_detector_state()
    prime_baseline("sim-00")
    detector._spatial_history["sim-01"] = {
        "timestamp": START,
        "lat": 40.5897,
        "lon": 49.6736,
        "residuals": {"gas_ratio": 0.0, "noise_idx": 0.0, "temp": 0.0},
    }
    is_fault, is_plume, anomalous = detector._l5_result(
        packet("sim-00", gas_ratio=0.69, noise_idx=48.6, temp=25.1, rh=95.0),
        START + timedelta(seconds=1),
    )

    assert is_fault is True
    assert is_plume is False
    assert anomalous == {"gas_ratio", "noise_idx", "temp"}
    assert "rh" not in detector._spatial_history["sim-00"]["residuals"]


def _training_rows(path: Path):
    rows = []
    for index in range(120):
        sample = packet(
            "train-node",
            seconds=index * 5,
            ts=(START + timedelta(seconds=index * 5)).isoformat().replace(
                "+00:00", "Z"
            ),
            gas_ratio=0.78 + (index % 7) * 0.005,
            gas_raw=round((0.78 + (index % 7) * 0.005) * 4095),
            noise_idx=58.0 + (index % 9) * 0.7,
            noise_peak=62.0 + (index % 11) * 0.8,
            temp=18.0 + (index % 5) * 0.4,
            rh=45.0 + (index % 13),
        )
        rows.append(sample)
    path.write_text(
        "\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8"
    )
    return rows


def test_l4_uses_calibrated_threshold_and_three_packet_persistence(tmp_path):
    training_path = tmp_path / "train.jsonl"
    rows = _training_rows(training_path)
    cache_path = tmp_path / "detector_baseline.joblib"
    detector.initialize_detector(training_path, cache_path)

    features = np.asarray(
        [
            detector._feature_vector(row, detector._packet_timestamp(row["ts"]))
            for row in rows
        ],
        dtype=float,
    )
    expected_threshold = np.percentile(
        detector._l4_model.decision_function(features), 0.1
    )
    assert detector._l4_score_threshold == expected_threshold
    assert cache_path.is_file()
    detector.save_detector_baseline(cache_path)
    detector.reset_detector_state()
    detector.initialize_detector(training_path, cache_path)
    assert detector._l4_score_threshold == expected_threshold

    class LowScoreModel:
        def decision_function(self, _features):
            return np.asarray([-1.0])

    detector._l4_model = LowScoreModel()
    detector._l4_score_threshold = 0.0
    first = detector.process_packet(packet("persistent-node", seconds=0), now=START)
    second = detector.process_packet(
        packet("persistent-node", seconds=5), now=START + timedelta(seconds=5)
    )
    third = detector.process_packet(
        packet("persistent-node", seconds=10), now=START + timedelta(seconds=10)
    )

    assert "L4" not in first["triggered_layers"]
    assert "L4" not in second["triggered_layers"]
    assert "L4" in third["triggered_layers"]
    assert third["event_label"] == "General multivariate anomaly"

    detector.process_packet(packet("gap-node", seconds=0), now=START)
    detector.process_packet(
        packet("gap-node", seconds=5), now=START + timedelta(seconds=5)
    )
    after_gap = detector.process_packet(
        packet("gap-node", seconds=25), now=START + timedelta(seconds=25)
    )
    assert "L4" not in after_gap["triggered_layers"]
    detector.process_packet(
        packet("gap-node", seconds=30), now=START + timedelta(seconds=30)
    )
    after_three = detector.process_packet(
        packet("gap-node", seconds=35), now=START + timedelta(seconds=35)
    )
    assert "L4" in after_three["triggered_layers"]


def test_clean_training_row_keeps_rows_outside_l1_thresholds():
    sample = packet(
        gas_ratio=0.50,
        gas_raw=2048,
        noise_idx=80.0,
        noise_peak=85.0,
        temp=36.0,
    )

    assert detector._clean_training_row(sample) is not None


def _write_quarter_hour_training_rows(path: Path, count: int):
    rows = []
    for index in range(count):
        sample = packet(
            "fit-node",
            seconds=index,
            ts=(START + timedelta(seconds=index)).isoformat().replace(
                "+00:00", "Z"
            ),
            gas_ratio=0.78 + (index % 7) * 0.005,
            gas_raw=round((0.78 + (index % 7) * 0.005) * 4095),
            noise_idx=58.0 + (index % 9) * 0.7,
            noise_peak=62.0 + (index % 11) * 0.8,
            temp=18.0 + (index % 5) * 0.4,
            rh=45.0 + (index % 13),
        )
        rows.append(sample)
    path.write_text(
        "\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8"
    )
    return rows


def test_fit_baselines_keeps_all_clean_rows_in_file_ordered_quarter_buckets(tmp_path):
    training_path = tmp_path / "training.jsonl"
    rows = _write_quarter_hour_training_rows(training_path, 350)

    baselines, _model, _threshold = detector.fit_baselines(training_path)

    assert baselines
    assert all(len(key) == 4 for key in baselines)
    expected_counts = {}
    for row in rows:
        timestamp = detector._packet_timestamp(row["ts"])
        hour, quarter, weekend = detector._l3_context(timestamp)
        key = (row["node_id"], hour, quarter, weekend)
        expected_counts[key] = expected_counts.get(key, 0) + 1
    for key, available in expected_counts.items():
        expected_length = min(detector.L3_WINDOW_SIZE, available)
        assert all(
            len(bucket) == expected_length
            for bucket in baselines[key].values()
        )
    assert max(len(bucket) for channels in baselines.values()
               for bucket in channels.values()) == detector.L3_WINDOW_SIZE


def test_eval_and_initialize_detector_install_identical_baselines(tmp_path):
    training_path = tmp_path / "training.jsonl"
    _write_quarter_hour_training_rows(training_path, 350)
    cache_path = tmp_path / "baseline.joblib"

    evaluator.fit_in_memory(training_path)
    eval_baselines = {
        key: {channel: len(values) for channel, values in channels.items()}
        for key, channels in detector._l3_baselines.items()
    }

    detector.reset_detector_state()
    detector.initialize_detector(training_path, cache_path)
    initialized_baselines = {
        key: {channel: len(values) for channel, values in channels.items()}
        for key, channels in detector._l3_baselines.items()
    }

    assert all(len(key) == 4 for key in initialized_baselines)
    assert initialized_baselines == eval_baselines


def test_initialize_detector_ignores_cache_with_old_l3_keys(tmp_path):
    training_path = tmp_path / "training.jsonl"
    _write_quarter_hour_training_rows(training_path, 40)
    cache_path = tmp_path / "legacy.joblib"
    detector.joblib.dump(
        {
            "l3_baselines": {("fit-node", 8, True): {}},
            "l4_model": None,
            "l4_score_threshold": 0.0,
        },
        cache_path,
    )

    detector.initialize_detector(training_path, cache_path)

    assert detector._l4_model is not None
    assert detector._l4_score_threshold is not None
    assert all(len(key) == 4 for key in detector._l3_baselines)


def test_packet_timestamp_rejects_naive_iso_timestamp():
    with pytest.raises(ValueError, match="ISO-8601 UTC"):
        detector._packet_timestamp("2026-12-13T04:00:00")


def test_l4_evaluates_environmental_channels_when_mobile_gps_fails():
    class LowScoreModel:
        def __init__(self):
            self.calls = 0

        def decision_function(self, _features):
            self.calls += 1
            return np.asarray([-1.0])

    model = LowScoreModel()
    detector._l4_model = model
    detector._l4_score_threshold = 0.0
    mobile = packet(
        "mobile-node",
        mode="mobile",
        fix=False,
        lat=None,
        lon=None,
        sim=False,
        edge_alert=True,
    )

    result = detector.process_packet(mobile, now=START)

    assert model.calls == 1
    assert "L4" in result["triggered_layers"]
    assert result["event_label"] == "Hardware / sensor fault"


def _prime_spatial_nodes():
    for node_id in ("sim-00", "sim-01", "sim-04"):
        prime_baseline(node_id)


def test_l5_distinguishes_single_node_fault_from_neighbor_plume():
    _prime_spatial_nodes()
    detector.process_packet(
        packet("sim-01", seconds=0, lon=49.6736),
        now=START + timedelta(seconds=1),
    )
    detector.process_packet(
        packet("sim-04", seconds=0, lat=40.5937),
        now=START + timedelta(seconds=1),
    )
    fault = None
    for seconds in (5, 10, 15):
        fault = detector.process_packet(
            packet("sim-00", seconds=seconds, noise_idx=60.5, noise_peak=65.0),
            now=START + timedelta(seconds=seconds + 1),
        )

    assert fault["is_fault"] is True
    assert fault["event_label"] == "Hardware / sensor fault"
    assert "L5" in fault["triggered_layers"]

    detector.reset_detector_state()
    _prime_spatial_nodes()
    detector.process_packet(
        packet("sim-01", seconds=0, lon=49.6736, noise_idx=60.5, noise_peak=65.0),
        now=START + timedelta(seconds=1),
    )
    detector.process_packet(
        packet("sim-04", seconds=0, lat=40.5937, noise_idx=60.5, noise_peak=65.0),
        now=START + timedelta(seconds=1),
    )
    plume = detector.process_packet(
        packet("sim-00", seconds=5, noise_idx=60.5, noise_peak=65.0),
        now=START + timedelta(seconds=6),
    )

    assert plume["is_fault"] is False
    assert "L5" in plume["triggered_layers"]


def test_l5_handles_colocated_neighbors_without_zero_distance_weights():
    prime_baseline("sim-00")
    co_located = {
        "timestamp": START,
        "lat": 40.5897,
        "lon": 49.6686,
        "residuals": {"noise_idx": 20.0},
    }
    detector._spatial_history["sim-01"] = dict(co_located)
    detector._spatial_history["sim-02"] = dict(co_located)

    is_fault, is_plume, _ = detector._l5_result(
        packet("sim-00", noise_idx=60.5),
        START,
    )

    assert is_fault is True
    assert is_plume is False


def test_l5_skips_when_no_valid_neighbors_are_available():
    prime_baseline("sim-00")

    is_fault, is_plume, _ = detector._l5_result(
        packet("sim-00", noise_idx=60.5),
        START,
    )

    assert is_fault is False
    assert is_plume is False


def test_l5_single_neighbor_spike_is_classified_as_fault():
    prime_baseline("sim-00")
    detector._spatial_history["sim-01"] = {
        "timestamp": START,
        "lat": 40.5897,
        "lon": 49.6736,
        "residuals": {"noise_idx": 0.0},
    }

    result = None
    for seconds in (0, 5, 10):
        result = detector.process_packet(
            packet("sim-00", seconds=seconds, noise_idx=60.5, noise_peak=65.0),
            now=START + timedelta(seconds=seconds + 1),
        )

    assert result["is_fault"] is True
    assert result["event_label"] == "Hardware / sensor fault"
    assert "L5" in result["triggered_layers"]


def test_l5_isolation_uses_union_of_logical_l2_l3_and_l5_channels(monkeypatch):
    monkeypatch.setattr(
        detector,
        "_rolling_results",
        lambda *_args, **_kwargs: (
            {"L2"},
            {
                "gas_ratio": True,
                "noise_idx": False,
                "noise_peak": False,
                "temp": False,
            },
        ),
    )
    monkeypatch.setattr(
        detector,
        "_l3_results",
        lambda *_args, **_kwargs: (
            set(),
            {"gas_ratio": False, "noise_idx": False, "temp": True},
        ),
    )
    monkeypatch.setattr(
        detector, "_l4_result", lambda *_args, **_kwargs: False
    )
    monkeypatch.setattr(
        detector,
        "_l5_result",
        lambda *_args, **_kwargs: (True, False, {"noise_idx"}),
    )

    result = detector.process_packet(
        packet("sim-00", noise_idx=60.5),
        now=START + timedelta(seconds=1),
    )

    assert result["is_fault"] is False
    assert result["event_label"] == "Combustion / chemical fumes"


def test_l5_noise_index_and_peak_count_as_one_logical_channel(monkeypatch):
    monkeypatch.setattr(
        detector,
        "_rolling_results",
        lambda *_args, **_kwargs: (
            set(),
            {
                "gas_ratio": False,
                "noise_idx": False,
                "noise_peak": False,
                "temp": False,
            },
        ),
    )
    monkeypatch.setattr(
        detector,
        "_l3_results",
        lambda *_args, **_kwargs: (
            set(),
            {"gas_ratio": False, "noise_idx": False, "temp": False},
        ),
    )
    monkeypatch.setattr(
        detector, "_l4_result", lambda *_args, **_kwargs: False
    )
    monkeypatch.setattr(
        detector,
        "_l5_result",
        lambda *_args, **_kwargs: (
            True, False, {"noise_idx", "noise_peak"}
        ),
    )

    result = None
    for seconds in (0, 5, 10):
        result = detector.process_packet(
            packet("sim-00", seconds=seconds, noise_idx=60.5, noise_peak=90.0),
            now=START + timedelta(seconds=seconds + 1),
        )

    assert result["is_fault"] is True
    assert result["event_label"] == "Hardware / sensor fault"


def test_l5_multichannel_spike_is_classified_as_combustion():
    prime_baseline("sim-00")
    detector._spatial_history["sim-01"] = {
        "timestamp": START,
        "lat": 40.5897,
        "lon": 49.6736,
        "residuals": {"gas_ratio": 0.0, "noise_idx": 0.0, "temp": 0.0},
    }

    result = detector.process_packet(
        packet(
            "sim-00",
            seconds=5,
            gas_ratio=0.45,
            gas_raw=1843,
            noise_idx=60.5,
            noise_peak=65.0,
        ),
        now=START + timedelta(seconds=6),
    )

    assert result["is_fault"] is False
    assert "L5" in result["triggered_layers"]
    assert result["event_label"] == "Combustion / chemical fumes"


def test_l5_single_channel_spike_is_not_hardware_fault_when_l4_triggers(monkeypatch):
    prime_baseline("sim-00")
    detector._spatial_history["sim-01"] = {
        "timestamp": START,
        "lat": 40.5897,
        "lon": 49.6736,
        "residuals": {"noise_idx": 0.0},
    }
    monkeypatch.setattr(detector, "_l4_result", lambda *_args, **_kwargs: True)

    result = detector.process_packet(
        packet("sim-00", seconds=5, noise_idx=60.5, noise_peak=65.0),
        now=START + timedelta(seconds=6),
    )

    assert result["is_fault"] is False
    assert "L4" in result["triggered_layers"]
    assert result["event_label"] == "General multivariate anomaly"


def test_l5_single_neighbor_shared_residual_shift_is_plume():
    prime_baseline("sim-00")
    detector._spatial_history["sim-01"] = {
        "timestamp": START,
        "lat": 40.5897,
        "lon": 49.6736,
        "residuals": {"noise_idx": 20.0},
    }

    is_fault, is_plume, _ = detector._l5_result(
        packet("sim-00", noise_idx=60.5),
        START,
    )

    assert is_fault is False
    assert is_plume is True


def test_l5_residuals_use_each_nodes_own_baseline():
    prime_baseline("sim-00")
    prime_baseline("sim-01")
    detector._l3_baselines[("sim-01", 8, 0, True)]["noise_idx"] = deque(
        [59.9, 60.1] * 30,
        maxlen=detector.L3_WINDOW_SIZE,
    )

    detector._l5_result(packet("sim-00", noise_idx=60.5), START)
    detector._l5_result(packet("sim-01", noise_idx=60.5), START)

    assert detector._spatial_history["sim-00"]["residuals"]["noise_idx"] == 20.0
    assert detector._spatial_history["sim-01"]["residuals"]["noise_idx"] == 0.5


def test_isolated_l5_candidates_are_suppressed_until_the_third_packet(monkeypatch):
    monkeypatch.setattr(
        detector,
        "_rolling_results",
        lambda *_args, **_kwargs: (
            set(),
            {
                "gas_ratio": False,
                "noise_idx": False,
                "noise_peak": False,
                "temp": False,
            },
        ),
    )
    monkeypatch.setattr(
        detector,
        "_l3_results",
        lambda *_args, **_kwargs: (
            set(),
            {"gas_ratio": False, "noise_idx": False, "temp": False},
        ),
    )
    monkeypatch.setattr(detector, "_l4_result", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(
        detector,
        "_l5_result",
        lambda *_args, **_kwargs: (True, False, {"noise_idx"}),
    )

    results = [
        detector.process_packet(
            packet("sim-00", seconds=seconds),
            now=START + timedelta(seconds=seconds + 1),
        )
        for seconds in (0, 5, 10)
    ]

    for result in results[:2]:
        assert result["is_fault"] is False
        assert "L5" not in result["triggered_layers"]
        assert result["event_label"] == "Normal"
    assert results[2]["is_fault"] is True
    assert results[2]["event_label"] == "Hardware / sensor fault"
    assert "L5" in results[2]["triggered_layers"]


def test_backfill_does_not_change_isolated_l5_persistence_and_reset_clears_it():
    detector._l5_isolated_streaks["sim-00"] = (2, START)

    detector.process_packet(packet("sim-00"), backfill=True)

    assert detector._l5_isolated_streaks == {"sim-00": (2, START)}
    detector.reset_detector_state()
    assert detector._l5_isolated_streaks == {}


def test_isolated_l5_persistence_resets_on_long_gaps_and_non_candidates(monkeypatch):
    monkeypatch.setattr(
        detector,
        "_rolling_results",
        lambda *_args, **_kwargs: (
            set(),
            {
                "gas_ratio": False,
                "noise_idx": False,
                "noise_peak": False,
                "temp": False,
            },
        ),
    )
    monkeypatch.setattr(
        detector,
        "_l3_results",
        lambda *_args, **_kwargs: (
            set(),
            {"gas_ratio": False, "noise_idx": False, "temp": False},
        ),
    )
    monkeypatch.setattr(detector, "_l4_result", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(
        detector, "_l5_result", lambda *_args, **_kwargs: (True, False, {"temp"})
    )

    after_gap = [
        detector.process_packet(
            packet("sim-00", seconds=seconds),
            now=START + timedelta(seconds=seconds + 1),
        )
        for seconds in (0, 20, 25, 30)
    ]
    assert all(not result["is_fault"] for result in after_gap[:3])
    assert after_gap[3]["is_fault"] is True

    detector.reset_detector_state()
    l5_candidates = iter((True, False, True, True, True))

    def l5_with_non_candidates(*_args, **_kwargs):
        active = next(l5_candidates)
        return active, False, {"temp"} if active else set()

    monkeypatch.setattr(
        detector,
        "_l5_result",
        l5_with_non_candidates,
    )
    after_non_candidate = [
        detector.process_packet(
            packet("sim-00", seconds=seconds),
            now=START + timedelta(seconds=seconds + 1),
        )
        for seconds in (0, 5, 10, 15, 20)
    ]
    assert all(not result["is_fault"] for result in after_non_candidate[:4])
    assert after_non_candidate[4]["is_fault"] is True


def test_general_requires_l4_or_two_distinct_logical_channels():
    base = (
        packet("sim-00"),
        START,
        set(),
        set(),
        {"gas_ratio": False, "noise_idx": False, "noise_peak": False, "temp": False},
        {"gas_ratio": False, "noise_idx": False, "temp": False},
        False,
    )

    single_channel = detector._classify(*base, l5_channels={"noise_idx"})
    multi_channel = detector._classify(
        *base, l5_channels={"noise_idx", "temp"}
    )
    l4_only = detector._classify(*base[:6], True)

    assert single_channel == ("Normal", False)
    assert multi_channel == ("General multivariate anomaly", False)
    assert l4_only == ("General multivariate anomaly", False)
