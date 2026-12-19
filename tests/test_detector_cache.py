from collections import deque
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import backend.detector as detector


class CacheModel:
    def __init__(self, value):
        self.value = value


@pytest.fixture(autouse=True)
def reset_detector_state():
    detector.reset_detector_state()
    yield
    detector.reset_detector_state()


def _set_detector_state():
    detector._l3_baselines[("node-1", 8, 2, False)] = {
        "gas_ratio": deque([0.75, 0.8], maxlen=detector.L3_WINDOW_SIZE),
    }
    detector._l4_model = CacheModel("baseline")
    detector._l4_score_threshold = -0.25


def test_truncated_cache_is_quarantined_and_refit(tmp_path, monkeypatch):
    cache_path = tmp_path / "detector_baseline.joblib"
    stale_temp_path = tmp_path / "detector_baseline.joblib.tmp-123"
    cache_path.write_bytes(b"truncated cache")
    stale_temp_path.write_bytes(b"stale temporary cache")
    expected_baselines = {("node-1", 8, 2, False): {"gas_ratio": deque([0.9])}}
    expected_model = CacheModel("refit")

    def fake_fit(_training_path):
        return expected_baselines, expected_model, -0.1

    monkeypatch.setattr(detector, "fit_baselines", fake_fit)

    detector.initialize_detector(tmp_path / "train.jsonl", cache_path)

    corrupt_files = list(tmp_path.glob("detector_baseline.joblib.corrupt-*"))
    assert len(corrupt_files) == 1
    assert corrupt_files[0].read_bytes() == b"truncated cache"
    assert stale_temp_path.read_bytes() == b"stale temporary cache"
    assert detector._l3_baselines == expected_baselines
    assert detector._l4_model is expected_model
    assert detector._l4_score_threshold == -0.1
    assert detector.joblib.load(cache_path)["l4_score_threshold"] == -0.1


def test_valid_cache_round_trips(tmp_path):
    cache_path = tmp_path / "detector_baseline.joblib"
    _set_detector_state()

    detector.save_detector_baseline(cache_path)
    detector.reset_detector_state()
    detector.initialize_detector(tmp_path / "unused-train.jsonl", cache_path)

    assert detector._l3_baselines[("node-1", 8, 2, False)]["gas_ratio"] == deque(
        [0.75, 0.8], maxlen=detector.L3_WINDOW_SIZE
    )
    assert detector._l4_model.value == "baseline"
    assert detector._l4_score_threshold == -0.25


def test_failed_dump_preserves_existing_cache_and_cleans_temp(tmp_path, monkeypatch):
    cache_path = tmp_path / "detector_baseline.joblib"
    original_cache = b"existing cache contents"
    cache_path.write_bytes(original_cache)
    _set_detector_state()

    def failing_dump(_state, temporary_file):
        temporary_file.write(b"partial")
        raise OSError("simulated write failure")

    monkeypatch.setattr(detector.joblib, "dump", failing_dump)

    with pytest.raises(OSError, match="simulated write failure"):
        detector.save_detector_baseline(cache_path)

    assert cache_path.read_bytes() == original_cache
    assert list(tmp_path.glob("detector_baseline.joblib.tmp-*")) == []
