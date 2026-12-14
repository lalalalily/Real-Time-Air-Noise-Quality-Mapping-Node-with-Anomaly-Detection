from datetime import datetime, timedelta, timezone

from eval import (
    compute_metrics,
    confusion_matrix,
    expand_targets,
    false_alarms_per_node_day,
    intervals_overlap,
    match_targets,
    merge_episodes,
)


UTC = timezone.utc
BASE = datetime(2026, 12, 1, tzinfo=UTC)


def timestamp(seconds):
    return BASE + timedelta(seconds=seconds)


def test_expand_targets_expands_multi_node_labels():
    labels = [{
        "event_id": 7,
        "label": "Horn / siren / impulsive noise",
        "nodes": ["sim-00", "sim-06", "sim-10"],
        "start_ts": "2026-12-01T01:20:50Z",
        "end_ts": "2026-12-01T01:21:20Z",
    }]
    targets = expand_targets(labels)

    assert len(targets) == 3
    assert [target["node_id"] for target in targets] == ["sim-00", "sim-06", "sim-10"]
    assert all(target["event_id"] == 7 for target in targets)
    assert all(target["label"] == "Horn / siren / impulsive noise" for target in targets)


def test_episode_merging_at_fifteen_seconds_not_over():
    at_limit = [
        {"node_id": "n1", "ts": timestamp(0), "event_label": "Heavy traffic"},
        {"node_id": "n1", "ts": timestamp(15), "event_label": "Heavy traffic"},
    ]
    over_limit = [
        {"node_id": "n1", "ts": timestamp(0), "event_label": "Heavy traffic"},
        {"node_id": "n1", "ts": timestamp(16), "event_label": "Heavy traffic"},
    ]

    assert len(merge_episodes(at_limit, merge_labels=True)) == 1
    assert len(merge_episodes(over_limit, merge_labels=True)) == 2


def test_plus_or_minus_fifteen_overlap_hit_and_miss():
    target = {
        "event_id": 1,
        "node_id": "n1",
        "label": "Combustion / chemical fumes",
        "start_ts": timestamp(100),
        "end_ts": timestamp(130),
    }
    assert intervals_overlap(
        target["start_ts"] - timedelta(seconds=15),
        target["end_ts"] + timedelta(seconds=15),
        timestamp(145),
        timestamp(145),
    )
    assert not intervals_overlap(
        target["start_ts"] - timedelta(seconds=15),
        target["end_ts"] + timedelta(seconds=15),
        timestamp(146),
        timestamp(146),
    )


def test_match_targets_records_hit_miss_and_detection_delay():
    targets = [{
        "event_id": 1,
        "node_id": "n1",
        "label": "Heavy traffic",
        "start_ts": timestamp(100),
        "end_ts": timestamp(130),
    }]
    hit_episode = [{
        "node_id": "n1",
        "event_label": "Heavy traffic",
        "start_ts": timestamp(108),
        "end_ts": timestamp(115),
    }]
    tp, fp, fn, delays = match_targets(targets, hit_episode, require_label=True)

    assert (tp, fp, fn) == (1, 0, 0)
    assert delays == [8.0]

    miss_episode = [{
        "node_id": "n1",
        "event_label": "Heavy traffic",
        "start_ts": timestamp(146),
        "end_ts": timestamp(150),
    }]
    assert match_targets(targets, miss_episode, require_label=True)[:3] == (0, 1, 1)


def test_false_alarms_per_node_day_math():
    assert false_alarms_per_node_day(6, 12, 1) == 0.5
    assert compute_metrics(8, 4, 2, 12, 2)["False_alarms_per_node_day"] == 4 / 24


def test_confusion_matrix_assigns_earliest_overlapping_episode_label():
    target = {
        "event_id": 1,
        "node_id": "n1",
        "label": "Heavy traffic",
        "start_ts": timestamp(100),
        "end_ts": timestamp(130),
    }
    episodes = [
        {
            "node_id": "n1",
            "event_label": "Horn / siren / impulsive noise",
            "start_ts": timestamp(120),
            "end_ts": timestamp(125),
        },
        {
            "node_id": "n1",
            "event_label": "Heavy traffic",
            "start_ts": timestamp(110),
            "end_ts": timestamp(112),
        },
    ]
    matrix = confusion_matrix([target], episodes)

    assert matrix["rows"]["Heavy traffic"]["Heavy traffic"] == 1
    assert matrix["rows"]["Heavy traffic"]["Horn / siren / impulsive noise"] == 0


def test_confusion_matrix_uses_longest_episode_for_equal_start_tie_and_none():
    tied_target = {
        "event_id": 1,
        "node_id": "n1",
        "label": "Heavy traffic",
        "start_ts": timestamp(100),
        "end_ts": timestamp(130),
    }
    tied_episodes = [
        {
            "node_id": "n1",
            "event_label": "Heavy traffic",
            "start_ts": timestamp(110),
            "end_ts": timestamp(112),
        },
        {
            "node_id": "n1",
            "event_label": "Horn / siren / impulsive noise",
            "start_ts": timestamp(110),
            "end_ts": timestamp(125),
        },
    ]
    tied_matrix = confusion_matrix([tied_target], tied_episodes)
    assert tied_matrix["rows"]["Heavy traffic"]["Horn / siren / impulsive noise"] == 1

    none_target = {
        "event_id": 2,
        "node_id": "n2",
        "label": "Combustion / chemical fumes",
        "start_ts": timestamp(200),
        "end_ts": timestamp(220),
    }
    none_matrix = confusion_matrix([none_target], tied_episodes)
    assert none_matrix["rows"]["Combustion / chemical fumes"]["None"] == 1
