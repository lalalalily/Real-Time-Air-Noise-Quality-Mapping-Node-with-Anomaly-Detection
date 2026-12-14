import argparse
import json
import random
import sys
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable
from zoneinfo import ZoneInfo

import numpy as np
from sklearn.ensemble import IsolationForest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend import detector


UTC = timezone.utc
BAKU = ZoneInfo("Asia/Baku")
L3_CHANNELS = ("gas_ratio", "noise_idx", "temp")
L3_WINDOW_SIZE = 300
L4_MAX_TRAINING_ROWS = 50_000


def parse_timestamp(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    offset = timestamp.utcoffset()
    if offset != timedelta(0):
        raise ValueError("timestamps must use UTC")
    return timestamp.astimezone(UTC)


def load_jsonl(path: str | Path) -> list[dict]:
    packets = []
    with Path(path).open("r", encoding="utf-8") as source:
        for line in source:
            if line.strip():
                packets.append(json.loads(line))
    return packets


def expand_targets(labels: list[dict] | str | Path) -> list[dict]:
    if isinstance(labels, (str, Path)):
        with Path(labels).open("r", encoding="utf-8") as source:
            labels = json.load(source)
    targets = []
    for event in labels:
        for node_id in event["nodes"]:
            targets.append({
                "event_id": event["event_id"],
                "node_id": node_id,
                "label": event["label"],
                "start_ts": parse_timestamp(event["start_ts"]),
                "end_ts": parse_timestamp(event["end_ts"]),
            })
    return targets


def merge_episodes(predictions: Iterable[dict], merge_labels: bool = False,
                   max_gap_seconds: float = 15.0) -> list[dict]:
    by_node = defaultdict(list)
    for prediction in predictions:
        timestamp = prediction["ts"] if isinstance(prediction.get("ts"), datetime) else parse_timestamp(prediction["ts"])
        by_node[prediction["node_id"]].append({
            "ts": timestamp,
            "event_label": prediction.get("event_label", "Normal"),
        })

    episodes = []
    for node_id, records in by_node.items():
        records.sort(key=lambda record: record["ts"])
        current = None
        for record in records:
            label = record["event_label"]
            if label == "Normal":
                if current is not None:
                    episodes.append(current)
                    current = None
                continue
            if current is not None:
                same_label = not merge_labels or current["event_label"] == label
                gap = (record["ts"] - current["end_ts"]).total_seconds()
                if same_label and gap <= max_gap_seconds:
                    current["end_ts"] = record["ts"]
                    continue
                episodes.append(current)
            current = {
                "node_id": node_id,
                "event_label": label,
                "start_ts": record["ts"],
                "end_ts": record["ts"],
            }
        if current is not None:
            episodes.append(current)
    return episodes


def confusion_matrix(targets: Iterable[dict], episodes: Iterable[dict]) -> dict:
    target_list = list(targets)
    episode_list = list(episodes)
    ground_labels = sorted({target["label"] for target in target_list})
    predicted_labels = sorted({
        episode["event_label"] for episode in episode_list
        if episode["event_label"] != "Normal"
    })
    columns = predicted_labels + ["None"]
    matrix = {ground: {column: 0 for column in columns} for ground in ground_labels}
    for target in target_list:
        overlapping = [
            episode for episode in episode_list
            if episode["node_id"] == target["node_id"]
            and intervals_overlap(
                target["start_ts"] - timedelta(seconds=15),
                target["end_ts"] + timedelta(seconds=15),
                episode["start_ts"],
                episode["end_ts"],
            )
        ]
        if not overlapping:
            matrix[target["label"]]["None"] += 1
            continue
        earliest = min(
            overlapping,
            key=lambda episode: (
                episode["start_ts"],
                -(episode["end_ts"] - episode["start_ts"]).total_seconds(),
            ),
        )
        matrix[target["label"]][earliest["event_label"]] += 1
    return {"labels": ground_labels, "columns": columns, "rows": matrix}


def intervals_overlap(start_a: datetime, end_a: datetime,
                     start_b: datetime, end_b: datetime) -> bool:
    return start_a <= end_b and start_b <= end_a


def match_targets(targets: Iterable[dict], episodes: Iterable[dict],
                  require_label: bool = False) -> tuple[int, int, int, list[float]]:
    target_list = list(targets)
    unmatched_episodes = list(episodes)
    matched_delays = []
    tp = 0
    for target in target_list:
        target_start = target["start_ts"]
        target_end = target["end_ts"]
        matched_index = None
        for index, episode in enumerate(unmatched_episodes):
            if episode["node_id"] != target["node_id"]:
                continue
            if require_label and episode["event_label"] != target["label"]:
                continue
            if intervals_overlap(
                target_start - timedelta(seconds=15),
                target_end + timedelta(seconds=15),
                episode["start_ts"],
                episode["end_ts"],
            ):
                matched_index = index
                break
        if matched_index is None:
            continue
        episode = unmatched_episodes.pop(matched_index)
        tp += 1
        matched_delays.append(max(0.0, (episode["start_ts"] - target_start).total_seconds()))
    fp = len(unmatched_episodes)
    fn = len(target_list) - tp
    return tp, fp, fn, matched_delays


def compute_metrics(tp: int, fp: int, fn: int,
                    num_nodes: int = 0, test_days: int = 0,
                    delays: Iterable[float] | None = None) -> dict:
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    false_alarm_denominator = num_nodes * test_days
    false_alarms = fp / false_alarm_denominator if false_alarm_denominator else 0.0
    delay_values = list(delays or [])
    mean_delay = sum(delay_values) / len(delay_values) if delay_values else 0.0
    return {
        "TP": tp,
        "FP": fp,
        "FN": fn,
        "Precision": precision,
        "Recall": recall,
        "F1": f1,
        "False_alarms_per_node_day": false_alarms,
        "Mean_detection_delay_s": mean_delay,
    }


def false_alarms_per_node_day(fp: int, num_nodes: int, test_days: int) -> float:
    denominator = num_nodes * test_days
    return fp / denominator if denominator else 0.0


def fit_in_memory(training_path: str | Path) -> None:
    detector.reset_detector_state()
    clean_rows = []
    for packet in load_jsonl(training_path):
        clean = detector._clean_training_row(packet)
        if clean is not None:
            clean_rows.append((clean[0], packet, clean[1]))
    if len(clean_rows) < 2:
        raise ValueError("at least two clean training rows are required")
    if len(clean_rows) > L4_MAX_TRAINING_ROWS:
        clean_rows = random.Random(42).sample(clean_rows, L4_MAX_TRAINING_ROWS)

    baselines = {}
    for timestamp, packet, _ in clean_rows:
        hour = timestamp.astimezone(BAKU).hour
        weekend = timestamp.astimezone(BAKU).weekday() >= 5
        key = (packet["node_id"], hour, weekend)
        buckets = baselines.setdefault(
            key,
            {channel: deque(maxlen=L3_WINDOW_SIZE) for channel in L3_CHANNELS},
        )
        for channel in L3_CHANNELS:
            value = detector._finite_number(packet.get(channel))
            if value is not None:
                buckets[channel].append(value)

    features = np.asarray([row[2] for row in clean_rows], dtype=float)
    model = IsolationForest(n_estimators=100, contamination="auto", random_state=42)
    model.fit(features)
    threshold = float(np.percentile(model.decision_function(features), 0.1))
    detector._l3_baselines.update(baselines)
    detector._l4_model = model
    detector._l4_score_threshold = threshold


def replay(test_packets: list[dict], config: str) -> list[dict]:
    ordered = sorted(
        test_packets,
        key=lambda packet: (
            parse_timestamp(packet["ts"]),
            packet["node_id"],
            packet.get("seq", 0),
        ),
    )
    predictions = []
    all_predictions = {
        "A": [],
        "B": [],
        "C": [],
        "D": [],
        "_diagnostics": [],
    } if config == "ALL" else None
    for packet in ordered:
        timestamp = parse_timestamp(packet["ts"])
        result = detector.process_packet(
            packet, now=timestamp, replay_mode=True
        )
        if result == {"duplicate": True}:
            continue
        layers = set(result["triggered_layers"].split(",")) if result["triggered_layers"] else set()
        if all_predictions is not None:
            all_predictions["_diagnostics"].append({
                "node_id": packet["node_id"],
                "ts": timestamp,
                "triggered_layers": result["triggered_layers"],
                "event_label": result["event_label"],
            })
            for output_config, layer in (("A", "L1"), ("B", "L2"), ("C", "L3")):
                all_predictions[output_config].append({
                    "node_id": packet["node_id"],
                    "ts": timestamp,
                    "event_label": f"{layer} Trigger" if layer in layers else "Normal",
                })
            all_predictions["D"].append({
                "node_id": packet["node_id"],
                "ts": timestamp,
                "event_label": result["event_label"],
            })
            continue
        if config == "A":
            label = "L1 Trigger" if "L1" in layers else "Normal"
        elif config == "B":
            label = "L2 Trigger" if "L2" in layers else "Normal"
        elif config == "C":
            label = "L3 Trigger" if "L3" in layers else "Normal"
        else:
            label = result["event_label"]
        predictions.append({
            "node_id": packet["node_id"],
            "ts": timestamp,
            "event_label": label,
        })
    return all_predictions if all_predictions is not None else predictions


def evaluate_config(targets: list[dict], predictions: list[dict],
                    num_nodes: int, test_days: int,
                    merge_labels: bool = False) -> dict:
    episodes = merge_episodes(predictions, merge_labels=merge_labels)
    tp, fp, fn, delays = match_targets(
        targets, episodes, require_label=merge_labels
    )
    return compute_metrics(tp, fp, fn, num_nodes, test_days, delays)


def markdown_table(rows: list[dict], headers: list[str]) -> str:
    output = ["| " + " | ".join(headers) + " |",
              "| " + " | ".join("---" for _ in headers) + " |"]
    for row in rows:
        values = []
        for header in headers:
            value = row[header]
            if isinstance(value, float):
                value = f"{value:.4f}"
            values.append(str(value))
        output.append("| " + " | ".join(values) + " |")
    return "\n".join(output)


def main() -> int:
    parser = argparse.ArgumentParser(description="Deterministic offline detector evaluation")
    parser.add_argument("--train", default="data/train_data.jsonl")
    parser.add_argument("--test", default="data/test_data.jsonl")
    parser.add_argument("--labels", default="data/test_labels.json")
    parser.add_argument("--out-json")
    parser.add_argument("--diagnose", action="store_true",
                        help="Print missed-target and false-alarm diagnostics")
    args = parser.parse_args()

    test_packets = load_jsonl(args.test)
    targets = expand_targets(args.labels)
    num_nodes = len({packet["node_id"] for packet in test_packets})
    test_days = len({
        parse_timestamp(packet["ts"]).astimezone(UTC).date()
        for packet in test_packets
    })

    table1 = []
    config_predictions = {}
    fit_in_memory(args.train)
    config_predictions = replay(test_packets, "ALL")
    for config in ("A", "B", "C", "D"):
        predictions = config_predictions[config]
        metrics = evaluate_config(targets, predictions, num_nodes, test_days)
        table1.append({
            "Config": {"A": "A (L1 Thresholds)", "B": "B (L2 Rolling MAD)",
                       "C": "C (L3 Contextual)",
                       "D": "D (Full L0-L5 Pipeline)"}[config],
            **metrics,
        })

    d_predictions = config_predictions["D"]
    d_episodes = merge_episodes(d_predictions, merge_labels=True)
    binary_d_episodes = merge_episodes(d_predictions, merge_labels=False)
    matrix_result = confusion_matrix(targets, d_episodes)
    classes = sorted({
        target["label"] for target in targets
    } | {
        episode["event_label"] for episode in d_episodes
        if episode["event_label"] != "Normal"
    })
    table2 = []
    confusion = {ground: {predicted: 0 for predicted in classes} for ground in classes}
    unmatched_d_episodes = list(d_episodes)
    matched_targets = set()
    for target_index, target in enumerate(targets):
        for episode_index, episode in enumerate(unmatched_d_episodes):
            if episode["node_id"] != target["node_id"]:
                continue
            if episode["event_label"] != target["label"]:
                continue
            if intervals_overlap(
                target["start_ts"] - timedelta(seconds=15),
                target["end_ts"] + timedelta(seconds=15),
                episode["start_ts"],
                episode["end_ts"],
            ):
                matched_targets.add(target_index)
                confusion[target["label"]][episode["event_label"]] += 1
                unmatched_d_episodes.pop(episode_index)
                break

    for event_class in classes:
        class_targets = [target for target in targets if target["label"] == event_class]
        class_episodes = [episode for episode in d_episodes if episode["event_label"] == event_class]
        matched_episodes = sum(
            1 for ground in classes for predicted in (event_class,)
            if confusion[ground].get(predicted, 0) > 0
        )
        tp = sum(confusion[event_class].values())
        fp = sum(
            1 for episode in unmatched_d_episodes
            if episode["event_label"] == event_class
        )
        fn = len(class_targets) - tp
        metrics = compute_metrics(
            tp, fp, fn, num_nodes, test_days
        )
        table2.append({"Class": event_class, **metrics})

    print("## Table 1 - Binary Anomaly Benchmark")
    print(markdown_table(table1, [
        "Config", "Precision", "Recall", "F1",
        "False_alarms_per_node_day", "Mean_detection_delay_s",
    ]))
    print()
    print("## Table 2 - Config D Per-Class Benchmark")
    print(markdown_table(table2, [
        "Class", "Precision", "Recall", "F1",
        "False_alarms_per_node_day",
    ]))
    print()
    print("## Table 2 - Config D Confusion Matrix")
    header = ["Ground Truth / Predicted"] + matrix_result["columns"]
    matrix_rows = []
    for ground in matrix_result["labels"]:
        matrix_rows.append({
            "Ground Truth / Predicted": ground,
            **{predicted: matrix_result["rows"][ground][predicted]
               for predicted in matrix_result["columns"]},
        })
    print(markdown_table(matrix_rows, header))

    if args.diagnose:
        b_episodes = merge_episodes(config_predictions["B"], merge_labels=False)
        d_binary_episodes = merge_episodes(d_predictions, merge_labels=False)
        missed_targets = []
        normal_fired_count = 0
        diagnostics = config_predictions["_diagnostics"]
        for target in targets:
            b_match = match_targets([target], b_episodes, require_label=False)[0] > 0
            d_match = match_targets([target], d_binary_episodes, require_label=False)[0] > 0
            if not (b_match and not d_match):
                continue
            window_start = target["start_ts"] - timedelta(seconds=15)
            window_end = target["end_ts"] + timedelta(seconds=15)
            packets = [
                detail for detail in diagnostics
                if detail["node_id"] == target["node_id"]
                and window_start <= detail["ts"] <= window_end
            ]
            packets.sort(key=lambda detail: detail["ts"])
            missed_targets.append({
                "event_id": target["event_id"],
                "node": target["node_id"],
                "label": target["label"],
                "packets": packets,
            })
            if any(detail["triggered_layers"] and detail["event_label"] == "Normal"
                   for detail in packets):
                normal_fired_count += 1

        print()
        print("## Diagnosed Missed Targets (Config B matched / Config D missed)")
        print(f"Targets with fired layers but Normal event_label: {normal_fired_count}")
        for missed in missed_targets:
            print(
                f"\n- event_id={missed['event_id']}, "
                f"node={missed['node']}, label={missed['label']}"
            )
            packet_rows = []
            for detail in missed["packets"]:
                packet_rows.append({
                    "UTC": detail["ts"].isoformat().replace("+00:00", "Z"),
                    "Triggered layers": detail["triggered_layers"] or "None",
                    "event_label": detail["event_label"],
                })
            if packet_rows:
                print(markdown_table(packet_rows, ["UTC", "Triggered layers", "event_label"]))
            else:
                print("No packets in the diagnostic window.")

        unmatched = list(d_binary_episodes)
        for target in targets:
            for index, episode in enumerate(unmatched):
                if episode["node_id"] != target["node_id"]:
                    continue
                if intervals_overlap(
                    target["start_ts"] - timedelta(seconds=15),
                    target["end_ts"] + timedelta(seconds=15),
                    episode["start_ts"],
                    episode["end_ts"],
                ):
                    unmatched.pop(index)
                    break

        attribution_rows = []
        label_layer_counts = {}
        zone_counts = {}
        hour_counts = {}
        for episode in unmatched:
            node_id = episode["node_id"]
            try:
                node_index = int(node_id.rsplit("-", 1)[1])
                zone = node_index % 4
            except (TypeError, ValueError, IndexError):
                zone = "unknown"
            hour = episode["start_ts"].astimezone(UTC).hour
            episode_packets = [
                detail for detail in diagnostics
                if detail["node_id"] == node_id
                and episode["start_ts"] <= detail["ts"] <= episode["end_ts"]
            ]
            layer_set = sorted({
                layer
                for detail in episode_packets
                for layer in (detail["triggered_layers"].split(",")
                              if detail["triggered_layers"] else [])
            })
            layer_text = ",".join(layer_set) if layer_set else "None"
            attribution_rows.append({
                "Episode": episode["start_ts"].isoformat().replace("+00:00", "Z"),
                "Node": node_id,
                "Zone": zone,
                "UTC hour": hour,
                "Predicted label": episode["event_label"],
                "Layer set": layer_text,
            })
            key = (episode["event_label"], layer_text)
            label_layer_counts[key] = label_layer_counts.get(key, 0) + 1
            zone_counts[zone] = zone_counts.get(zone, 0) + 1
            hour_counts[hour] = hour_counts.get(hour, 0) + 1

        print()
        print("## Diagnosed Config D False-Positive Episodes")
        if attribution_rows:
            print(markdown_table(
                attribution_rows,
                ["Episode", "Node", "Zone", "UTC hour", "Predicted label", "Layer set"],
            ))
        else:
            print("No Config D false-positive episodes.")
        print("\n### False Alarms by (Predicted Label, Layer Set)")
        print(markdown_table(
            [{"Predicted label": key[0], "Layer set": key[1], "Count": count}
             for key, count in sorted(label_layer_counts.items())],
            ["Predicted label", "Layer set", "Count"],
        ))
        print("\n### False Alarms by Node Zone")
        print(markdown_table(
            [{"Zone": zone, "Count": count}
             for zone, count in sorted(zone_counts.items(), key=lambda item: str(item[0]))],
            ["Zone", "Count"],
        ))
        print("\n### False Alarms by UTC Hour")
        print(markdown_table(
            [{"UTC hour": hour, "Count": count}
             for hour, count in sorted(hour_counts.items())],
            ["UTC hour", "Count"],
        ))
        print("\nL2 channel attribution: unavailable; process_packet results expose triggered_layers but no individual L2 channel flags.")

    results = {
        "table1": table1,
        "table2": table2,
        "confusion_matrix": {
            "labels": classes,
            "rows": confusion,
        },
        "targets": [
            {**target, "start_ts": target["start_ts"].isoformat(), "end_ts": target["end_ts"].isoformat()}
            for target in targets
        ],
    }
    if args.out_json:
        output_path = Path(args.out_json)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
