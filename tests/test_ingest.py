import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

from sqlalchemy.dialects import mysql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend.db import Reading, normalize_reading, reading_insert_statement
from backend.main import handle_mqtt_message, parse_batch


def sample_packet(**overrides):
    packet = {
        "schema_version": 1,
        "seq": 10,
        "node_id": "hero-01",
        "ts": "2026-12-13T09:15:00Z",
        "time_src": "gps",
        "mode": "mobile",
        "lat": 40.5897,
        "lon": 49.6686,
        "fix": True,
        "sats": 8,
        "gas_raw": 1420,
        "gas_ratio": 0.85,
        "temp": 18.4,
        "rh": 61.2,
        "noise_idx": 38.4,
        "noise_peak": 64.0,
        "noise_hits": 0,
        "edge_alert": False,
        "sim": False,
    }
    packet.update(overrides)
    return packet


def test_nullable_sensor_and_location_values_are_preserved():
    values = normalize_reading(
        sample_packet(temp=None, lat=None, gas_ratio=float("nan"))
    )

    assert values["temp"] is None
    assert values["lat"] is None
    assert values["gas_ratio"] is None
    assert values["ts"] == datetime(2026, 12, 13, 9, 15, tzinfo=timezone.utc).replace(
        tzinfo=None
    )


def test_batch_parser_accepts_chunks_of_up_to_fifteen_records():
    records = [sample_packet(seq=seq) for seq in range(15)]
    assert parse_batch(json.dumps(records)) == records

    try:
        parse_batch(json.dumps(records + [sample_packet(seq=15)]))
    except ValueError as exc:
        assert "between 1 and 15" in str(exc)
    else:
        raise AssertionError("a batch larger than 15 records must be rejected")


def test_batch_messages_are_stored_as_backfill(monkeypatch):
    records = [sample_packet(seq=seq) for seq in range(3)]
    processed = []

    async def capture(packet, backfill=False):
        processed.append((packet, backfill))

    monkeypatch.setattr("backend.main.process_packet", capture)
    asyncio.run(handle_mqtt_message("city/hero-01/batch", json.dumps(records)))

    assert processed == [(record, True) for record in records]


def test_duplicate_node_timestamp_uses_mysql_noop_upsert():
    statement = reading_insert_statement(normalize_reading(sample_packet()))
    sql = str(statement.compile(dialect=mysql.dialect()))
    unique_keys = {
        tuple(column.name for column in constraint.columns)
        for constraint in Reading.__table__.constraints
        if constraint.__class__.__name__ == "UniqueConstraint"
    }

    assert "ON DUPLICATE KEY UPDATE id = id" in sql
    assert ("node_id", "ts") in unique_keys
