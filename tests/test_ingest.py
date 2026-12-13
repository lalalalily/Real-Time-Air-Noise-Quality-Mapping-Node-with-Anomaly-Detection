import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.dialects import mysql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend import detector, main
from backend.db import (
    Reading,
    _database_url,
    _set_session_timezone,
    normalize_reading,
    reading_insert_statement,
)
from backend.detector import last_live_ts, reset_detector_state


class RecordingSession:
    def __init__(self, events):
        self.events = events

    async def __aenter__(self):
        return self

    async def __aexit__(self, _exc_type, _exc, _traceback):
        return False

    def begin(self):
        return self

    def add(self, event):
        self.events.append(event)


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


def _process_packet_at_timestamp(packet, backfill=False):
    timestamp = datetime.fromisoformat(packet["ts"].replace("Z", "+00:00"))
    return detector.process_packet(
        packet,
        now=timestamp + timedelta(seconds=1),
        backfill=backfill,
    )


def _patch_packet_side_effects(monkeypatch):
    events = []
    alerts = []
    broadcasts = []
    session = RecordingSession(events)

    async def insert_reading(_detected, session=None):
        return None

    async def capture_alert(detected, severity, backfill=False):
        alerts.append((detected, severity, backfill))

    async def capture_broadcast(detected):
        broadcasts.append(detected)

    monkeypatch.setattr(main, "SessionLocal", lambda: session)
    monkeypatch.setattr(main, "insert_reading", insert_reading)
    monkeypatch.setattr(main, "dispatch_telegram_alert", capture_alert)
    monkeypatch.setattr(main.connections, "broadcast", capture_broadcast)
    monkeypatch.setattr(main, "detect_packet", _process_packet_at_timestamp)
    return events, alerts, broadcasts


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


@pytest.mark.parametrize(
    "value",
    [float("nan"), float("inf"), float("-inf")],
)
def test_non_finite_nullable_values_normalize_without_type_errors(value):
    values = normalize_reading(
        sample_packet(gas_ratio=value, temp="not-a-number", lat=False)
    )

    assert values["gas_ratio"] is None
    assert values["temp"] == "not-a-number"
    assert values["lat"] is False


@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
def test_json_parsers_reject_non_finite_constants(constant):
    with pytest.raises(ValueError, match="non-finite"):
        main._parse_object('{"value":' + constant + "}")

    with pytest.raises(ValueError, match="non-finite"):
        main.parse_batch('[{"value":' + constant + "}]")


def test_naive_timestamp_is_rejected_with_warning(monkeypatch, caplog):
    async def unexpected_process(*_args, **_kwargs):
        raise AssertionError("invalid timestamps must not reach packet processing")

    monkeypatch.setattr(main, "process_packet", unexpected_process)
    naive_packet = sample_packet(ts="2026-12-13T09:15:00")

    with caplog.at_level("WARNING"):
        asyncio.run(
            main.handle_mqtt_message(
                "city/hero-01/data",
                json.dumps(naive_packet),
            )
        )

    assert "Ignoring invalid telemetry" in caplog.text
    assert "timezone-aware" in caplog.text


def test_status_message_requires_aware_timestamp(caplog):
    status = {
        "node_id": "hero-01",
        "status": "offline",
        "ts": "2026-12-13T09:15:00",
    }

    with caplog.at_level("WARNING"):
        asyncio.run(
            main.handle_mqtt_message(
                "city/hero-01/status",
                json.dumps(status),
            )
        )

    assert "Ignoring invalid status" in caplog.text
    assert "timezone-aware" in caplog.text


def test_stale_live_data_is_persisted_as_backfill_without_live_side_effects(
    monkeypatch, caplog
):
    reset_detector_state()
    persisted = []
    alerts = []
    broadcasts = []

    async def capture_persist(detected, backfill):
        persisted.append((detected, backfill))
        return None

    async def capture_alert(*_args, **_kwargs):
        alerts.append(True)

    async def capture_broadcast(*_args, **_kwargs):
        broadcasts.append(True)

    monkeypatch.setattr(main, "_persist_packet", capture_persist)
    monkeypatch.setattr(main, "dispatch_telegram_alert", capture_alert)
    monkeypatch.setattr(main.connections, "broadcast", capture_broadcast)
    stale_ts = (
        datetime.now(timezone.utc) - timedelta(seconds=31)
    ).isoformat().replace("+00:00", "Z")

    with caplog.at_level("WARNING"):
        asyncio.run(
            main.handle_mqtt_message(
                "city/hero-01/data",
                json.dumps(sample_packet(ts=stale_ts)),
            )
        )

    assert len(persisted) == 1
    assert persisted[0][1] is True
    assert "Treating stale telemetry" in caplog.text
    assert last_live_ts == {}
    assert alerts == []
    assert broadcasts == []


def test_zero_layer_packet_creates_no_event_or_alert(monkeypatch):
    reset_detector_state()
    events, alerts, broadcasts = _patch_packet_side_effects(monkeypatch)
    packet = sample_packet(
        ts="2026-12-13T08:00:00Z",
        gas_ratio=0.7,
        gas_raw=round(0.7 * 4095),
        noise_idx=70.0,
        noise_peak=75.0,
    )

    asyncio.run(main.process_packet(packet))

    assert events == []
    assert alerts == []
    assert broadcasts[0]["triggered_layers"] == ""
    assert broadcasts[0]["event_label"] == "Normal"


def test_l1_breach_still_creates_event_and_dispatches_alert(monkeypatch):
    reset_detector_state()
    events, alerts, _broadcasts = _patch_packet_side_effects(monkeypatch)
    start = datetime(2026, 12, 13, 8, 0, tzinfo=timezone.utc)

    for second in (0, 5, 10):
        timestamp = (start + timedelta(seconds=second)).isoformat().replace(
            "+00:00", "Z"
        )
        packet = sample_packet(
            node_id="l1-node",
            seq=second // 5,
            ts=timestamp,
            mode="stationary",
            gas_ratio=0.52,
            gas_raw=round(0.52 * 4095),
            rh=60.0,
            noise_idx=40.0,
            noise_peak=60.0,
        )
        asyncio.run(main.process_packet(packet))

    assert len(events) == 1
    assert events[0].event_label == "Combustion / chemical fumes"
    assert "L1" in events[0].triggered_layers
    assert len(alerts) == 1
    assert alerts[0][0]["event_label"] == "Combustion / chemical fumes"


def test_database_retry_exhaustion_rolls_back_live_dedup(monkeypatch):
    reset_detector_state()
    node_id = "retry-node"
    previous_timestamp = datetime.now(timezone.utc) - timedelta(seconds=10)
    last_live_ts[node_id] = previous_timestamp
    attempts = []
    delays = []

    async def fail_persist(_detected, _backfill):
        attempts.append(True)
        raise SQLAlchemyError("temporary database failure")

    async def capture_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(main, "_persist_packet", fail_persist)
    monkeypatch.setattr(main.asyncio, "sleep", capture_sleep)
    packet_ts = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    with pytest.raises(SQLAlchemyError, match="temporary database failure"):
        asyncio.run(
            main.process_packet(
                sample_packet(node_id=node_id, ts=packet_ts)
            )
        )

    assert len(attempts) == 3
    assert delays == [0.2, 0.5]
    assert last_live_ts[node_id] == previous_timestamp


def test_database_retry_succeeds_after_transient_failure(monkeypatch):
    reset_detector_state()
    attempts = []
    packet_ts = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    async def retry_once(_detected, _backfill):
        attempts.append(True)
        if len(attempts) == 1:
            raise SQLAlchemyError("temporary database failure")
        return None

    async def no_wait(_delay):
        return None

    monkeypatch.setattr(main, "_persist_packet", retry_once)
    monkeypatch.setattr(main.asyncio, "sleep", no_wait)

    asyncio.run(main.process_packet(sample_packet(ts=packet_ts)))

    assert len(attempts) == 2
    assert "hero-01" in last_live_ts


def test_database_url_uses_mysql_environment_when_url_is_empty(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "")
    monkeypatch.setenv("MYSQL_USER", "unit-user")
    monkeypatch.setenv("MYSQL_PASSWORD", "unit-pass")
    monkeypatch.setenv("MYSQL_HOST", "db-test")
    monkeypatch.setenv("MYSQL_PORT", "3307")
    monkeypatch.setenv("MYSQL_DATABASE", "unit_db")

    url = _database_url()

    assert url == "mysql+asyncmy://unit-user:unit-pass@db-test:3307/unit_db"


def test_database_connection_sets_session_timezone_to_utc():
    class FakeCursor:
        def __init__(self):
            self.statement = None
            self.closed = False

        def execute(self, statement):
            self.statement = statement

        def close(self):
            self.closed = True

    class FakeConnection:
        def __init__(self):
            self.cursor_instance = FakeCursor()

        def cursor(self):
            return self.cursor_instance

    connection = FakeConnection()
    _set_session_timezone(connection, None)

    assert connection.cursor_instance.statement == "SET time_zone = '+00:00'"
    assert connection.cursor_instance.closed is True


def test_batch_parser_accepts_chunks_of_up_to_fifteen_records():
    records = [sample_packet(seq=seq) for seq in range(15)]
    assert main.parse_batch(json.dumps(records)) == records

    try:
        main.parse_batch(json.dumps(records + [sample_packet(seq=15)]))
    except ValueError as exc:
        assert "between 1 and 15" in str(exc)
    else:
        raise AssertionError("a batch larger than 15 records must be rejected")


def test_batch_messages_are_stored_as_backfill(monkeypatch):
    records = [sample_packet(seq=seq) for seq in range(3)]
    processed = []

    async def capture(packet, backfill=False):
        processed.append((packet, backfill))

    monkeypatch.setattr(main, "process_packet", capture)
    asyncio.run(
        main.handle_mqtt_message("city/hero-01/batch", json.dumps(records))
    )

    assert processed == [(record, True) for record in records]


def test_mqtt_consumer_reconnects_with_fresh_client_and_isolates_messages(
    monkeypatch,
):
    clients = []
    processed = []
    delays = []

    class FakeClient:
        def __init__(self, client_index):
            self.client_index = client_index
            self.subscriptions = []
            self.message_index = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, _exc_type, _exc, _traceback):
            return False

        async def subscribe(self, topic, qos):
            self.subscriptions.append((topic, qos))

        @property
        def messages(self):
            return self

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self.client_index == 0 and self.message_index == 0:
                self.message_index += 1
                return SimpleNamespace(topic="city/hero-01/data", payload=b"{}")
            if self.client_index == 0:
                raise OSError("broker disconnected")
            raise asyncio.CancelledError

    def create_client(**kwargs):
        client = FakeClient(len(clients))
        clients.append((client, kwargs))
        return client

    async def fail_one_message(_topic, _payload):
        processed.append(True)
        raise ValueError("malformed message")

    async def capture_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(main.aiomqtt, "Client", create_client)
    monkeypatch.setattr(main, "handle_mqtt_message", fail_one_message)
    monkeypatch.setattr(main.asyncio, "sleep", capture_sleep)
    main.app.state.mqtt_connected = False

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(main.run_mqtt_subscriber())

    assert len(clients) == 2
    assert all(
        kwargs["identifier"] == "air-noise-backend"
        and kwargs["clean_session"] is False
        for _, kwargs in clients
    )
    expected_topics = [
        ("city/+/data", 1),
        ("city/+/batch", 1),
        ("city/+/status", 1),
    ]
    assert all(client.subscriptions == expected_topics for client, _ in clients)
    assert processed == [True]
    assert delays == [3]
    assert main.app.state.mqtt_connected is False


def test_mqtt_client_enables_tls_for_secure_port_or_explicit_flag(monkeypatch):
    captured = []
    monkeypatch.setattr(main.aiomqtt, "Client", lambda **kwargs: captured.append(kwargs))
    monkeypatch.setattr(main.ssl, "create_default_context", lambda: "tls-context")
    monkeypatch.setenv("MQTT_TLS", "false")
    monkeypatch.setenv("MQTT_PORT", "8883")

    main._mqtt_client()

    assert captured[-1]["tls_context"] == "tls-context"
    assert captured[-1]["identifier"] == "air-noise-backend"
    assert captured[-1]["clean_session"] is False

    monkeypatch.setenv("MQTT_TLS", "true")
    monkeypatch.setenv("MQTT_PORT", "1883")
    main._mqtt_client()

    assert captured[-1]["tls_context"] == "tls-context"


def test_health_returns_degraded_200_when_mqtt_is_disconnected(monkeypatch):
    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, _exc_type, _exc, _traceback):
            return False

        async def execute(self, _statement):
            return None

    monkeypatch.setattr(main, "SessionLocal", FakeSession)
    monkeypatch.setattr(main.app.state, "mqtt_connected", False)
    monkeypatch.setattr(main.app.state, "last_message_ts", "2026-12-13T09:15:00Z")

    async def request_health():
        import httpx

        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            return await client.get("/api/health")

    response = asyncio.run(request_health())

    assert response.status_code == 200
    assert response.json() == {
        "status": "degraded",
        "db": True,
        "mqtt_connected": False,
        "last_message_ts": "2026-12-13T09:15:00Z",
    }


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
