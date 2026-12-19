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
    Event,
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
        self.readings = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, _exc_type, _exc, _traceback):
        return False

    def begin(self):
        return self

    def add(self, event):
        if event.id is None:
            event.id = len(self.events) + 1
        self.events.append(event)

    async def execute(self, statement):
        entity = statement.column_descriptions[0].get("entity")
        params = statement.compile().params
        node_id = params.get("node_id_1")
        if entity is Event:
            matching = [
                event for event in self.events if event.node_id == node_id
            ]
            result = max(
                matching,
                key=lambda event: (_utc_naive(event.end_ts), event.id),
                default=None,
            )
        elif entity is Reading:
            start = params.get("ts_1")
            end = params.get("ts_2")
            label = params.get("event_label_1")
            result = next(
                (
                    reading
                    for reading in self.readings
                    if reading.node_id == node_id
                    and reading.event_label == label
                    and start < reading.ts <= end
                ),
                None,
            )
        else:
            raise AssertionError(f"Unexpected query entity: {entity}")
        return RecordingResult(result)


class RecordingResult:
    def __init__(self, value):
        self.value = value

    def scalar_one_or_none(self):
        return self.value


def _utc_naive(value):
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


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

    async def insert_reading(detected, session=None):
        timestamp = datetime.fromisoformat(
            detected["ts"].replace("Z", "+00:00")
        )
        values = dict(detected)
        values["ts"] = _utc_naive(timestamp)
        session.readings.append(
            SimpleNamespace(**values)
        )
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


def test_node_statuses_follow_live_idle_offline_and_lwt_thresholds(monkeypatch):
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(main, "last_seen_ts", {
        "live-node": now - timedelta(seconds=10),
        "idle-node": now - timedelta(seconds=11),
        "threshold-node": now - timedelta(seconds=30),
        "old-node": now - timedelta(seconds=31),
    })
    monkeypatch.setattr(main, "node_lwt_offline", {"lwt-node"})
    nodes = {node["node_id"]: node for node in main._node_statuses(now)}

    assert {node_id: node["status"] for node_id, node in nodes.items()} == {
        "idle-node": "idle",
        "live-node": "live",
        "lwt-node": "offline",
        "old-node": "offline",
        "threshold-node": "idle",
    }
    assert nodes["live-node"]["last_seen_ts"] == "2026-12-19T11:59:50Z"


def test_nodes_endpoint_returns_current_status(monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(main, "last_seen_ts", {"hero-01": now})
    monkeypatch.setattr(main, "node_lwt_offline", set())

    async def request_nodes():
        import httpx

        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            return await client.get("/api/nodes")

    response = asyncio.run(request_nodes())

    assert response.status_code == 200
    assert response.json()["nodes"][0]["node_id"] == "hero-01"
    assert response.json()["nodes"][0]["status"] == "live"


def test_live_mqtt_message_records_last_seen_and_clears_lwt(monkeypatch):
    node_id = "hero-01"
    monkeypatch.setattr(main, "last_seen_ts", {})
    monkeypatch.setattr(main, "node_lwt_offline", {node_id})

    async def accept_packet(_packet, backfill=False):
        assert backfill is False

    monkeypatch.setattr(main, "process_packet", accept_packet)
    packet = sample_packet(
        ts=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    )

    asyncio.run(
        main.handle_mqtt_message(
            "city/hero-01/data",
            json.dumps(packet),
        )
    )

    assert main.last_seen_ts[node_id].tzinfo == timezone.utc
    assert node_id not in main.node_lwt_offline


@pytest.mark.parametrize("location_case", ["missing", "empty", "null", "zero"])
def test_missing_gps_coordinates_use_configured_fallback_without_changing_detector_input(
    monkeypatch, caplog, location_case
):
    reset_detector_state()
    monkeypatch.setattr(main, "location_sources", {})
    monkeypatch.delenv("DEFAULT_FALLBACK_LAT", raising=False)
    monkeypatch.delenv("DEFAULT_FALLBACK_LON", raising=False)
    detector_inputs = []
    persisted = []
    broadcasts = []

    packet = sample_packet(
        ts=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        mode="mobile",
        fix=False,
    )
    if location_case == "missing":
        packet.pop("lat")
        packet.pop("lon")
    elif location_case == "empty":
        packet["lat"] = ""
        packet["lon"] = ""
    elif location_case == "null":
        packet["lat"] = None
        packet["lon"] = None
    else:
        packet["lat"] = 0
        packet["lon"] = 0

    def fake_detect(detected_packet, backfill=False):
        detector_inputs.append(dict(detected_packet))
        return {
            **detected_packet,
            "is_fault": False,
            "triggered_layers": "",
            "event_label": "Normal",
        }

    async def capture_persist(detected, backfill):
        persisted.append(dict(detected))
        return None

    async def capture_broadcast(detected):
        broadcasts.append(dict(detected))

    monkeypatch.setattr(main, "detect_packet", fake_detect)
    monkeypatch.setattr(main, "_persist_packet", capture_persist)
    monkeypatch.setattr(main.connections, "broadcast", capture_broadcast)

    with caplog.at_level("INFO", logger="backend.main"):
        asyncio.run(
            main.handle_mqtt_message(
                "city/hero-01/data",
                json.dumps(packet),
            )
        )

    for detector_packet in detector_inputs:
        assert detector_packet == packet
    assert persisted[0]["lat"] == pytest.approx(40.320071)
    assert persisted[0]["lon"] == pytest.approx(49.827177)
    assert persisted[0]["location_source"] == "configured_fallback"
    assert broadcasts[0]["location_source"] == "configured_fallback"
    assert main.location_sources["hero-01"] == "configured_fallback"
    assert "location_source=configured_fallback" in caplog.text


def test_valid_gps_coordinates_are_preserved_and_tagged(monkeypatch):
    reset_detector_state()
    monkeypatch.setattr(main, "location_sources", {})
    location = (40.123456789, 49.987654321)
    packet = sample_packet(
        ts=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        lat=location[0],
        lon=location[1],
    )
    captured = []

    def fake_detect(detected_packet, backfill=False):
        return {
            **detected_packet,
            "is_fault": False,
            "triggered_layers": "",
            "event_label": "Normal",
        }

    async def capture_persist(detected, backfill):
        captured.append(dict(detected))
        return None

    monkeypatch.setattr(main, "detect_packet", fake_detect)
    monkeypatch.setattr(main, "_persist_packet", capture_persist)

    asyncio.run(main.handle_mqtt_message("city/hero-01/data", json.dumps(packet)))

    assert (captured[0]["lat"], captured[0]["lon"]) == location
    assert captured[0]["location_source"] == "gps"
    assert main.location_sources["hero-01"] == "gps"


def test_fallback_coordinates_reach_the_reading_insert_after_detection(monkeypatch):
    reset_detector_state()
    monkeypatch.setattr(main, "location_sources", {})
    packet = sample_packet(
        ts=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        fix=False,
    )
    packet.pop("lat")
    packet.pop("lon")
    detector_inputs = []
    reading_rows = []
    session = RecordingSession([])

    def fake_detect(detected_packet, backfill=False):
        detector_inputs.append(dict(detected_packet))
        return {
            **detected_packet,
            "is_fault": False,
            "triggered_layers": "",
            "event_label": "Normal",
        }

    async def capture_insert(detected, session=None):
        reading_rows.append(dict(detected))

    async def capture_broadcast(_payload):
        return None

    monkeypatch.setattr(main, "detect_packet", fake_detect)
    monkeypatch.setattr(main, "SessionLocal", lambda: session)
    monkeypatch.setattr(main, "insert_reading", capture_insert)
    monkeypatch.setattr(main.connections, "broadcast", capture_broadcast)

    asyncio.run(main.process_packet(packet))

    assert "lat" not in detector_inputs[0]
    assert "lon" not in detector_inputs[0]
    assert reading_rows[0]["lat"] == pytest.approx(40.320071)
    assert reading_rows[0]["lon"] == pytest.approx(49.827177)
    assert reading_rows[0]["location_source"] == "configured_fallback"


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


@pytest.mark.parametrize(
    ("source", "coordinates"),
    [
        ("configured_fallback", (40.320071, 49.827177)),
        ("gps", (40.123456, 49.987654)),
    ],
)
def test_history_events_include_trigger_metrics_and_cached_location_source(
    monkeypatch, source, coordinates
):
    event_time = datetime(2026, 12, 18, 12, 30)
    event_row = {
        "id": 1,
        "node_id": "hero-01",
        "start_ts": event_time,
        "end_ts": event_time,
        "lat": 40.5897,
        "lon": 49.6686,
        "triggered_layers": "L1",
        "event_label": "Combustion / chemical fumes",
        "severity": "medium",
        "sim": False,
        "gas_ratio": 0.42,
        "noise_idx": 78.5,
        "temp": 36.2,
        "rh": 61.2,
    }
    reading_row = {
        "node_id": "hero-01",
        "lat": coordinates[0],
        "lon": coordinates[1],
        "fix": 0,
    }
    monkeypatch.setattr(
        main, "location_sources", {"hero-01": source}
    )
    statements = []

    class FakeResult:
        def __init__(self, rows):
            self.rows = rows

        def mappings(self):
            return self

        def all(self):
            return self.rows

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, _exc_type, _exc, _traceback):
            return False

        async def execute(self, statement):
            statements.append(statement)
            return FakeResult(
                [reading_row] if len(statements) == 1 else [event_row]
            )

    monkeypatch.setattr(main, "SessionLocal", FakeSession)

    async def request_history():
        import httpx

        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            return await client.get("/api/history")

    response = asyncio.run(request_history())

    assert response.status_code == 200
    event = response.json()["events"][0]
    assert {
        field: event[field]
        for field in ("gas_ratio", "noise_idx", "temp", "rh")
    } == {
        "gas_ratio": 0.42,
        "noise_idx": 78.5,
        "temp": 36.2,
        "rh": 61.2,
    }
    reading = response.json()["readings"][0]
    assert reading["location_source"] == source
    assert (reading["lat"], reading["lon"]) == coordinates
    assert "LEFT OUTER JOIN readings" in str(
        statements[1].compile(dialect=mysql.dialect())
    )


def _event_packet(node_id, timestamp, seq, **overrides):
    packet = sample_packet(
        node_id=node_id,
        ts=timestamp.isoformat().replace("+00:00", "Z"),
        seq=seq,
        mode="stationary",
        gas_ratio=0.42 + seq / 100,
        gas_raw=round((0.42 + seq / 100) * 4095),
        event_label=overrides.pop("event_label", "Combustion / chemical fumes"),
        forced_fault=overrides.pop("forced_fault", False),
        **overrides,
    )
    return packet


def _install_forced_event_detector(monkeypatch):
    def fake_detect(packet, backfill=False):
        return {
            **packet,
            "is_fault": packet.pop("forced_fault", False),
            "triggered_layers": "L1",
            "event_label": packet.get("event_label", "Normal"),
        }

    monkeypatch.setattr(main, "detect_packet", fake_detect)


def test_consecutive_anomaly_ticks_merge_preserve_onset_and_alert_once(monkeypatch):
    reset_detector_state()
    monkeypatch.setattr(main, "location_sources", {})
    events, alerts, broadcasts = _patch_packet_side_effects(monkeypatch)
    _install_forced_event_detector(monkeypatch)
    start = datetime.now(timezone.utc).replace(microsecond=0)

    for seq, (seconds, fault) in enumerate(
        ((0, False), (5, True), (10, False))
    ):
        asyncio.run(
            main.process_packet(
                _event_packet(
                    "episode-node",
                    start + timedelta(seconds=seconds),
                    seq,
                    forced_fault=fault,
                )
            )
        )

    assert len(events) == 1
    event = events[0]
    assert event.start_ts == _utc_naive(start)
    assert event.end_ts == _utc_naive(start + timedelta(seconds=10))
    assert event.severity == "high"
    assert len(alerts) == 1
    assert len(broadcasts) == 3
    assert [
        (
            packet["event_id"],
            packet["start_ts"],
            packet["end_ts"],
            packet["severity"],
        )
        for packet in broadcasts
    ] == [
        (
            event.id,
            start.isoformat().replace("+00:00", "Z"),
            (start + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z"),
            severity,
        )
        for seconds, severity in ((0, "medium"), (5, "high"), (10, "high"))
    ]

    class FakeResult:
        def __init__(self, rows):
            self.rows = rows

        def mappings(self):
            return self

        def all(self):
            return self.rows

    class HistorySession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, _exc_type, _exc, _traceback):
            return False

        async def execute(self, statement):
            if statement.column_descriptions[0].get("entity") is None:
                return FakeResult([])
            onset = next(
                reading
                for reading in recording_session.readings
                if reading.node_id == event.node_id
                and reading.ts == event.start_ts
            )
            row = {
                "id": event.id,
                "node_id": event.node_id,
                "start_ts": event.start_ts,
                "end_ts": event.end_ts,
                "lat": event.lat,
                "lon": event.lon,
                "triggered_layers": event.triggered_layers,
                "event_label": event.event_label,
                "severity": event.severity,
                "sim": event.sim,
                "gas_ratio": onset.gas_ratio,
                "noise_idx": onset.noise_idx,
                "temp": onset.temp,
                "rh": onset.rh,
            }
            return FakeResult([row])

    recording_session = main.SessionLocal()
    monkeypatch.setattr(main, "SessionLocal", HistorySession)
    history = asyncio.run(main.history())
    history_event = history["events"][0]
    assert history_event["start_ts"] == start.isoformat().replace("+00:00", "Z")
    assert history_event["end_ts"] == (
        start + timedelta(seconds=10)
    ).isoformat().replace("+00:00", "Z")
    assert history_event["gas_ratio"] == pytest.approx(0.42)
    assert history_event["noise_idx"] == pytest.approx(38.4)
    assert history_event["temp"] == pytest.approx(18.4)
    assert history_event["rh"] == pytest.approx(61.2)


@pytest.mark.parametrize(
    "ticks",
    [
        ((0, "Combustion / chemical fumes"), (5, "Heavy traffic")),
        (
            (0, "Combustion / chemical fumes"),
            (5, "Normal"),
            (10, "Combustion / chemical fumes"),
        ),
        ((0, "Combustion / chemical fumes"), (16, "Combustion / chemical fumes")),
    ],
    ids=("label-change", "normal-between", "gap-over-15-seconds"),
)
def test_event_episode_break_conditions_create_new_rows(monkeypatch, ticks):
    reset_detector_state()
    monkeypatch.setattr(main, "location_sources", {})
    events, _alerts, _broadcasts = _patch_packet_side_effects(monkeypatch)
    _install_forced_event_detector(monkeypatch)
    start = datetime.now(timezone.utc).replace(microsecond=0)
    node_id = "break-node"

    for seq, (seconds, label) in enumerate(ticks):
        asyncio.run(
            main.process_packet(
                _event_packet(
                    node_id,
                    start + timedelta(seconds=seconds),
                    seq,
                    event_label=label,
                )
            )
        )

    assert len(events) == 2
    assert events[0].start_ts != events[1].start_ts


def test_out_of_order_and_duplicate_event_ticks_keep_one_row_and_latest_end(monkeypatch):
    reset_detector_state()
    monkeypatch.setattr(main, "location_sources", {})
    events, _alerts, _broadcasts = _patch_packet_side_effects(monkeypatch)
    _install_forced_event_detector(monkeypatch)
    start = datetime.now(timezone.utc).replace(microsecond=0)

    for seq, seconds in enumerate((0, 10, 5, 10)):
        asyncio.run(
            main.process_packet(
                _event_packet(
                    "ordered-node",
                    start + timedelta(seconds=seconds),
                    seq,
                )
            )
        )

    assert len(events) == 1
    assert events[0].end_ts == _utc_naive(start + timedelta(seconds=10))


@pytest.mark.parametrize("path", ["/", "/app.js"])
def test_static_html_and_javascript_are_served_without_cache(path):
    async def request_asset():
        import httpx

        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            return await client.get(path)

    response = asyncio.run(request_asset())
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-cache"
    if path == "/":
        assert "/app.js?v=20261219.38" in response.text
        assert "/styles.css?v=20261219.31" in response.text
    else:
        assert "40.3765" in response.text
        assert "40.5897" not in response.text
        assert "49.6686" not in response.text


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
