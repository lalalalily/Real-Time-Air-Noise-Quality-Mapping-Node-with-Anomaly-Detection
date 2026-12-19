"""FastAPI application and MQTT telemetry ingestion."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
import logging
import math
import os
import ssl
from typing import Any

import aiomqtt
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from backend.alerts import (
    SUBSCRIBERS,
    dispatch_telegram_alert,
    sync_subscribers,
)
from backend.db import Event, Reading, SessionLocal, dispose_engine, insert_reading
from backend.detector import (
    initialize_detector,
    last_live_ts,
    process_packet as detect_packet,
    save_detector_baseline,
)


logger = logging.getLogger(__name__)

DEFAULT_FALLBACK_LAT = 40.320071
DEFAULT_FALLBACK_LON = 49.827177
IDLE_AFTER_SECONDS = 10
OFFLINE_AFTER_SECONDS = 30


class ConnectionManager:
    def __init__(self) -> None:
        self.active_connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self.active_connections.discard(websocket)

    async def broadcast(self, packet: dict[str, Any]) -> None:
        message = json.dumps(packet, allow_nan=False)
        for websocket in tuple(self.active_connections):
            try:
                await asyncio.wait_for(
                    websocket.send_text(message),
                    timeout=2.0,
                )
            except (asyncio.TimeoutError, OSError, WebSocketDisconnect, RuntimeError):
                self.disconnect(websocket)
                logger.info("Removed slow or disconnected WebSocket client")


connections = ConnectionManager()
location_sources: dict[str, str] = {}
last_seen_ts: dict[str, datetime] = {}
node_lwt_offline: set[str] = set()

SEVERITY_RANK = {
    "info": 0,
    "low": 1,
    "warning": 2,
    "medium": 2,
    "high": 3,
    "critical": 4,
}


def _reject_json_constant(value: str) -> None:
    raise ValueError("non-finite JSON value {0} is not allowed".format(value))


def _loads_json(payload: bytes | str) -> Any:
    try:
        return json.loads(payload, parse_constant=_reject_json_constant)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError("payload must be valid JSON without non-finite values") from exc


def _parse_utc_timestamp(value: Any) -> datetime:
    if not isinstance(value, str) or not value.endswith(("Z", "+00:00")):
        raise ValueError("ts must be a timezone-aware ISO-8601 UTC timestamp")
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("ts must be a timezone-aware ISO-8601 UTC timestamp") from exc
    if timestamp.tzinfo is None or timestamp.utcoffset() != timedelta(0):
        raise ValueError("ts must be a timezone-aware ISO-8601 UTC timestamp")
    return timestamp.astimezone(timezone.utc)


def _utc_naive(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def parse_batch(payload: bytes | str) -> list[dict[str, Any]]:
    records = _loads_json(payload)
    if not isinstance(records, list) or not 1 <= len(records) <= 15:
        raise ValueError("batch payload must contain between 1 and 15 records")
    if any(not isinstance(record, dict) for record in records):
        raise ValueError("each batch record must be a JSON object")
    return records


def _parse_object(payload: bytes | str) -> dict[str, Any]:
    record = _loads_json(payload)
    if not isinstance(record, dict):
        raise ValueError("payload must be a JSON object")
    return record


def _validate_node(record: dict[str, Any], topic_node: str) -> datetime:
    node_id = record.get("node_id")
    if not isinstance(node_id, str) or not node_id.strip():
        raise ValueError("packet node_id must be a non-empty string")
    if node_id != topic_node:
        raise ValueError("packet node_id must match its MQTT topic")
    return _parse_utc_timestamp(record.get("ts"))


def _has_valid_gps_coordinates(packet: dict[str, Any]) -> bool:
    latitude = packet.get("lat")
    longitude = packet.get("lon")
    if latitude is None or longitude is None:
        return False
    if isinstance(latitude, bool) or isinstance(longitude, bool):
        return False
    try:
        latitude_value = float(latitude)
        longitude_value = float(longitude)
    except (TypeError, ValueError):
        return False
    return (
        math.isfinite(latitude_value)
        and math.isfinite(longitude_value)
        and -90 <= latitude_value <= 90
        and -180 <= longitude_value <= 180
        and (latitude_value != 0 or longitude_value != 0)
    )


def _fallback_coordinates() -> tuple[float, float]:
    try:
        latitude = float(
            os.getenv("DEFAULT_FALLBACK_LAT", str(DEFAULT_FALLBACK_LAT))
        )
        longitude = float(
            os.getenv("DEFAULT_FALLBACK_LON", str(DEFAULT_FALLBACK_LON))
        )
    except ValueError as exc:
        raise ValueError("fallback coordinates must be numeric") from exc
    if (
        not math.isfinite(latitude)
        or not math.isfinite(longitude)
        or not -90 <= latitude <= 90
        or not -180 <= longitude <= 180
        or (latitude == 0 and longitude == 0)
    ):
        raise ValueError("fallback coordinates must be valid non-zero coordinates")
    return latitude, longitude


async def _persist_packet(
    detected: dict[str, Any],
    backfill: bool,
) -> tuple[Event | None, bool]:
    event = None
    event_created = False
    if not backfill and (
        detected["is_fault"] or detected["event_label"] != "Normal"
    ):
        timestamp = _parse_utc_timestamp(detected["ts"])
        timestamp_naive = _utc_naive(timestamp)
        severity = "high" if detected["is_fault"] else "medium"

    async with SessionLocal() as session:
        async with session.begin():
            if not backfill and (
                detected["is_fault"] or detected["event_label"] != "Normal"
            ):
                latest_result = await session.execute(
                    select(Event)
                    .where(Event.node_id == detected["node_id"])
                    .order_by(Event.end_ts.desc(), Event.id.desc())
                    .limit(1)
                )
                latest_event = latest_result.scalar_one_or_none()
                if (
                    latest_event is not None
                    and latest_event.event_label == detected["event_label"]
                    and (timestamp_naive - _utc_naive(latest_event.end_ts)).total_seconds()
                    <= 15
                ):
                    previous_end = _utc_naive(latest_event.end_ts)
                    normal_result = None
                    if timestamp_naive > previous_end:
                        normal_result = await session.execute(
                            select(Reading)
                            .where(
                                Reading.node_id == detected["node_id"],
                                Reading.ts > previous_end,
                                Reading.ts <= timestamp_naive,
                                Reading.event_label == "Normal",
                            )
                            .limit(1)
                        )
                    normal_reading = (
                        normal_result.scalar_one_or_none()
                        if normal_result is not None
                        else None
                    )
                    if normal_reading is None:
                        event = latest_event
                        if timestamp_naive > previous_end:
                            event.end_ts = timestamp_naive
                        previous_rank = SEVERITY_RANK.get(
                            str(event.severity).lower(), -1
                        )
                        new_rank = SEVERITY_RANK.get(severity, -1)
                        if new_rank > previous_rank:
                            event.severity = severity

                if event is None:
                    event = Event(
                        node_id=detected["node_id"],
                        start_ts=timestamp_naive,
                        end_ts=timestamp_naive,
                        lat=detected.get("lat"),
                        lon=detected.get("lon"),
                        triggered_layers=detected["triggered_layers"],
                        event_label=detected["event_label"],
                        severity=severity,
                        sim=detected["sim"],
                    )
                    event_created = True
                    session.add(event)
            await insert_reading(detected, session=session)
    return event, event_created


async def _persist_with_retry(
    detected: dict[str, Any],
    backfill: bool,
) -> tuple[Event | None, bool]:
    delays = (0.2, 0.5)
    for attempt in range(3):
        try:
            return await _persist_packet(detected, backfill)
        except SQLAlchemyError:
            if attempt == 2:
                raise
            logger.warning(
                "Database persistence attempt %s/3 failed; retrying",
                attempt + 1,
                exc_info=True,
            )
            await asyncio.sleep(delays[attempt])
    raise RuntimeError("database persistence retry loop exited unexpectedly")


async def process_packet(packet: dict[str, Any], backfill: bool = False) -> None:
    node_id = packet.get("node_id")
    previous_live_ts = (
        last_live_ts.get(node_id)
        if not backfill and isinstance(node_id, str)
        else None
    )
    detected = detect_packet(packet, backfill=backfill)
    if detected.get("duplicate"):
        return
    detected = dict(detected)
    if _has_valid_gps_coordinates(packet):
        detected["location_source"] = "gps"
    else:
        latitude, longitude = _fallback_coordinates()
        detected["lat"] = latitude
        detected["lon"] = longitude
        detected["location_source"] = "configured_fallback"
        logger.info(
            "Using configured location fallback for node %s "
            "(location_source=%s, lat=%s, lon=%s)",
            node_id,
            detected["location_source"],
            latitude,
            longitude,
        )
    live_timestamp = (
        last_live_ts.get(node_id)
        if not backfill and isinstance(node_id, str)
        else None
    )
    try:
        persisted = await _persist_with_retry(detected, backfill)
        if isinstance(persisted, tuple):
            event, event_created = persisted
        else:
            event, event_created = persisted, persisted is not None
    except SQLAlchemyError:
        if (
            live_timestamp is not None
            and isinstance(node_id, str)
            and last_live_ts.get(node_id) == live_timestamp
        ):
            if previous_live_ts is None:
                last_live_ts.pop(node_id, None)
            else:
                last_live_ts[node_id] = previous_live_ts
        raise

    if not backfill and isinstance(node_id, str):
        location_sources[node_id] = detected["location_source"]

    if event is not None and event_created:
        await dispatch_telegram_alert(
            detected,
            severity=event.severity,
            backfill=backfill,
        )
    if not backfill:
        payload = dict(detected)
        if event is not None:
            payload.update(
                {
                    "event_id": event.id,
                    "start_ts": _utc_naive(event.start_ts)
                    .replace(tzinfo=timezone.utc)
                    .isoformat()
                    .replace("+00:00", "Z"),
                    "end_ts": _utc_naive(event.end_ts)
                    .replace(tzinfo=timezone.utc)
                    .isoformat()
                    .replace("+00:00", "Z"),
                    "severity": event.severity,
                }
            )
        await connections.broadcast(payload)


async def handle_mqtt_message(topic: str, payload: bytes | str) -> None:
    parts = topic.split("/")
    if len(parts) != 3 or parts[0] != "city" or not parts[1]:
        logger.warning("Ignoring unexpected MQTT topic %s", topic)
        return

    topic_node, message_type = parts[1], parts[2]
    if message_type == "status":
        try:
            status = _parse_object(payload)
            _validate_node(status, topic_node)
        except ValueError as exc:
            logger.warning("Ignoring invalid status on %s: %s", topic, exc)
            return
        if status.get("status") == "offline":
            node_lwt_offline.add(topic_node)
            logger.warning("Node %s reported offline", status.get("node_id", topic_node))
        elif status.get("status") == "online":
            node_lwt_offline.discard(topic_node)
        return

    if message_type == "data":
        try:
            packet = _parse_object(payload)
            timestamp = _validate_node(packet, topic_node)
        except ValueError as exc:
            logger.warning("Ignoring invalid telemetry on %s: %s", topic, exc)
            return
        backfill = (
            datetime.now(timezone.utc) - timestamp
        ).total_seconds() > 30
        last_seen_ts[topic_node] = datetime.now(timezone.utc)
        node_lwt_offline.discard(topic_node)
        if backfill:
            logger.warning(
                "Treating stale telemetry from node %s as backfill",
                topic_node,
            )
        await process_packet(packet, backfill=backfill)
        return

    if message_type == "batch":
        try:
            records = parse_batch(payload)
            for record in records:
                _validate_node(record, topic_node)
        except ValueError as exc:
            logger.warning("Ignoring invalid batch on %s: %s", topic, exc)
            return
        for record in records:
            await process_packet(record, backfill=True)
        return

    logger.warning("Ignoring unsupported MQTT topic %s", topic)


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in ("1", "true", "yes", "on"):
        return True
    if normalized in ("0", "false", "no", "off"):
        return False
    raise ValueError("{0} must be a boolean value".format(name))


def _mqtt_client() -> aiomqtt.Client:
    try:
        port = int(os.getenv("MQTT_PORT", "1883"))
    except ValueError as exc:
        raise ValueError("MQTT_PORT must be an integer") from exc
    if not 1 <= port <= 65535:
        raise ValueError("MQTT_PORT must be between 1 and 65535")
    tls_context = (
        ssl.create_default_context()
        if _env_bool("MQTT_TLS") or port == 8883
        else None
    )
    return aiomqtt.Client(
        hostname=os.getenv("MQTT_HOST", "localhost"),
        port=port,
        username=os.getenv("MQTT_USER") or None,
        password=os.getenv("MQTT_PASS") or None,
        identifier="air-noise-backend",
        clean_session=False,
        tls_context=tls_context,
    )


async def run_mqtt_subscriber() -> None:
    while True:
        try:
            async with _mqtt_client() as client:
                await client.subscribe("city/+/data", qos=1)
                await client.subscribe("city/+/batch", qos=1)
                await client.subscribe("city/+/status", qos=1)
                app.state.mqtt_connected = True
                async for message in client.messages:
                    app.state.last_message_ts = (
                        datetime.now(timezone.utc)
                        .isoformat()
                        .replace("+00:00", "Z")
                    )
                    try:
                        await handle_mqtt_message(
                            str(message.topic),
                            message.payload,
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception(
                            "Ignoring failed MQTT message on %s",
                            message.topic,
                        )
        except asyncio.CancelledError:
            app.state.mqtt_connected = False
            logger.info("MQTT subscriber cancelled during shutdown")
            raise
        except (aiomqtt.MqttError, OSError, asyncio.TimeoutError):
            app.state.mqtt_connected = False
            logger.warning(
                "MQTT connection or message stream failed; reconnecting in 3 seconds",
                exc_info=True,
            )
            await asyncio.sleep(3)
        else:
            app.state.mqtt_connected = False
            logger.warning("MQTT message stream ended; reconnecting in 3 seconds")
            await asyncio.sleep(3)


async def poll_telegram_subscribers() -> None:
    while True:
        await asyncio.sleep(10)
        await sync_subscribers(SUBSCRIBERS)


def _subscriber_finished(task: asyncio.Task[None]) -> None:
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logger.error(
            "MQTT subscriber stopped unexpectedly",
            exc_info=(type(error), error, error.__traceback__),
        )


@asynccontextmanager
async def lifespan(_: FastAPI):
    initialize_detector()
    await sync_subscribers(SUBSCRIBERS)
    telegram_poller = asyncio.create_task(
        poll_telegram_subscribers(),
        name="telegram-subscriber-poller",
    )
    subscriber = asyncio.create_task(run_mqtt_subscriber(), name="mqtt-subscriber")
    subscriber.add_done_callback(_subscriber_finished)
    try:
        yield
    finally:
        telegram_poller.cancel()
        subscriber.cancel()
        for task in (telegram_poller, subscriber):
            try:
                await task
            except asyncio.CancelledError:
                pass
        save_detector_baseline()
        await dispose_engine()


app = FastAPI(lifespan=lifespan)
app.state.mqtt_connected = False
app.state.last_message_ts = None


@app.middleware("http")
async def disable_static_asset_caching(request, call_next):
    response = await call_next(request)
    if request.url.path == "/" or request.url.path.lower().endswith(
        (".html", ".js", ".css")
    ):
        response.headers["Cache-Control"] = "no-cache"
    return response


@app.get("/api/health")
async def health() -> dict[str, Any]:
    db_ok = False
    try:
        async with SessionLocal() as session:
            await session.execute(select(1))
        db_ok = True
    except SQLAlchemyError:
        logger.warning("Database health check failed", exc_info=True)
    mqtt_connected = bool(app.state.mqtt_connected)
    return {
        "status": "ok" if db_ok and mqtt_connected else "degraded",
        "db": db_ok,
        "mqtt_connected": mqtt_connected,
        "last_message_ts": app.state.last_message_ts,
    }


@app.get("/api/config")
async def config() -> dict[str, str]:
    return {
        "google_maps_api_key": os.getenv("GOOGLE_MAPS_API_KEY", ""),
        "map_id": os.getenv("GOOGLE_MAPS_MAP_ID", ""),
    }


def _node_statuses(now: datetime | None = None) -> list[dict[str, Any]]:
    reference = now or datetime.now(timezone.utc)
    nodes = []
    for node_id in sorted(set(last_seen_ts) | node_lwt_offline):
        last_seen = last_seen_ts.get(node_id)
        age_seconds = (
            max(0.0, (reference - last_seen).total_seconds())
            if last_seen is not None
            else None
        )
        if (
            node_id in node_lwt_offline
            or age_seconds is None
            or age_seconds > OFFLINE_AFTER_SECONDS
        ):
            status = "offline"
        elif age_seconds > IDLE_AFTER_SECONDS:
            status = "idle"
        else:
            status = "live"
        nodes.append(
            {
                "node_id": node_id,
                "last_seen_ts": (
                    last_seen.isoformat().replace("+00:00", "Z")
                    if last_seen is not None
                    else None
                ),
                "age_s": round(age_seconds, 1) if age_seconds is not None else None,
                "status": status,
            }
        )
    return nodes


@app.get("/api/nodes")
async def nodes() -> dict[str, list[dict[str, Any]]]:
    return {"nodes": _node_statuses()}


@app.get("/api/history")
async def history() -> dict[str, Any]:
    end = datetime.now(timezone.utc)
    start = end - timedelta(hours=24)
    start_utc = start.replace(tzinfo=None)
    end_utc = end.replace(tzinfo=None)
    bucket = func.date_format(
        Reading.ts, "%Y-%m-%dT%H:%i:00Z"
    ).label("ts")
    readings_query = (
        select(
            bucket,
            Reading.node_id,
            func.max(Reading.mode).label("mode"),
            func.avg(Reading.lat).label("lat"),
            func.avg(Reading.lon).label("lon"),
            func.max(Reading.fix).label("fix"),
            func.max(Reading.sim).label("sim"),
            func.max(Reading.is_fault).label("is_fault"),
            func.max(func.nullif(Reading.event_label, "Normal")).label(
                "event_label"
            ),
            func.max(Reading.triggered_layers).label("triggered_layers"),
            func.avg(Reading.gas_ratio).label("gas_ratio"),
            func.avg(Reading.noise_idx).label("noise_idx"),
            func.avg(Reading.noise_peak).label("noise_peak"),
            func.avg(Reading.temp).label("temp"),
            func.avg(Reading.rh).label("rh"),
            func.count().label("sample_count"),
        )
        .where(Reading.ts >= start_utc, Reading.ts < end_utc)
        .group_by(bucket, Reading.node_id)
        .order_by(bucket, Reading.node_id)
    )
    events_query = (
        select(
            Event.id,
            Event.node_id,
            Event.start_ts,
            Event.end_ts,
            Event.lat,
            Event.lon,
            Event.triggered_layers,
            Event.event_label,
            Event.severity,
            Event.sim,
            Reading.gas_ratio,
            Reading.noise_idx,
            Reading.temp,
            Reading.rh,
        )
        .outerjoin(
            Reading,
            (Reading.node_id == Event.node_id)
            & (Reading.ts == Event.start_ts),
        )
        .where(Event.start_ts >= start_utc, Event.start_ts < end_utc)
        .order_by(Event.start_ts.desc())
        .limit(200)
    )
    async with SessionLocal() as session:
        reading_rows = (await session.execute(readings_query)).mappings().all()
        event_rows = (await session.execute(events_query)).mappings().all()

    def utc_iso(value: datetime) -> str:
        return value.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")

    events = [
        {
            **dict(row),
            "start_ts": utc_iso(row["start_ts"]),
            "end_ts": utc_iso(row["end_ts"]),
        }
        for row in event_rows
    ]
    readings = []
    for row in reading_rows:
        reading = dict(row)
        source = location_sources.get(reading["node_id"])
        if source is not None:
            reading["location_source"] = source
        readings.append(reading)
    return {
        "start_ts": start.isoformat().replace("+00:00", "Z"),
        "end_ts": end.isoformat().replace("+00:00", "Z"),
        "bucket_seconds": 60,
        "readings": readings,
        "events": events,
    }


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await connections.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        connections.disconnect(websocket)


app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")
