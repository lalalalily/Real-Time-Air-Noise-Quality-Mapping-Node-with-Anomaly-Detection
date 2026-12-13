"""FastAPI application and MQTT telemetry ingestion."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime
import json
import logging
import os
import ssl
from typing import Any

import aiomqtt
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from backend.db import Event, SessionLocal, dispose_engine, insert_reading
from backend.detector import (
    initialize_detector,
    process_packet as detect_packet,
    save_detector_baseline,
)


logger = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self) -> None:
        self.active_connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self.active_connections.discard(websocket)

    async def broadcast(self, packet: dict[str, Any]) -> None:
        for websocket in tuple(self.active_connections):
            try:
                await websocket.send_json(packet)
            except (WebSocketDisconnect, RuntimeError):
                self.disconnect(websocket)
                logger.info("Removed disconnected WebSocket client")


connections = ConnectionManager()


def parse_batch(payload: bytes | str) -> list[dict[str, Any]]:
    try:
        records = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError("batch payload must be valid JSON") from exc
    if not isinstance(records, list) or not 1 <= len(records) <= 15:
        raise ValueError("batch payload must contain between 1 and 15 records")
    if any(not isinstance(record, dict) for record in records):
        raise ValueError("each batch record must be a JSON object")
    return records


def _parse_object(payload: bytes | str) -> dict[str, Any]:
    try:
        record = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError("payload must be valid JSON") from exc
    if not isinstance(record, dict):
        raise ValueError("payload must be a JSON object")
    return record


def _validate_node(record: dict[str, Any], topic_node: str) -> None:
    if record.get("node_id") != topic_node:
        raise ValueError("packet node_id must match its MQTT topic")


async def process_packet(packet: dict[str, Any], backfill: bool = False) -> None:
    detected = detect_packet(packet, backfill=backfill)
    if detected.get("duplicate"):
        return
    await insert_reading(detected)
    if not backfill and (
        detected["is_fault"] or detected["event_label"] != "Normal"
    ):
        timestamp = datetime.fromisoformat(detected["ts"].replace("Z", "+00:00"))
        event = Event(
            node_id=detected["node_id"],
            start_ts=timestamp.replace(tzinfo=None),
            end_ts=timestamp.replace(tzinfo=None),
            lat=detected.get("lat"),
            lon=detected.get("lon"),
            triggered_layers=detected["triggered_layers"],
            event_label=detected["event_label"],
            severity="high" if detected["is_fault"] else "medium",
            sim=detected["sim"],
        )
        async with SessionLocal() as session:
            async with session.begin():
                session.add(event)
    if not backfill:
        await connections.broadcast(detected)


async def handle_mqtt_message(topic: str, payload: bytes | str) -> None:
    parts = topic.split("/")
    if len(parts) != 3 or parts[0] != "city" or not parts[1]:
        logger.warning("Ignoring unexpected MQTT topic %s", topic)
        return

    topic_node, message_type = parts[1], parts[2]
    if message_type == "status":
        try:
            status = _parse_object(payload)
        except ValueError as exc:
            logger.warning("Ignoring invalid status on %s: %s", topic, exc)
            return
        if status.get("status") == "offline":
            logger.warning("Node %s reported offline", status.get("node_id", topic_node))
        return

    if message_type == "data":
        try:
            packet = _parse_object(payload)
            _validate_node(packet, topic_node)
        except ValueError as exc:
            logger.warning("Ignoring invalid telemetry on %s: %s", topic, exc)
            return
        await process_packet(packet)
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
    tls_context = ssl.create_default_context() if _env_bool("MQTT_TLS") else None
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
    async with _mqtt_client() as client:
        await client.subscribe("city/+/data", qos=1)
        await client.subscribe("city/+/batch", qos=1)
        await client.subscribe("city/+/status", qos=1)
        async for message in client.messages:
            await handle_mqtt_message(str(message.topic), message.payload)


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
    subscriber = asyncio.create_task(run_mqtt_subscriber(), name="mqtt-subscriber")
    subscriber.add_done_callback(_subscriber_finished)
    try:
        yield
    finally:
        subscriber.cancel()
        try:
            await subscriber
        except asyncio.CancelledError:
            pass
        save_detector_baseline()
        await dispose_engine()


app = FastAPI(lifespan=lifespan)


@app.get("/api/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await connections.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        connections.disconnect(websocket)
