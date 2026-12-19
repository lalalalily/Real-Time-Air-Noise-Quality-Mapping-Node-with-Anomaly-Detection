"""Telegram alert dispatch and persistent subscriber management."""

import json
import logging
import os
import time
from datetime import datetime, timezone
from html import escape
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from dotenv import load_dotenv


logger = logging.getLogger(__name__)
REPO_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(REPO_ROOT / ".env")

ALERT_COOLDOWN_SECONDS = 300
BAKU_TIMEZONE = ZoneInfo("Asia/Baku")
SUBSCRIBED_MESSAGE = (
    "Subscribed to Air & Noise Quality Monitor alerts. Send /stop to unsubscribe."
)
UNSUBSCRIBED_MESSAGE = (
    "Unsubscribed from alerts. Send /start anytime to re-enable."
)
_last_alert_at: dict[tuple[str, str], float] = {}
DISPLAY_EVENT_LABELS = {
    "Combustion / chemical fumes": "Smoke / chemical fumes",
}


def _enabled(value: str | None) -> bool:
    return (value or "").strip().lower() in ("1", "true", "yes", "on")


def _chat_id(value: Any) -> str:
    return str(value).strip()


class SubscriberRegistry:
    """Persistent Telegram subscribers and the last Telegram update processed."""

    def __init__(self, path: str | Path | None = None) -> None:
        configured_path = path or os.getenv("TELEGRAM_SUBSCRIBERS_PATH")
        self.path = Path(configured_path) if configured_path else (
            REPO_ROOT / "data" / "telegram_subscribers.json"
        )
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.subscribers: set[str] = set()
        self.last_update_id: int | None = None
        self._load()

    def _load(self) -> None:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Unable to read Telegram subscriber registry %s: %s", self.path, exc)
            return
        if not isinstance(data, dict):
            logger.warning("Ignoring invalid Telegram subscriber registry %s", self.path)
            return

        subscribers = data.get("subscribers", [])
        if isinstance(subscribers, list):
            self.subscribers = {
                _chat_id(chat_id) for chat_id in subscribers if _chat_id(chat_id)
            }
        else:
            logger.warning("Ignoring invalid subscribers in %s", self.path)
        last_update_id = data.get("last_update_id")
        if isinstance(last_update_id, int) and not isinstance(last_update_id, bool):
            self.last_update_id = last_update_id
        elif last_update_id is not None:
            logger.warning("Ignoring invalid last_update_id in %s", self.path)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = self.path.with_name(self.path.name + ".tmp")
        temporary_path.write_text(
            json.dumps(
                {
                    "subscribers": sorted(self.subscribers),
                    "last_update_id": self.last_update_id,
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        temporary_path.replace(self.path)

    def add(self, chat_id: Any) -> None:
        normalized = _chat_id(chat_id)
        if normalized and normalized not in self.subscribers:
            self.subscribers.add(normalized)
            self.save()

    def remove(self, chat_id: Any) -> None:
        normalized = _chat_id(chat_id)
        if normalized in self.subscribers:
            self.subscribers.remove(normalized)
            self.save()

    def set_last_update_id(self, update_id: int) -> None:
        if self.last_update_id != update_id:
            self.last_update_id = update_id
            self.save()

    def active_chat_ids(self) -> list[str]:
        configured = os.getenv("TELEGRAM_CHAT_ID", "")
        configured_ids = {
            _chat_id(chat_id)
            for chat_id in configured.split(",")
            if _chat_id(chat_id)
        }
        return sorted(self.subscribers | configured_ids)


SUBSCRIBERS = SubscriberRegistry()


def format_alert_message(packet: dict[str, Any], severity: str) -> str:
    timestamp = datetime.fromisoformat(str(packet["ts"]).replace("Z", "+00:00"))
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    baku_time = timestamp.astimezone(BAKU_TIMEZONE)

    severity_text = str(severity)
    severity_lower = severity_text.lower()
    event_label = str(packet.get("event_label", "Unknown"))
    display_title = DISPLAY_EVENT_LABELS.get(event_label, event_label)
    badge = {
        "high": "🔴",
        "critical": "🔴",
        "medium": "🟠",
        "warning": "🟠",
        "low": "🟡",
        "info": "🟡",
    }.get(severity_lower, "⚪")

    def metric(name: str, precision: str, unit: str) -> str:
        value = packet.get(name)
        if value is None:
            return "N/A"
        return format(value, precision) + unit

    gas_ratio = packet.get("gas_ratio")
    if gas_ratio is None:
        air_quality = "N/A"
    else:
        if gas_ratio >= 0.90:
            rating = "Good"
        elif gas_ratio >= 0.75:
            rating = "Moderate"
        elif gas_ratio >= 0.55:
            rating = "Poor"
        else:
            rating = "Hazardous"
        air_quality = "{0} ({1:.2f}×)".format(rating, gas_ratio)

    lines = [
        "{0} <b>{1}</b> · <code>{2}</code>".format(
            badge,
            escape(display_title),
            escape(str(packet.get("node_id", "unknown"))),
        ),
        "💨 Air Quality: <b>{0}</b>".format(air_quality),
        "🔊 Noise: <b>{0}</b>".format(metric("noise_idx", ".1f", " dB")),
        "🌡️ Temp: <b>{0}</b>  |  💧 Humidity: <b>{1}</b>".format(
            metric("temp", ".1f", "°C"),
            metric("rh", ".0f", "%"),
        ),
    ]
    footer = "🕒 {0} · {1}".format(
        baku_time.strftime("%H:%M:%S"),
        escape(severity_text.capitalize()),
    )
    layers = packet.get("triggered_layers")
    if layers is not None and str(layers).strip():
        footer += " · Layers: {0}".format(escape(str(layers).strip()))
    lines.append(footer)

    lat, lon = packet.get("lat"), packet.get("lon")
    if lat is not None and lon is not None:
        map_url = "https://maps.google.com/?q={0},{1}".format(
            escape(str(lat), quote=True),
            escape(str(lon), quote=True),
        )
        lines.append(
            '<a href="{0}">📍 Open in Google Maps</a>'.format(map_url)
        )
    return "\n".join(lines)


async def _send_message(
    client: httpx.AsyncClient,
    token: str,
    chat_id: str,
    text: str,
) -> httpx.Response:
    response = await client.post(
        "https://api.telegram.org/bot{0}/sendMessage".format(token),
        json={
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": False,
        },
    )
    response.raise_for_status()
    return response


async def sync_subscribers(
    registry: SubscriberRegistry | None = None,
) -> None:
    registry = registry or SUBSCRIBERS
    token = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
    if not token:
        logger.info("Skipping Telegram subscriber sync because bot token is not configured")
        return

    url = "https://api.telegram.org/bot{0}/getUpdates".format(token)
    params = (
        {"offset": registry.last_update_id + 1}
        if registry.last_update_id is not None
        else None
    )
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = (
                await client.get(url, params=params)
                if params is not None
                else await client.get(url)
            )
            response.raise_for_status()
            body = response.json()
    except httpx.HTTPError as exc:
        logger.warning(
            "Telegram subscriber synchronization failed (%s): %s",
            type(exc).__name__,
            exc,
        )
        return
    except ValueError:
        logger.exception("Telegram returned invalid JSON during subscriber sync")
        return

    if not isinstance(body, dict) or body.get("ok") is False:
        logger.error("Telegram returned an invalid getUpdates response")
        return
    updates = body.get("result")
    if not isinstance(updates, list):
        logger.error("Telegram getUpdates response is missing its result list")
        return

    highest_update_id = registry.last_update_id
    async with httpx.AsyncClient(timeout=10.0) as client:
        for update in updates:
            if not isinstance(update, dict):
                continue
            update_id = update.get("update_id")
            if isinstance(update_id, int) and not isinstance(update_id, bool):
                highest_update_id = (
                    update_id if highest_update_id is None
                    else max(highest_update_id, update_id)
                )
            await _process_update(client, token, registry, update)
    if highest_update_id is not None:
        registry.set_last_update_id(highest_update_id)


async def _process_update(
    client: httpx.AsyncClient,
    token: str,
    registry: SubscriberRegistry,
    update: dict[str, Any],
) -> None:
    message = update.get("message")
    if isinstance(message, dict):
        chat = message.get("chat")
        if isinstance(chat, dict) and chat.get("id") is not None:
            sender = message.get("from")
            is_bot_message = isinstance(sender, dict) and sender.get("is_bot") is True
            if not is_bot_message:
                chat_id = _chat_id(chat["id"])
                text = message.get("text", "")
                command = text.strip().split(maxsplit=1)[0].split("@", 1)[0].lower() if isinstance(text, str) and text.strip() else ""
                if command == "/stop":
                    registry.remove(chat_id)
                    reply = UNSUBSCRIBED_MESSAGE
                elif command == "/start" or chat_id not in registry.subscribers:
                    registry.add(chat_id)
                    reply = SUBSCRIBED_MESSAGE
                else:
                    reply = None
                if reply is not None:
                    try:
                        await _send_message(client, token, chat_id, reply)
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code == 403:
                            registry.remove(chat_id)
                        logger.warning("Telegram subscription reply failed for chat %s: %s", chat_id, exc)
                    except httpx.HTTPError as exc:
                        logger.warning(
                            "Telegram subscription reply failed for chat %s (%s): %s",
                            chat_id,
                            type(exc).__name__,
                            exc,
                        )

    membership = update.get("my_chat_member")
    if isinstance(membership, dict):
        chat = membership.get("chat")
        new_member = membership.get("new_chat_member")
        if isinstance(chat, dict) and chat.get("id") is not None and isinstance(new_member, dict):
            status = new_member.get("status")
            chat_id = _chat_id(chat["id"])
            if status in ("member", "administrator", "creator"):
                registry.add(chat_id)
            elif status in ("left", "kicked"):
                registry.remove(chat_id)


async def dispatch_telegram_alert(
    packet: dict[str, Any],
    severity: str,
    backfill: bool = False,
    registry: SubscriberRegistry | None = None,
) -> bool:
    if backfill:
        logger.info("Skipping Telegram alert for backfill packet")
        return False
    if packet.get("sim") and not _enabled(os.getenv("ALERT_SIM", "false")):
        logger.info("Skipping Telegram alert for simulated node %s", packet.get("node_id"))
        return False

    token = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
    if not token:
        logger.info("Skipping Telegram alert because the bot token is not configured")
        return False

    registry = registry or SUBSCRIBERS
    chat_ids = registry.active_chat_ids()
    if not chat_ids:
        logger.info("Skipping Telegram alert because there are no subscribers")
        return False

    key = (str(packet.get("node_id", "")), str(packet.get("event_label", "")))
    now = time.monotonic()
    last_sent = _last_alert_at.get(key)
    if last_sent is not None and now - last_sent < ALERT_COOLDOWN_SECONDS:
        logger.info("Skipping duplicate alert for node %s event %s", *key)
        return False

    message = format_alert_message(packet, severity)
    previous_alert_at = last_sent
    _last_alert_at[key] = now
    sent = 0
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            for chat_id in chat_ids:
                try:
                    await _send_message(client, token, chat_id, message)
                    sent += 1
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code == 403:
                        registry.remove(chat_id)
                    logger.warning("Telegram alert failed for chat %s: %s", chat_id, exc)
                except httpx.HTTPError:
                    logger.exception("Telegram alert failed for chat %s", chat_id)
    finally:
        if sent == 0 and _last_alert_at.get(key) == now:
            if previous_alert_at is None:
                _last_alert_at.pop(key, None)
            else:
                _last_alert_at[key] = previous_alert_at
    if sent:
        logger.info("Sent Telegram alert for node %s to active subscribers", key[0])
    return sent > 0
