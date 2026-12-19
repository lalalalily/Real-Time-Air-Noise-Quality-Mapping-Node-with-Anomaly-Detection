import asyncio
import json
from pathlib import Path
import sys

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend import alerts


def sample_packet(**overrides):
    packet = {
        "node_id": "hero-01",
        "ts": "2026-12-13T09:15:00Z",
        "lat": 40.5897,
        "lon": 49.6686,
        "gas_ratio": 0.42,
        "noise_idx": 78.5,
        "temp": 36.2,
        "rh": 61.2,
        "triggered_layers": "L1,L2",
        "event_label": "General multivariate anomaly",
        "sim": False,
    }
    packet.update(overrides)
    return packet


class FakeResponse:
    def __init__(self, body=None, status_code=200):
        self.body = body or {"ok": True, "result": []}
        self.status_code = status_code
        self.request = httpx.Request("POST", "https://api.telegram.org/test")

    def json(self):
        return self.body

    def raise_for_status(self):
        if self.status_code >= 400:
            response = httpx.Response(self.status_code, request=self.request)
            raise httpx.HTTPStatusError(
                "Telegram API error",
                request=self.request,
                response=response,
            )


class FakeClient:
    sent = []
    get_calls = []
    updates = {"ok": True, "result": []}
    post_status_by_chat = {}
    post_error_by_chat = {}

    def __init__(self, timeout):
        self.timeout = timeout

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False

    async def get(self, url, params=None):
        self.get_calls.append((url, params))
        return FakeResponse(body=self.updates)

    async def post(self, url, json):
        chat_id = str(json["chat_id"])
        self.sent.append((url, json))
        error = self.post_error_by_chat.get(chat_id)
        if error is not None:
            raise error
        status = self.post_status_by_chat.get(chat_id, 200)
        return FakeResponse(status_code=status)


def setup_dispatch(monkeypatch, tmp_path):
    FakeClient.sent = []
    FakeClient.get_calls = []
    FakeClient.updates = {"ok": True, "result": []}
    FakeClient.post_status_by_chat = {}
    FakeClient.post_error_by_chat = {}
    alerts._last_alert_at.clear()
    monkeypatch.setattr(alerts.httpx, "AsyncClient", FakeClient)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "test-chat")
    monkeypatch.setattr(alerts.time, "monotonic", lambda: 1000.0)
    return alerts.SubscriberRegistry(tmp_path / "subscribers.json")


def test_message_format_includes_baku_time_metrics_layers_and_map():
    message = alerts.format_alert_message(
        sample_packet(
            node_id='node<&"',
            event_label="Noise <alert> & fumes",
            triggered_layers="L1 & <L2>",
            gas_ratio=0.90,
        ),
        "critical",
    )

    assert "🔴 <b>Noise &lt;alert&gt; &amp; fumes</b> · <code>node&lt;&amp;&quot;</code>" in message
    assert "💨 Air Quality: <b>Good (0.90×)</b>" in message
    assert "🔊 Noise: <b>78.5 dB</b>" in message
    assert "🌡️ Temp: <b>36.2°C</b>  |  💧 Humidity: <b>61%</b>" in message
    metadata = "🕒 13:15:00 · Critical · Layers: L1 &amp; &lt;L2&gt;"
    assert metadata in message
    assert "|" not in message.splitlines()[4]
    assert "Severity:" not in message.splitlines()[4]
    assert (
        '<a href="https://maps.google.com/?q=40.5897,49.6686">'
        "📍 Open in Google Maps</a>"
    ) in message


def test_verbose_event_label_uses_compact_display_title():
    message = alerts.format_alert_message(
        sample_packet(event_label="Combustion / chemical fumes"),
        "high",
    )

    assert "🔴 <b>Smoke / chemical fumes</b> · <code>hero-01</code>" in message
    assert "Combustion / chemical fumes" not in message


def test_empty_layers_are_omitted_and_missing_metrics_are_safe():
    message = alerts.format_alert_message(
        sample_packet(
            triggered_layers="",
            gas_ratio=None,
            noise_idx=None,
            temp=None,
            rh=None,
            lat=None,
            lon=None,
        ),
        "low",
    )

    assert "🟡 <b>General multivariate anomaly</b>" in message
    assert "💨 Air Quality: <b>N/A</b>" in message
    assert "🔊 Noise: <b>N/A</b>" in message
    assert "🌡️ Temp: <b>N/A</b>  |  💧 Humidity: <b>N/A</b>" in message
    assert "🕒 13:15:00 · Low" in message
    assert "Layers:" not in message
    assert "Open in Google Maps" not in message


def test_air_quality_rating_thresholds_and_numeric_indication():
    cases = (
        (0.90, "Good (0.90×)"),
        (0.75, "Moderate (0.75×)"),
        (0.55, "Poor (0.55×)"),
        (0.549, "Hazardous (0.55×)"),
        (None, "N/A"),
    )

    for gas_ratio, expected_rating in cases:
        message = alerts.format_alert_message(
            sample_packet(gas_ratio=gas_ratio),
            "medium",
        )

        assert (
            "💨 Air Quality: <b>{0}</b>".format(expected_rating)
            in message
        )


def test_alert_sim_false_suppresses_simulator_alert(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    monkeypatch.setenv("ALERT_SIM", "false")

    sent = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(sim=True), "medium", registry=registry
        )
    )

    assert sent is False
    assert FakeClient.sent == []


def test_alert_sim_true_allows_simulator_alert(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    monkeypatch.setenv("ALERT_SIM", "true")

    sent = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(sim=True), "medium", registry=registry
        )
    )

    assert sent is True
    assert len(FakeClient.sent) == 1
    payload = FakeClient.sent[0][1]
    assert payload["parse_mode"] == "HTML"
    assert payload["disable_web_page_preview"] is False


def test_backfill_suppresses_alert(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)

    sent = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", backfill=True, registry=registry
        )
    )

    assert sent is False
    assert FakeClient.sent == []


def test_alert_cooldown_deduplicates_for_300_seconds(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    clock = [1000.0]
    monkeypatch.setattr(alerts.time, "monotonic", lambda: clock[0])

    first = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", registry=registry
        )
    )
    clock[0] += 299
    second = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", registry=registry
        )
    )
    clock[0] += 1
    third = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", registry=registry
        )
    )

    assert first is True
    assert second is False
    assert third is True
    assert len(FakeClient.sent) == 2


@pytest.mark.parametrize("previous_alert_at", [None, 700.0])
def test_failed_alert_rolls_back_tentative_cooldown(
    monkeypatch, tmp_path, previous_alert_at
):
    registry = setup_dispatch(monkeypatch, tmp_path)
    key = ("hero-01", "General multivariate anomaly")
    if previous_alert_at is not None:
        alerts._last_alert_at[key] = previous_alert_at
    FakeClient.post_error_by_chat = {
        "test-chat": httpx.ConnectError(
            "network unavailable",
            request=httpx.Request("POST", "https://api.telegram.org/test"),
        )
    }

    failed = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", registry=registry
        )
    )

    assert failed is False
    if previous_alert_at is None:
        assert key not in alerts._last_alert_at
    else:
        assert alerts._last_alert_at[key] == previous_alert_at

    FakeClient.post_error_by_chat = {}
    retried = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", registry=registry
        )
    )

    assert retried is True
    assert alerts._last_alert_at[key] == 1000.0
    assert len(FakeClient.sent) == 2


def test_blank_credentials_are_clean_noop(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "")

    sent = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", registry=registry
        )
    )

    assert sent is False
    assert FakeClient.sent == []


def test_first_sync_harvests_backlog_without_offset(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    FakeClient.updates = {
        "ok": True,
        "result": [
            {
                "update_id": 41,
                "message": {"chat": {"id": 101}, "text": "/start"},
            },
            {
                "update_id": 42,
                "message": {"chat": {"id": 202}, "text": "/start"},
            },
        ],
    }

    asyncio.run(alerts.sync_subscribers(registry))

    assert FakeClient.get_calls[0][1] is None
    assert registry.subscribers == {"101", "202"}
    assert registry.last_update_id == 42
    assert [payload["text"] for _, payload in FakeClient.sent] == [
        alerts.SUBSCRIBED_MESSAGE,
        alerts.SUBSCRIBED_MESSAGE,
    ]
    saved = json.loads(registry.path.read_text(encoding="utf-8"))
    assert saved == {"subscribers": ["101", "202"], "last_update_id": 42}


def test_incremental_sync_uses_last_update_offset(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    FakeClient.updates = {
        "ok": True,
        "result": [
            {"update_id": 10, "message": {"chat": {"id": 111}, "text": "/start"}}
        ],
    }
    asyncio.run(alerts.sync_subscribers(registry))

    FakeClient.updates = {
        "ok": True,
        "result": [
            {"update_id": 17, "message": {"chat": {"id": 222}, "text": "/start"}}
        ],
    }
    asyncio.run(alerts.sync_subscribers(registry))

    assert [params for _, params in FakeClient.get_calls] == [
        None,
        {"offset": 11},
    ]
    assert registry.subscribers == {"111", "222"}
    assert registry.last_update_id == 17


def test_subscriber_sync_logs_http_error_without_traceback(
    monkeypatch, tmp_path, caplog
):
    registry = setup_dispatch(monkeypatch, tmp_path)

    async def fail_get(_self, _url, params=None):
        raise httpx.ConnectError(
            "network unavailable",
            request=httpx.Request("GET", "https://api.telegram.org/test"),
        )

    monkeypatch.setattr(FakeClient, "get", fail_get)

    with caplog.at_level("WARNING", logger="backend.alerts"):
        asyncio.run(alerts.sync_subscribers(registry))

    assert "Telegram subscriber synchronization failed" in caplog.text
    assert "(ConnectError): network unavailable" in caplog.text
    assert all(record.exc_info is None for record in caplog.records)


def test_subscribers_persist_across_registry_instances(monkeypatch, tmp_path):
    setup_dispatch(monkeypatch, tmp_path)
    path = tmp_path / "nested" / "registry.json"

    first = alerts.SubscriberRegistry(path)
    first.add(303)
    first.set_last_update_id(58)
    second = alerts.SubscriberRegistry(path)

    assert second.subscribers == {"303"}
    assert second.last_update_id == 58
    assert path.parent.is_dir()


def test_stop_command_unsubscribes_and_replies(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    registry.add(404)
    FakeClient.updates = {
        "ok": True,
        "result": [
            {"update_id": 12, "message": {"chat": {"id": 404}, "text": "/stop"}}
        ],
    }

    asyncio.run(alerts.sync_subscribers(registry))

    assert registry.subscribers == set()
    assert FakeClient.sent[0][1]["text"] == alerts.UNSUBSCRIBED_MESSAGE


def test_broadcast_removes_blocked_chat_and_continues(monkeypatch, tmp_path):
    registry = setup_dispatch(monkeypatch, tmp_path)
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "")
    for chat_id in (501, 502, 503):
        registry.add(chat_id)
    FakeClient.post_status_by_chat = {"502": 403}

    sent = asyncio.run(
        alerts.dispatch_telegram_alert(
            sample_packet(), "medium", registry=registry
        )
    )

    assert sent is True
    assert [payload["chat_id"] for _, payload in FakeClient.sent] == [
        "501",
        "502",
        "503",
    ]
    assert registry.subscribers == {"501", "503"}
    assert (
        alerts._last_alert_at[
            ("hero-01", "General multivariate anomaly")
        ]
        == 1000.0
    )


def test_environment_chat_ids_are_merged_with_persisted_subscribers(
    monkeypatch, tmp_path
):
    registry = setup_dispatch(monkeypatch, tmp_path)
    registry.add(602)
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "601, 602")

    assert registry.active_chat_ids() == ["601", "602"]
