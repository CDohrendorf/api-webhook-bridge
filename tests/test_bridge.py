"""Automated pytest suite for the resilient API-to-Webhook sync bridge."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from webhook_bridge.cli import main as cli_main
from webhook_bridge.client import WebhookBridge, sign_payload, verify_signature
from webhook_bridge.config import BridgeConfig
from webhook_bridge.retry import compute_delay


def test_hmac_signature_sign_and_verify() -> None:
    body = b'{"amount":249,"id":"evt_1"}'
    sig = sign_payload(body, "top-secret")
    assert sig.startswith("sha256=")
    assert verify_signature(body, "top-secret", sig) is True
    assert verify_signature(body, "wrong-secret", sig) is False
    assert verify_signature(b'{"tampered":true}', "top-secret", sig) is False


def test_compute_delay_respects_retry_after_and_caps_backoff() -> None:
    assert compute_delay(attempt=0, base_backoff=0.5, max_backoff=10.0, retry_after_header="3") == 3.0
    assert compute_delay(attempt=0, base_backoff=0.5, max_backoff=10.0, retry_after_header="99") == 10.0
    assert compute_delay(attempt=2, base_backoff=0.5, max_backoff=10.0) == 2.0
    now = datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc)
    http_date = "Mon, 28 Dec 2026 12:00:04 GMT"
    assert compute_delay(attempt=0, base_backoff=0.5, max_backoff=10.0, retry_after_header=http_date, now_utc=now) == 4.0


def test_429_retry_after_and_503_exponential_backoff_recover(tmp_path: Path) -> None:
    webhook_calls: dict[str, int] = {}
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events":
            page = int(request.url.params.get("page", "1"))
            if page == 1:
                return httpx.Response(
                    200,
                    json={
                        "items": [
                            {"id": "evt_rate_limited", "type": "order.paid"},
                            {"id": "evt_server_flaky", "type": "order.paid"},
                        ],
                        "next_page": None,
                    },
                )
        if request.url.path == "/hook":
            key = request.headers["X-Idempotency-Key"]
            webhook_calls[key] = webhook_calls.get(key, 0) + 1
            if key == "evt_rate_limited" and webhook_calls[key] == 1:
                return httpx.Response(429, headers={"Retry-After": "1.5"}, text="slow down")
            if key == "evt_server_flaky" and webhook_calls[key] <= 2:
                return httpx.Response(503, text="temporary outage")
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
        hmac_secret="key123",
        max_retries=3,
        base_backoff_seconds=0.5,
        max_backoff_seconds=5.0,
    )
    with httpx.Client(transport=transport) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=sleeps.append)
        metrics = bridge.sync_once()

    assert metrics.fetched == 2
    assert metrics.delivered == 2
    assert metrics.sent_to_dlq == 0
    assert metrics.total_retries == 3  # 1 for 429 + 2 for 503
    assert sleeps == [1.5, 0.5, 1.0]


def test_400_fails_fast_to_dlq_without_retrying(tmp_path: Path) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path == "/events":
            return httpx.Response(200, json={"items": [{"id": "evt_bad", "type": "bad"}], "next_page": None})
        calls += 1
        return httpx.Response(400, text="invalid payload schema")

    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
        max_retries=3,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=sleeps.append)
        metrics = bridge.sync_once()

    assert calls == 1  # Zero retries on 400
    assert sleeps == []
    assert metrics.sent_to_dlq == 1
    assert len(bridge.store.list_by_status("DLQ")) == 1


def test_network_timeout_retries_and_recovers(tmp_path: Path) -> None:
    hook_attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal hook_attempts
        if request.url.path == "/events":
            return httpx.Response(200, json={"items": [{"id": "evt_timeout", "type": "sync"}], "next_page": None})
        hook_attempts += 1
        if hook_attempts == 1:
            raise httpx.ReadTimeout("timed out")
        return httpx.Response(202)

    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
        max_retries=2,
        base_backoff_seconds=0.2,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=sleeps.append)
        metrics = bridge.sync_once()

    assert metrics.delivered == 1
    assert metrics.total_retries == 1
    assert sleeps == [0.2]


def test_idempotency_prevents_duplicate_delivery_across_runs(tmp_path: Path) -> None:
    delivered_ids: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events":
            page = int(request.url.params.get("page", "1"))
            if page == 1:
                return httpx.Response(200, json={"items": [{"id": "evt_a", "type": "a"}], "next_page": 2})
            return httpx.Response(200, json={"items": [{"id": "evt_b", "type": "b"}], "next_page": None})
        delivered_ids.append(request.headers["X-Idempotency-Key"])
        return httpx.Response(200)

    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=lambda _: None)
        first = bridge.sync_once()
        second = bridge.sync_once()

    assert first.delivered == 2
    assert second.delivered == 0
    assert second.skipped_duplicates == 2
    assert delivered_ids == ["evt_a", "evt_b"]


def test_dlq_replay_delivers_after_downstream_fix(tmp_path: Path) -> None:
    downstream_fixed = False

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events":
            return httpx.Response(200, json={"items": [{"id": "evt_dlq_1", "type": "order"}], "next_page": None})
        if not downstream_fixed:
            return httpx.Response(500, text="db down")
        return httpx.Response(200)

    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
        max_retries=1,
        base_backoff_seconds=0.01,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=lambda _: None)
        first = bridge.sync_once()
        assert first.sent_to_dlq == 1
        assert len(bridge.store.list_by_status("DLQ")) == 1

        downstream_fixed = True
        replayed = bridge.replay_dlq()
        assert replayed.delivered == 1
        assert len(bridge.store.list_by_status("DLQ")) == 0
        assert len(bridge.store.list_by_status("DELIVERED")) == 1


def test_source_query_params_preserved_and_missing_id_quarantined(tmp_path: Path) -> None:
    seen_queries: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events":
            seen_queries.append(dict(request.url.params))
            return httpx.Response(
                200,
                json={
                    "items": [
                        {"type": "missing.id.payload", "amount": 10},
                        {"id": "evt_ok", "type": "order.paid"},
                    ],
                    "next_page": None,
                },
            )
        return httpx.Response(200)

    cfg = BridgeConfig(
        source_url="https://api.example.test/events?status=paid",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=lambda _: None)
        metrics = bridge.sync_once()

    assert seen_queries == [{"status": "paid", "page": "1", "limit": "50"}]
    assert metrics.delivered == 1
    assert metrics.sent_to_dlq == 1


def test_non_json_source_response_raises_clear_runtime_error(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html>Proxy Maintenance</html>")

    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=lambda _: None)
        with pytest.raises(RuntimeError, match="non-JSON"):
            bridge.sync_once()


def test_dlq_updates_payload_before_replay(tmp_path: Path) -> None:
    version = 1
    received_payloads: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events":
            return httpx.Response(
                200,
                json={"items": [{"id": "evt_upd", "type": "order.paid", "version": version}], "next_page": None},
            )
        body = json.loads(request.content.decode("utf-8"))
        received_payloads.append(body)
        if version < 3:
            return httpx.Response(400, text="still failing")
        return httpx.Response(200)

    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=lambda _: None)
        bridge.sync_once()  # stores version=1 in DLQ
        version = 2
        bridge.sync_once()  # updates DLQ payload to version=2
        version = 3
        replayed = bridge.replay_dlq()

    assert replayed.delivered == 1
    assert received_payloads[-1]["version"] == 2


def test_replay_dlq_skips_malformed_and_delivers_valid(tmp_path: Path) -> None:
    downstream_fixed = False

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {"type": "missing.id"},
                        {"id": "evt_recoverable", "type": "order.paid"},
                    ],
                    "next_page": None,
                },
            )
        if not downstream_fixed:
            return httpx.Response(503, text="outage")
        return httpx.Response(200)

    cfg = BridgeConfig(
        source_url="https://api.example.test/events",
        webhook_url="https://hooks.example.test/hook",
        db_path=tmp_path / "state.db",
        max_retries=0,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        bridge = WebhookBridge(cfg, client=client, sleep_fn=lambda _: None)
        first = bridge.sync_once()
        assert first.sent_to_dlq == 2

        downstream_fixed = True
        replayed = bridge.replay_dlq()
        assert replayed.delivered == 1
        assert replayed.sent_to_dlq == 1
        assert len(bridge.store.list_by_status("DELIVERED")) == 1
        assert len(bridge.store.list_by_status("DLQ")) == 1


def test_cli_self_contained_demo_end_to_end(tmp_path: Path) -> None:
    out = tmp_path / "demo_out"
    code = cli_main(["demo", "--output", str(out)])
    assert code == 0
    summary = json.loads((out / "sync_summary.json").read_text(encoding="utf-8"))
    assert summary["run_1_initial_sync"]["delivered"] == 4
    assert summary["run_1_initial_sync"]["sent_to_dlq"] == 1
    assert summary["run_1_initial_sync"]["total_retries"] == 3
    assert summary["run_2_idempotency_check"]["skipped_duplicates"] == 4
    assert (out / "deliveries_report.csv").exists()
