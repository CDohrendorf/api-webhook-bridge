"""Core API polling, HMAC-SHA256 webhook signing, idempotent delivery, and DLQ replay."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from typing import Any, Callable

import httpx
from pydantic import BaseModel, Field

from .config import BridgeConfig
from .retry import request_with_retry
from .store import DeliveryStore


class SyncMetrics(BaseModel):
    """Structured telemetry returned after every sync or DLQ replay run."""

    fetched: int = 0
    delivered: int = 0
    skipped_duplicates: int = 0
    sent_to_dlq: int = 0
    total_retries: int = 0
    events_log: list[str] = Field(default_factory=list)


def sign_payload(raw_body: bytes, secret: str) -> str:
    """Compute a standard sha256=<hex> HMAC signature for webhook authenticity."""
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_signature(raw_body: bytes, secret: str, signature_header: str) -> bool:
    expected = sign_payload(raw_body, secret)
    return hmac.compare_digest(expected, signature_header)


class WebhookBridge:
    """Fetches paginated events from a REST API and delivers them idempotently to a webhook."""

    def __init__(
        self,
        config: BridgeConfig,
        *,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config
        self.store = DeliveryStore(config.db_path)
        self._owns_client = client is None
        self.client = client or httpx.Client(timeout=config.timeout_seconds)
        self.sleep_fn = sleep_fn

    def close(self) -> None:
        if self._owns_client:
            self.client.close()

    def __enter__(self) -> "WebhookBridge":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _fetch_page(self, page: int) -> dict[str, Any]:
        holder: dict[str, Any] = {}
        page_url = httpx.URL(self.config.source_url).copy_merge_params(
            {"page": str(page), "limit": str(self.config.page_size)}
        )

        def _do_get() -> httpx.Response:
            resp = self.client.get(page_url)
            if 200 <= resp.status_code < 300:
                try:
                    data = resp.json()
                except ValueError as exc:
                    raise RuntimeError(
                        f"Source API returned non-JSON body on page {page} (HTTP {resp.status_code})"
                    ) from exc
                if not isinstance(data, dict):
                    raise RuntimeError(f"Source API returned unexpected JSON root on page {page}")
                holder["data"] = data
            return resp

        outcome = request_with_retry(
            _do_get,
            max_retries=self.config.max_retries,
            base_backoff=self.config.base_backoff_seconds,
            max_backoff=self.config.max_backoff_seconds,
            sleep_fn=self.sleep_fn,
        )
        if not outcome.ok:
            raise RuntimeError(f"Source API failed on page {page}: {outcome.error}")
        return holder["data"]

    def _deliver_event(self, event: dict[str, Any], metrics: SyncMetrics) -> None:
        event_id = str(event["id"])
        event_type = str(event.get("type", "generic.event"))
        body_bytes = json.dumps(event, sort_keys=True, separators=(",", ":")).encode("utf-8")

        headers = {
            "Content-Type": "application/json",
            "X-Idempotency-Key": event_id,
        }
        if self.config.hmac_secret:
            headers["X-Webhook-Signature"] = sign_payload(body_bytes, self.config.hmac_secret)

        outcome = request_with_retry(
            lambda: self.client.post(self.config.webhook_url, content=body_bytes, headers=headers),
            max_retries=self.config.max_retries,
            base_backoff=self.config.base_backoff_seconds,
            max_backoff=self.config.max_backoff_seconds,
            sleep_fn=self.sleep_fn,
        )
        retries_used = outcome.attempts - 1
        metrics.total_retries += retries_used

        if outcome.ok:
            self.store.record_outcome(
                event_id=event_id,
                event_type=event_type,
                payload=event,
                status="DELIVERED",
                attempts=outcome.attempts,
                last_http_status=outcome.status_code,
                last_error=None,
            )
            metrics.delivered += 1
            retry_note = f" (recovered after {retries_used} retry/retries, delays={list(outcome.retry_delays)}s)" if retries_used else ""
            metrics.events_log.append(f"DELIVERED {event_id} [{event_type}] -> HTTP {outcome.status_code}{retry_note}")
        else:
            self.store.record_outcome(
                event_id=event_id,
                event_type=event_type,
                payload=event,
                status="DLQ",
                attempts=outcome.attempts,
                last_http_status=outcome.status_code,
                last_error=outcome.error,
            )
            metrics.sent_to_dlq += 1
            metrics.events_log.append(f"DLQ       {event_id} [{event_type}] -> {outcome.error}")

    def sync_once(self) -> SyncMetrics:
        """Fetch all pages from source API and deliver unseen events idempotently."""
        metrics = SyncMetrics()
        page: int | None = 1

        while page is not None:
            payload = self._fetch_page(page)
            items = payload.get("items", [])
            metrics.fetched += len(items)

            for event in items:
                raw_id = event.get("id") if isinstance(event, dict) else None
                if raw_id is None or not str(raw_id).strip():
                    serialized = json.dumps(event, sort_keys=True, default=str).encode("utf-8")
                    synthetic_id = f"missing-id-{hashlib.sha256(serialized).hexdigest()[:12]}"
                    self.store.record_outcome(
                        event_id=synthetic_id,
                        event_type="invalid.event",
                        payload=event if isinstance(event, dict) else {"raw": event},
                        status="DLQ",
                        attempts=0,
                        last_http_status=None,
                        last_error="Malformed event: missing required 'id' field",
                    )
                    metrics.sent_to_dlq += 1
                    metrics.events_log.append(f"DLQ       {synthetic_id} [invalid.event] -> missing required 'id'")
                    continue

                event_id = str(raw_id).strip()
                if self.store.is_delivered(event_id):
                    metrics.skipped_duplicates += 1
                    metrics.events_log.append(f"SKIPPED   {event_id} (already delivered)")
                    continue
                self._deliver_event(event, metrics)

            page = payload.get("next_page")

        return metrics

    def replay_dlq(self) -> SyncMetrics:
        """Retry DLQ events with a valid event ID; keep malformed entries safely isolated."""
        metrics = SyncMetrics()
        dlq_events = self.store.list_by_status("DLQ")
        metrics.fetched = len(dlq_events)
        for stored in dlq_events:
            payload = stored.payload
            raw_id = payload.get("id") if isinstance(payload, dict) else None
            if raw_id is None or not str(raw_id).strip():
                metrics.sent_to_dlq += 1
                metrics.events_log.append(
                    f"DLQ-KEEP  {stored.event_id} [malformed] -> skipped replay (missing 'id'; fix at source)"
                )
                continue
            self._deliver_event(payload, metrics)
        return metrics
