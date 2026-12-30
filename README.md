# Resilient API-to-Webhook Sync Bridge (Portfolio Demo)

> **Note:** Self-initiated portfolio demo using a local mock API and simulated flaky webhook endpoints.

A reliable Python integration bridge that polls paginated REST APIs, signs outbound webhooks with **HMAC-SHA256**, handles **429 rate limits (`Retry-After`)** and **5xx/timeout outages** with exponential backoff, prevents duplicate deliveries via **SQLite idempotency**, and captures permanently failed payloads in a replayable **Dead-Letter Queue (DLQ)**.

## Key Reliability Features
- **Pagination + Smart Retries:** Walks multi-page REST APIs (`next_page`) while preserving existing URL query parameters, honors `Retry-After` (numeric seconds or HTTP-date, capped at `max_backoff`), and applies exponential backoff on `5xx`/network timeouts.
- **Fail-Fast on 4xx & Malformed Events:** Permanent client errors (`400`, `401`, `404`, `422`) and events missing an `id` skip retry loops and go straight to the SQLite DLQ with full diagnostics.
- **At-Least-Once Idempotency:** Confirmed `event_id`s are persisted in SQLite (`sync_state.db`) so re-runs skip already-delivered events; outbound requests include `X-Idempotency-Key` so receivers can also deduplicate retry-after-timeout cases.
- **Optional HMAC-SHA256 Signing:** When `WEBHOOK_HMAC_SECRET` (or `--hmac-secret`) is configured, outbound requests include `X-Webhook-Signature: sha256=...`.
- **Replayable DLQ:** Failed payloads with a valid `id` are updated with the latest event data on subsequent syncs and can be replayed via `python -m webhook_bridge replay-dlq --webhook-url <URL>`. Malformed events without an `id` remain safely isolated in the DLQ until fixed at the source and re-synced.

## Quick Start
```bash
pip install -e ".[dev]"
python -m webhook_bridge demo --output sample_output
```

Run automated tests:
```bash
pytest -v
```

## About this project

Personal demo project with fictional sample data, built with AI coding agents.
