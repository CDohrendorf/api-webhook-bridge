"""HTTP retry policy supporting Retry-After (429), 5xx backoff, and fast-fail on 4xx."""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Callable

import httpx

RETRYABLE_STATUS_CODES = {408, 429, 500, 502, 503, 504}


@dataclass(frozen=True)
class DeliveryAttemptResult:
    ok: bool
    attempts: int
    status_code: int | None
    error: str | None
    retry_delays: tuple[float, ...]


def compute_delay(
    *,
    attempt: int,
    base_backoff: float,
    max_backoff: float,
    retry_after_header: str | None = None,
    now_utc: datetime | None = None,
) -> float:
    """Honor Retry-After (seconds or HTTP-date, capped at max_backoff), else exponential backoff."""
    if retry_after_header:
        raw = retry_after_header.strip()
        try:
            parsed = float(raw)
            if parsed >= 0:
                return min(parsed, max_backoff)
        except ValueError:
            try:
                target_dt = parsedate_to_datetime(raw)
                if target_dt.tzinfo is None:
                    target_dt = target_dt.replace(tzinfo=timezone.utc)
                ref = now_utc or datetime.now(timezone.utc)
                delta = (target_dt - ref).total_seconds()
                if delta >= 0:
                    return min(delta, max_backoff)
                return 0.0
            except (TypeError, ValueError):
                pass
    return min(base_backoff * (2 ** attempt), max_backoff)


def request_with_retry(
    send_fn: Callable[[], httpx.Response],
    *,
    max_retries: int,
    base_backoff: float,
    max_backoff: float,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> DeliveryAttemptResult:
    """Execute an HTTP call with deterministic retries for transient failures only."""
    delays: list[float] = []
    last_status: int | None = None
    last_error: str | None = None

    for attempt in range(max_retries + 1):
        try:
            response = send_fn()
            last_status = response.status_code

            if 200 <= response.status_code < 300:
                return DeliveryAttemptResult(
                    ok=True,
                    attempts=attempt + 1,
                    status_code=response.status_code,
                    error=None,
                    retry_delays=tuple(delays),
                )

            last_error = f"HTTP {response.status_code}: {response.text[:160].strip()}"

            # Non-retryable 4xx errors fail immediately (e.g., 400, 401, 403, 404, 422).
            if response.status_code not in RETRYABLE_STATUS_CODES:
                return DeliveryAttemptResult(
                    ok=False,
                    attempts=attempt + 1,
                    status_code=response.status_code,
                    error=last_error,
                    retry_delays=tuple(delays),
                )

            if attempt < max_retries:
                delay = compute_delay(
                    attempt=attempt,
                    base_backoff=base_backoff,
                    max_backoff=max_backoff,
                    retry_after_header=response.headers.get("Retry-After"),
                )
                delays.append(round(delay, 3))
                sleep_fn(delay)

        except httpx.HTTPError as exc:
            last_status = None
            last_error = f"{type(exc).__name__}: {exc}"
            if attempt < max_retries:
                delay = compute_delay(
                    attempt=attempt,
                    base_backoff=base_backoff,
                    max_backoff=max_backoff,
                )
                delays.append(round(delay, 3))
                sleep_fn(delay)

    return DeliveryAttemptResult(
        ok=False,
        attempts=max_retries + 1,
        status_code=last_status,
        error=last_error,
        retry_delays=tuple(delays),
    )
