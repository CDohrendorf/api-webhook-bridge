"""Typed configuration for the API-to-Webhook bridge."""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, Field


class BridgeConfig(BaseModel):
    """Runtime settings for API polling, retries, signing, and SQLite state."""

    source_url: str
    webhook_url: str
    db_path: Path = Path("sync_state.db")
    hmac_secret: str | None = None
    max_retries: int = Field(default=3, ge=0, le=10)
    base_backoff_seconds: float = Field(default=0.25, ge=0.0, le=30.0)
    max_backoff_seconds: float = Field(default=10.0, ge=0.0, le=120.0)
    timeout_seconds: float = Field(default=5.0, gt=0.0, le=60.0)
    page_size: int = Field(default=50, ge=1, le=500)
