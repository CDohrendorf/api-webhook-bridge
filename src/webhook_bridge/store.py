"""SQLite-backed idempotency log and dead-letter queue (DLQ)."""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class StoredEvent:
    event_id: str
    event_type: str
    status: str
    attempts: int
    last_http_status: int | None
    last_error: str | None
    payload: dict[str, Any]
    updated_at: str


class DeliveryStore:
    """Persists delivered event IDs (idempotency) and failed payloads (DLQ)."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS deliveries (
                    event_id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('DELIVERED', 'DLQ')),
                    attempts INTEGER NOT NULL,
                    last_http_status INTEGER,
                    last_error TEXT,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.commit()

    def is_delivered(self, event_id: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT status FROM deliveries WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            return bool(row and row["status"] == "DELIVERED")

    def record_outcome(
        self,
        *,
        event_id: str,
        event_type: str,
        payload: dict[str, Any],
        status: str,
        attempts: int,
        last_http_status: int | None,
        last_error: str | None,
    ) -> None:
        payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO deliveries (
                    event_id, event_type, payload_sha256, payload_json,
                    status, attempts, last_http_status, last_error, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    event_type = excluded.event_type,
                    payload_sha256 = excluded.payload_sha256,
                    payload_json = excluded.payload_json,
                    status = excluded.status,
                    attempts = deliveries.attempts + excluded.attempts,
                    last_http_status = excluded.last_http_status,
                    last_error = excluded.last_error,
                    updated_at = excluded.updated_at
                """,
                (
                    event_id,
                    event_type,
                    digest,
                    payload_json,
                    status,
                    attempts,
                    last_http_status,
                    last_error,
                    now,
                ),
            )
            conn.commit()

    def list_by_status(self, status: str) -> list[StoredEvent]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM deliveries WHERE status = ? ORDER BY updated_at, event_id",
                (status,),
            ).fetchall()
        return [
            StoredEvent(
                event_id=row["event_id"],
                event_type=row["event_type"],
                status=row["status"],
                attempts=row["attempts"],
                last_http_status=row["last_http_status"],
                last_error=row["last_error"],
                payload=json.loads(row["payload_json"]),
                updated_at=row["updated_at"],
            )
            for row in rows
        ]

    def export_csv(self, output_path: Path) -> Path:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT event_id, event_type, status, attempts, last_http_status, last_error, updated_at "
                "FROM deliveries ORDER BY event_id"
            ).fetchall()
        with output_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(
                ["event_id", "event_type", "status", "attempts", "last_http_status", "last_error", "updated_at"]
            )
            for row in rows:
                writer.writerow(
                    [
                        row["event_id"],
                        row["event_type"],
                        row["status"],
                        row["attempts"],
                        row["last_http_status"] or "",
                        row["last_error"] or "",
                        row["updated_at"],
                    ]
                )
        return output_path
