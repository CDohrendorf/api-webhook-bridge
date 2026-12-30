"""CLI for running syncs, replaying the DLQ, or launching a self-contained local demo."""

from __future__ import annotations

import argparse
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from .client import WebhookBridge, verify_signature
from .config import BridgeConfig

DEMO_SECRET = "demo-hmac-signing-key"


def _run_local_demo(output_dir: Path) -> int:
    """Spin up a real local mock API + flaky webhook server to demonstrate all edge cases."""
    output_dir.mkdir(parents=True, exist_ok=True)
    db_path = output_dir / "sync_state.db"
    if db_path.exists():
        db_path.unlink()

    pages: dict[int, dict[str, Any]] = {
        1: {
            "items": [
                {"id": "evt_1001", "type": "order.paid", "amount": 249.00, "currency": "EUR"},
                {"id": "evt_1002", "type": "order.paid", "amount": 490.00, "currency": "EUR"},
                {"id": "evt_1003", "type": "invoice.created", "amount": 180.00, "currency": "USD"},
            ],
            "next_page": 2,
        },
        2: {
            "items": [
                {"id": "evt_1004", "type": "customer.updated", "customer_id": "cus_88"},
                {"id": "evt_1005", "type": "order.invalid_schema", "amount": -1},
            ],
            "next_page": None,
        },
    }
    attempts_by_id: dict[str, int] = {}

    class DemoHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            return

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path != "/api/events":
                self.send_response(404)
                self.end_headers()
                return
            qs = parse_qs(parsed.query)
            page = int(qs.get("page", ["1"])[0])
            body = json.dumps(pages.get(page, {"items": [], "next_page": None})).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length)
            sig = self.headers.get("X-Webhook-Signature", "")
            if not verify_signature(raw_body, DEMO_SECRET, sig):
                self.send_response(401)
                self.end_headers()
                self.wfile.write(b"Invalid HMAC signature")
                return

            payload = json.loads(raw_body.decode("utf-8"))
            eid = payload["id"]
            attempts_by_id[eid] = attempts_by_id.get(eid, 0) + 1
            count = attempts_by_id[eid]

            # Simulate real-world downstream failure modes:
            if eid == "evt_1002" and count == 1:
                self.send_response(429)
                self.send_header("Retry-After", "0.05")
                self.end_headers()
                self.wfile.write(b"Rate limit exceeded")
                return
            if eid == "evt_1003" and count <= 2:
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"Upstream temporarily unavailable")
                return
            if eid == "evt_1005":
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"Validation error: amount must be positive")
                return

            self.send_response(202)
            self.end_headers()
            self.wfile.write(b'{"accepted":true}')

    server = HTTPServer(("127.0.0.1", 0), DemoHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        config = BridgeConfig(
            source_url=f"http://127.0.0.1:{port}/api/events",
            webhook_url=f"http://127.0.0.1:{port}/webhook",
            db_path=db_path,
            hmac_secret=DEMO_SECRET,
            max_retries=3,
            base_backoff_seconds=0.05,
            max_backoff_seconds=1.0,
        )
        with WebhookBridge(config) as bridge:
            run1 = bridge.sync_once()
            run2 = bridge.sync_once()
            csv_path = bridge.store.export_csv(output_dir / "deliveries_report.csv")
            summary = {
                "run_1_initial_sync": run1.model_dump(),
                "run_2_idempotency_check": run2.model_dump(),
            }
            summary_path = output_dir / "sync_summary.json"
            summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

        print("=== RUN 1: Initial Sync (Paginated API -> Flaky Webhook) ===")
        for line in run1.events_log:
            print(" ", line)
        print(
            f"Summary Run 1   : fetched={run1.fetched}, delivered={run1.delivered}, "
            f"dlq={run1.sent_to_dlq}, retries={run1.total_retries}"
        )
        print("\n=== RUN 2: Re-run Sync (Idempotency Verification) ===")
        for line in run2.events_log:
            print(" ", line)
        print(
            f"Summary Run 2   : fetched={run2.fetched}, delivered={run2.delivered}, "
            f"skipped_duplicates={run2.skipped_duplicates}, dlq={run2.sent_to_dlq}"
        )
        print(f"\nSQLite State DB : {db_path}")
        print(f"CSV Report      : {csv_path}")
        print(f"JSON Summary    : {summary_path}")
        return 0
    finally:
        server.shutdown()
        server.server_close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="webhook-bridge",
        description="Resilient REST API-to-Webhook sync bridge with SQLite idempotency & DLQ.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_cmd = sub.add_parser("demo", help="Run a self-contained local demo against a flaky mock webhook.")
    demo_cmd.add_argument("--output", type=Path, default=Path("sample_output"), help="Output directory.")

    sync_cmd = sub.add_parser("sync", help="Run one sync cycle from a live REST API to a webhook.")
    sync_cmd.add_argument("--source-url", required=True)
    sync_cmd.add_argument("--webhook-url", required=True)
    sync_cmd.add_argument("--db", type=Path, default=Path("sync_state.db"))
    sync_cmd.add_argument(
        "--hmac-secret",
        default=None,
        help="Optional HMAC signing key (recommended: pass via WEBHOOK_HMAC_SECRET env var).",
    )

    replay_cmd = sub.add_parser("replay-dlq", help="Replay failed events stored in the SQLite DLQ.")
    replay_cmd.add_argument("--webhook-url", required=True)
    replay_cmd.add_argument("--db", type=Path, default=Path("sync_state.db"))
    replay_cmd.add_argument(
        "--hmac-secret",
        default=None,
        help="Optional HMAC signing key (recommended: pass via WEBHOOK_HMAC_SECRET env var).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "demo":
        return _run_local_demo(args.output)
    if args.command == "sync":
        secret = args.hmac_secret or os.environ.get("WEBHOOK_HMAC_SECRET")
        cfg = BridgeConfig(
            source_url=args.source_url,
            webhook_url=args.webhook_url,
            db_path=args.db,
            hmac_secret=secret,
        )
        with WebhookBridge(cfg) as bridge:
            metrics = bridge.sync_once()
        print(json.dumps(metrics.model_dump(), indent=2))
        return 0
    if args.command == "replay-dlq":
        secret = args.hmac_secret or os.environ.get("WEBHOOK_HMAC_SECRET")
        cfg = BridgeConfig(
            source_url="http://unused.local",
            webhook_url=args.webhook_url,
            db_path=args.db,
            hmac_secret=secret,
        )
        with WebhookBridge(cfg) as bridge:
            metrics = bridge.replay_dlq()
        print(json.dumps(metrics.model_dump(), indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
