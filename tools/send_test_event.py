#!/usr/bin/env python3
"""CLI helper to send simulated ESP32 events to an EveLog server."""

from __future__ import annotations

import argparse
import json
import sys
import requests


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Send a test event payload to EveLog POST /events."
    )
    parser.add_argument(
        "--url",
        default="http://127.0.0.1:8080/events",
        help="Target /events endpoint URL (default: %(default)s)",
    )
    parser.add_argument(
        "--token",
        required=True,
        help="Bearer token configured on the EveLog server",
    )
    parser.add_argument(
        "--device",
        default="esp32-door-01",
        help="Device identifier (max 64 chars, default: %(default)s)",
    )
    parser.add_argument(
        "--type",
        dest="event_type",
        default="door.open",
        help="Event type (max 64 chars, default: %(default)s)",
    )
    parser.add_argument(
        "--severity",
        choices=("debug", "info", "warn", "error", "critical"),
        default="info",
        help="Event severity level (default: %(default)s)",
    )
    parser.add_argument(
        "--data",
        default="{}",
        help="JSON string for event data payload (default: '{}')",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=5.0,
        help="HTTP timeout in seconds (default: %(default)s)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    try:
        data_obj = json.loads(args.data)
    except json.JSONDecodeError as exc:
        print(f"error: --data must be valid JSON: {exc}", file=sys.stderr)
        return 2

    payload = {
        "device": args.device,
        "type": args.event_type,
        "severity": args.severity,
        "data": data_obj,
    }

    headers = {
        "Authorization": f"Bearer {args.token}",
        "Content-Type": "application/json",
    }

    try:
        resp = requests.post(
            args.url,
            headers=headers,
            json=payload,
            timeout=args.timeout,
        )
    except requests.RequestException as exc:
        print(f"error: request failed: {exc}", file=sys.stderr)
        return 1

    print(f"HTTP {resp.status_code}")
    print(resp.text)
    return 0 if resp.status_code == 202 else 1


if __name__ == "__main__":
    raise SystemExit(main())
