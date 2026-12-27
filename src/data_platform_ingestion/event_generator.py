"""Generate synthetic JSON-lines event files into a Unity Catalog Volume for Auto Loader demos.

Produces two files:
- batch_01.json: valid events plus intentional bad records (null keys, negative amount,
  and malformed numeric string to trigger Auto Loader `_rescued_data` & Quarantine).
- batch_02.json: introduces a new `promo_code` column to demonstrate Schema Evolution.
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Sequence

logger = logging.getLogger(__name__)


def build_sample_event_batches(run_date: str) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    base_dt = datetime.strptime(run_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    devices = ["mobile", "web", "tablet"]
    event_types = ["page_view", "add_to_cart", "purchase", "checkout"]

    batch_1: list[dict[str, object]] = []
    for i in range(1, 26):
        ts = (base_dt + timedelta(hours=i % 12, minutes=(i * 7) % 60)).strftime("%Y-%m-%dT%H:%M:%SZ")
        etype = event_types[i % len(event_types)]
        amount = round(15.0 + (i * 4.5), 2) if etype in {"purchase", "checkout"} else 0.0
        batch_1.append(
            {
                "event_id": f"evt_{run_date}_{i:04d}",
                "user_id": f"user_{1000 + (i % 10)}",
                "event_type": etype,
                "amount": amount,
                "event_timestamp": ts,
                "device": devices[i % len(devices)],
            }
        )

    # Intentional dirty records to exercise Quarantine Pattern and _rescued_data
    batch_1.extend(
        [
            {
                "event_id": None,
                "user_id": "user_1001",
                "event_type": "purchase",
                "amount": 49.99,
                "event_timestamp": f"{run_date}T08:15:00Z",
                "device": "mobile",
            },
            {
                "event_id": f"evt_{run_date}_bad_neg",
                "user_id": "user_1002",
                "event_type": "purchase",
                "amount": -25.0,
                "event_timestamp": f"{run_date}T09:30:00Z",
                "device": "web",
            },
            {
                "event_id": f"evt_{run_date}_bad_type",
                "user_id": "user_1003",
                "event_type": "purchase",
                "amount": "INVALID_NUMBER",
                "event_timestamp": f"{run_date}T10:45:00Z",
                "device": "mobile",
            },
        ]
    )

    # Batch 2 introduces a brand-new column `promo_code` to demonstrate Schema Evolution
    batch_2: list[dict[str, object]] = []
    for i in range(26, 41):
        ts = (base_dt + timedelta(hours=12 + (i % 10), minutes=(i * 5) % 60)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        batch_2.append(
            {
                "event_id": f"evt_{run_date}_{i:04d}",
                "user_id": f"user_{1000 + (i % 10)}",
                "event_type": "purchase",
                "amount": round(30.0 + (i * 2.25), 2),
                "event_timestamp": ts,
                "device": devices[i % len(devices)],
                "promo_code": "WELCOME10" if i % 2 == 0 else "VIP20",
            }
        )

    return batch_1, batch_2


def write_event_batches(volume_path: str | Path, run_date: str) -> list[Path]:
    target_dir = Path(volume_path)
    target_dir.mkdir(parents=True, exist_ok=True)
    batch_1, batch_2 = build_sample_event_batches(run_date)

    written: list[Path] = []
    for idx, records in enumerate((batch_1, batch_2), start=1):
        file_path = target_dir / f"events_{run_date}_batch_{idx:02d}.json"
        lines = "\n".join(json.dumps(rec) for rec in records) + "\n"
        file_path.write_text(lines, encoding="utf-8")
        written.append(file_path)
        logger.info("[EVENTS] Wrote %d records to %s", len(records), file_path)

    return written


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="generate-events",
        description="Generate synthetic JSON event files into a Unity Catalog Volume.",
    )
    parser.add_argument(
        "--volume-path",
        required=True,
        help="Target Unity Catalog Volume path (e.g., /Volumes/workspace/bronze/raw_events).",
    )
    parser.add_argument(
        "--run-date",
        default=None,
        help="Logical date in YYYY-MM-DD format (defaults to yesterday UTC).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        )
    args = build_parser().parse_args(argv)
    run_date = args.run_date or (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    write_event_batches(args.volume_path, run_date)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
