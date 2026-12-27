"""Unit tests for pure-Python transforms and Auto Loader synthetic event generator."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from data_platform_ingestion.event_generator import (
    build_sample_event_batches,
    write_event_batches,
)
from data_platform_ingestion.transforms import (
    classify_event_quarantine_reason,
    normalize_text,
)


def test_normalize_text() -> None:
    assert normalize_text("  Delivered ", case="lower") == "delivered"
    assert normalize_text("  sp ", case="upper") == "SP"
    assert normalize_text("  Istanbul  ") == "Istanbul"
    assert normalize_text(None, case="lower") is None
    with pytest.raises(ValueError, match="Unsupported case"):
        normalize_text("abc", case="title")


def test_classify_event_quarantine_reason() -> None:
    assert (
        classify_event_quarantine_reason(
            {"event_id": "e1", "user_id": "u1", "amount": 20.0}
        )
        is None
    )
    assert (
        classify_event_quarantine_reason(
            {"event_id": None, "user_id": "u1", "amount": 20.0}
        )
        == "MISSING_EVENT_ID"
    )
    assert (
        classify_event_quarantine_reason(
            {"event_id": "e1", "user_id": None, "amount": 20.0}
        )
        == "MISSING_USER_ID"
    )
    assert (
        classify_event_quarantine_reason(
            {"event_id": "e1", "user_id": "u1", "amount": -5.0}
        )
        == "NEGATIVE_AMOUNT"
    )
    assert (
        classify_event_quarantine_reason(
            {"event_id": "e1", "user_id": "u1", "amount": "BAD", "_rescued_data": "{}"}
        )
        == "RESCUED_SCHEMA_MISMATCH"
    )


def test_event_generator_includes_quarantine_and_schema_evolution(tmp_path: Path) -> None:
    files = write_event_batches(tmp_path, "2026-12-26")
    assert len(files) == 2

    batch_1_rows = [json.loads(line) for line in files[0].read_text(encoding="utf-8").splitlines()]
    batch_2_rows = [json.loads(line) for line in files[1].read_text(encoding="utf-8").splitlines()]

    reasons = [classify_event_quarantine_reason(r) for r in batch_1_rows]
    assert "MISSING_EVENT_ID" in reasons
    assert "NEGATIVE_AMOUNT" in reasons
    assert "RESCUED_SCHEMA_MISMATCH" in reasons

    # Batch 2 introduces the evolved `promo_code` column
    assert all("promo_code" in r for r in batch_2_rows)
    b1, b2 = build_sample_event_batches("2026-12-26")
    assert len(b1) == len(batch_1_rows)
    assert len(b2) == len(batch_2_rows)
