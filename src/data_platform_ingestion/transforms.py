"""Pure-Python transformation and validation helpers testable locally without Spark or DLT."""

from __future__ import annotations

from typing import Any


def normalize_text(value: str | None, *, case: str = "none") -> str | None:
    """Trim whitespace and optionally normalize casing ('lower', 'upper', 'none')."""
    if value is None:
        return None
    cleaned = value.strip()
    if case == "lower":
        return cleaned.lower()
    if case == "upper":
        return cleaned.upper()
    if case == "none":
        return cleaned
    raise ValueError(f"Unsupported case normalization: '{case}'.")


def classify_event_quarantine_reason(record: dict[str, Any]) -> str | None:
    """Mirror the Quarantine DLT rules in pure Python for deterministic unit testing."""
    if record.get("_rescued_data") is not None:
        return "RESCUED_SCHEMA_MISMATCH"
    if record.get("event_id") is None:
        return "MISSING_EVENT_ID"
    if record.get("user_id") is None:
        return "MISSING_USER_ID"

    amount = record.get("amount")
    if amount is not None:
        try:
            numeric_amount = float(amount)
        except (TypeError, ValueError):
            return "RESCUED_SCHEMA_MISMATCH"
        if numeric_amount < 0:
            return "NEGATIVE_AMOUNT"
    return None
