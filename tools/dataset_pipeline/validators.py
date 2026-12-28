"""Validation helpers for Alibaba 2018 streaming preprocessing."""

from typing import Optional


def parse_int(val: str) -> Optional[int]:
    s = val.strip()
    if s == "":
        return None
    try:
        return int(float(s))
    except ValueError:
        return None


def parse_float(val: str) -> Optional[float]:
    s = val.strip()
    if s == "":
        return None
    try:
        return float(s)
    except ValueError:
        return None


def validate_duration(start_time: Optional[int], end_time: Optional[int]) -> tuple[Optional[int], bool, str]:
    """Returns (duration_s, is_valid, reason)."""
    if start_time is None or end_time is None:
        return None, False, "missing_timestamp"
    if start_time < 0 or end_time < 0:
        return None, False, "negative_timestamp"
    if end_time < start_time:
        return None, False, "negative_duration"
    return end_time - start_time, True, "ok"
