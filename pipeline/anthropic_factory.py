"""Lazy, bounded Anthropic SDK construction shared by Horizon features.

This module imports neither Dagster nor pipeline resources, so API services and
other tracks can reuse the same client defaults without loading orchestration.
"""

from __future__ import annotations


def create_anthropic_client(api_key: str, *, timeout_seconds: float = 90.0):
    key = (api_key or "").strip()
    if not key:
        raise ValueError("ANTHROPIC_API_KEY is required for an uncached model operation.")
    if not (1.0 <= timeout_seconds <= 300.0):
        raise ValueError("Anthropic timeout_seconds must be within 1–300 seconds.")
    try:
        from anthropic import Anthropic
    except ImportError as exc:
        raise RuntimeError("Install the pipeline extra to use Anthropic.") from exc
    return Anthropic(api_key=key, timeout=timeout_seconds, max_retries=0)
