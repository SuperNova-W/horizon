"""Private, allowlisted ranking explanation inputs and bounded model calls."""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Any, Callable, Literal
from decimal import Decimal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator, model_validator

from ..anthropic_factory import create_anthropic_client

PROMPT_VERSION = "explain-v1"
PROMPT_PATH = Path(__file__).parents[1] / "ranking" / "prompts" / "explain_v1.md"
MAX_ACTIVE_REQUESTS = 4
MAX_ATTEMPTS = 2
_WORD = re.compile(r"\S+")


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)


def _strict_number(value: Any) -> float:
    # JSON booleans are Python ints, but never valid numeric score inputs.
    # Decimal is included because psycopg returns NUMERIC columns as Decimal.
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise ValueError("numeric explanation input must be an integer or float")
    return float(value)


StrictNumber = Annotated[float, BeforeValidator(_strict_number)]


class ExplanationMetricInput(StrictModel):
    label: str = Field(min_length=1)
    unit: str = Field(min_length=1)
    raw_value: StrictNumber | None
    percentile: StrictNumber | None = Field(ge=0, le=100)
    missing_reason: str | None

    @field_validator("missing_reason")
    @classmethod
    def _bounded_reason(cls, value: str | None) -> str | None:
        if value is not None and (not value.strip() or len(value) > 300 or len(_WORD.findall(value)) > 40):
            raise ValueError("missing reason must be null or a bounded non-empty code")
        return value


class ExplanationBucketInput(StrictModel):
    label: str = Field(min_length=1)
    weight: StrictNumber = Field(ge=0, le=100)
    score: StrictNumber | None = Field(ge=0, le=100)
    metrics: list[ExplanationMetricInput]


class ExplanationInput(StrictModel):
    role: Literal["engineer", "tech_lead"]
    comparison_group_label: str = Field(min_length=1)
    comparison_group_size: int = Field(strict=True, ge=1)
    status: Literal["ranked", "insufficient_data", "group_too_small"]
    overall_score: StrictNumber | None = Field(ge=0, le=100)
    coverage: StrictNumber = Field(ge=0, le=1)
    buckets: dict[str, ExplanationBucketInput]

    @model_validator(mode="after")
    def _finite_numbers(self):
        values = [self.overall_score, self.coverage]
        for bucket in self.buckets.values():
            values.extend([bucket.weight, bucket.score])
            for metric in bucket.metrics:
                values.extend([metric.raw_value, metric.percentile])
        if any(value is not None and not math.isfinite(value) for value in values):
            raise ValueError("Explanation inputs must contain finite numbers only.")
        return self


class ExplanationToolOutput(StrictModel):
    summary: str = Field(min_length=1)
    bucket_notes: dict[str, str]
    data_gaps: list[str] = Field(max_length=32)

    @field_validator("summary")
    @classmethod
    def _summary_words(cls, value: str) -> str:
        if not value.strip() or len(_WORD.findall(value)) > 120:
            raise ValueError("summary must contain 1–120 words")
        return value.strip()

    @field_validator("bucket_notes")
    @classmethod
    def _notes_nonempty(cls, value: dict[str, str]) -> dict[str, str]:
        for key, note in value.items():
            if not key or not note.strip() or len(_WORD.findall(note)) > 40:
                raise ValueError("each bucket note must contain 1–40 words")
        return {key: note.strip() for key, note in value.items()}

    @field_validator("data_gaps")
    @classmethod
    def _gap_bounds(cls, value: list[str]) -> list[str]:
        for gap in value:
            if not gap.strip() or len(_WORD.findall(gap)) > 40:
                raise ValueError("each data gap must contain 1–40 words")
        return [gap.strip() for gap in value]

    def for_buckets(self, bucket_keys: set[str]) -> "ExplanationToolOutput":
        if set(self.bucket_notes) != bucket_keys:
            raise ValueError("response bucket keys do not match the current role rubric")
        return self


def canonical_input(value: dict[str, Any] | ExplanationInput, bucket_keys: set[str]) -> tuple[dict, str]:
    """Validate the exact provider allowlist and return canonical data and hash."""
    parsed = value if isinstance(value, ExplanationInput) else ExplanationInput.model_validate(value)
    if set(parsed.buckets) != bucket_keys:
        raise ValueError("explanation input bucket keys do not match the current role rubric")
    data = parsed.model_dump(mode="json")
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return data, hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def word_count(value: str) -> int:
    return len(_WORD.findall(value))


def _fallback(input_data: dict, input_sha256: str, requested_model: str) -> dict:
    score = input_data["overall_score"]
    score_text = "no overall score was calculated" if score is None else f"an overall score of {score:.2f}"
    group_words = input_data["comparison_group_label"].split()
    group = " ".join(group_words[:24])
    if len(group_words) > 24:
        group += " …"
    summary = (
        f"This member has {score_text} in the {group} comparison group. "
        f"Coverage is {input_data['coverage']:.0%}. "
        "This explanation restates stored results; missing data is not evidence of low performance."
    )
    notes: dict[str, str] = {}
    gaps: list[str] = []
    for bucket_key, bucket in input_data["buckets"].items():
        bucket_score = bucket["score"]
        notes[bucket_key] = (
            f"Stored bucket score: {bucket_score:.2f}." if bucket_score is not None
            else "No bucket score was calculated from the available metrics."
        )
        for metric in bucket["metrics"]:
            reason = metric["missing_reason"]
            if reason and reason not in gaps:
                gaps.append(reason)
    result = ExplanationToolOutput(summary=summary, bucket_notes=notes, data_gaps=gaps[:32]).for_buckets(set(input_data["buckets"]))
    return _stored(result, model="deterministic-fallback", requested_model=requested_model,
                   input_sha256=input_sha256, generated=False)


def _stored(
    output: ExplanationToolOutput, *, model: str, requested_model: str,
    input_sha256: str, generated: bool, generated_at: str | None = None,
) -> dict:
    return {
        "summary": output.summary,
        "bucket_notes": output.bucket_notes,
        "data_gaps": output.data_gaps,
        "generated": generated,
        "model": model,
        "requested_model": requested_model,
        "prompt_version": PROMPT_VERSION,
        "input_sha256": input_sha256,
        "generated_at": generated_at or datetime.now(timezone.utc).isoformat(),
    }


def _tool_schema(bucket_keys: set[str]) -> dict:
    return {
        "name": "member_explanation",
        "description": "Explain the existing member ranking numbers without changing them.",
        "input_schema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["summary", "bucket_notes", "data_gaps"],
            "properties": {
                "summary": {"type": "string"},
                "bucket_notes": {
                    "type": "object", "additionalProperties": False,
                    "required": sorted(bucket_keys),
                    "properties": {key: {"type": "string"} for key in sorted(bucket_keys)},
                },
                "data_gaps": {"type": "array", "items": {"type": "string"}, "maxItems": 32},
            },
        },
    }


def _retry_delay(error: Exception, attempt: int) -> float:
    response = getattr(error, "response", None)
    headers = getattr(response, "headers", None)
    raw = (headers.get("retry-after") or headers.get("Retry-After")) if headers is not None else None
    try:
        if raw is not None:
            return min(2.0, max(0.0, float(raw)))
    except (TypeError, ValueError):
        try:
            from datetime import datetime, timezone
            retry_at = parsedate_to_datetime(str(raw))
            if retry_at.tzinfo is not None:
                return min(2.0, max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds()))
        except (TypeError, ValueError, OverflowError):
            pass
    return min(2.0, float(2 ** (attempt - 1)))


def _provider_output(client, model: str, input_data: dict, bucket_keys: set[str]) -> tuple[ExplanationToolOutput, str]:
    prompt = PROMPT_PATH.read_text(encoding="utf-8")
    response = client.messages.create(
        model=model,
        max_tokens=700,
        system=prompt,
        messages=[{"role": "user", "content": json.dumps(input_data, sort_keys=True, separators=(",", ":"), allow_nan=False)}],
        tools=[_tool_schema(bucket_keys)],
        tool_choice={"type": "tool", "name": "member_explanation"},
    )
    blocks = [block for block in response.content if getattr(block, "type", None) == "tool_use" and getattr(block, "name", None) == "member_explanation"]
    if len(blocks) != 1:
        raise ValueError("provider did not return exactly one explanation tool result")
    output = ExplanationToolOutput.model_validate(blocks[0].input).for_buckets(bucket_keys)
    actual_model = getattr(response, "model", None)
    if not isinstance(actual_model, str) or not actual_model.strip():
        raise ValueError("provider response omitted the actual model identifier")
    return output, actual_model


def explain_one(
    input_data: dict, input_sha256: str, bucket_keys: set[str], *, requested_model: str,
    api_key: str | None, client_factory: Callable = create_anthropic_client,
    sleep: Callable[[float], None] = time.sleep,
    on_provider_call: Callable[[], None] | None = None,
) -> dict:
    """Make at most two calls. Missing credentials and all errors produce fallback."""
    client = None
    if api_key and api_key.strip():
        try:
            client = client_factory(api_key)
        except Exception:
            client = None
    if client is None:
        return _fallback(input_data, input_sha256, requested_model)
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            if on_provider_call:
                on_provider_call()
            output, actual_model = _provider_output(client, requested_model, input_data, bucket_keys)
            return _stored(output, model=actual_model, requested_model=requested_model,
                           input_sha256=input_sha256, generated=True)
        except Exception as error:
            if attempt == MAX_ATTEMPTS:
                break
            sleep(_retry_delay(error, attempt))
    return _fallback(input_data, input_sha256, requested_model)


def explain_many(items: list[dict], *, requested_model: str, api_key: str | None,
                 client_factory: Callable = create_anthropic_client,
                 sleep: Callable[[float], None] = time.sleep,
                 on_provider_call: Callable[[], None] | None = None) -> list[dict]:
    """Process members with no more than four active provider requests."""
    def run(item: dict) -> dict:
        if item.get("cached") is not None:
            return item["cached"]
        return explain_one(item["input"], item["input_sha256"], item["bucket_keys"],
                           requested_model=requested_model, api_key=api_key,
                           client_factory=client_factory, sleep=sleep,
                           on_provider_call=on_provider_call)

    if not items:
        return []
    with ThreadPoolExecutor(max_workers=MAX_ACTIVE_REQUESTS) as executor:
        return list(executor.map(run, items))


def is_valid_stored(value: Any, *, bucket_keys: set[str], input_sha256: str | None = None) -> bool:
    if not isinstance(value, dict):
        return False
    try:
        parsed = ExplanationToolOutput(summary=value["summary"], bucket_notes=value["bucket_notes"], data_gaps=value["data_gaps"])
        parsed.for_buckets(bucket_keys)
    except Exception:
        return False
    if not isinstance(value.get("generated"), bool) or not isinstance(value.get("model"), str) or not value["model"]:
        return False
    if not isinstance(value.get("requested_model"), str) or not value["requested_model"]:
        return False
    if value.get("prompt_version") != PROMPT_VERSION:
        return False
    if not isinstance(value.get("input_sha256"), str) or (input_sha256 and value["input_sha256"] != input_sha256):
        return False
    if not isinstance(value.get("generated_at"), str):
        return False
    try:
        generated_at = datetime.fromisoformat(value["generated_at"].replace("Z", "+00:00"))
    except ValueError:
        return False
    if generated_at.utcoffset() != timedelta(0):
        return False
    return value["generated"] or value["model"] == "deterministic-fallback"




def cache_compatible(
    value: Any, *, bucket_keys: set[str], input_sha256: str,
    requested_model: str, prompt_version: str = PROMPT_VERSION,
) -> bool:
    return (
        is_valid_stored(value, bucket_keys=bucket_keys, input_sha256=input_sha256)
        and value.get("requested_model") == requested_model
        and value.get("prompt_version") == prompt_version
    )
