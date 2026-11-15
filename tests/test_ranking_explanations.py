"""T4.6 explanation safety and mocked provider behavior."""

from __future__ import annotations

import copy
import threading
import time
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from pipeline.ranking.explanations import (
    ExplanationInput,
    ExplanationToolOutput,
    cache_compatible,
    canonical_input,
    explain_many,
    explain_one,
    is_valid_stored,
)


def _input() -> dict:
    return {
        "role": "engineer",
        "comparison_group_label": "Engineers on Project X",
        "comparison_group_size": 4,
        "status": "ranked",
        "overall_score": 75.0,
        "coverage": 0.8,
        "buckets": {
            "delivery": {
                "label": "Delivery",
                "weight": 40,
                "score": 70,
                "metrics": [
                    {"label": "Verified completion", "unit": "ratio", "raw_value": 0.75,
                     "percentile": 60, "missing_reason": None},
                    {"label": "On time", "unit": "ratio", "raw_value": None,
                     "percentile": None, "missing_reason": "no_sow"},
                ],
            },
            "collaboration": {
                "label": "Collaboration", "weight": 60, "score": 78,
                "metrics": [{"label": "PRs reviewed", "unit": "PRs", "raw_value": 3,
                             "percentile": 80, "missing_reason": None}],
            },
        },
    }


class _Client:
    def __init__(self, results, active=None):
        self.results = results
        self.active = active
        self.call_count = 0
        self.messages = SimpleNamespace(create=self._create)

    def _create(self, **kwargs):
        self.call_count += 1
        if self.active:
            with self.active[0]:
                self.active[1][0] += 1
                self.active[1][1] = max(self.active[1][1], self.active[1][0])
        try:
            if self.active:
                time.sleep(0.01)
            result = self.results.pop(0)
            if isinstance(result, Exception):
                raise result
            return SimpleNamespace(model="recorded-model-2026-01", content=[
                SimpleNamespace(type="tool_use", name="member_explanation", input=result)
            ])
        finally:
            if self.active:
                with self.active[0]:
                    self.active[1][0] -= 1


def _valid_output():
    return {
        "summary": "This score is within the Engineers on Project X comparison group. Coverage is strong.",
        "bucket_notes": {"delivery": "The delivery bucket score reflects stored metrics.",
                         "collaboration": "The collaboration bucket score reflects the recorded review metric."},
        "data_gaps": ["no_sow"]
    }


def test_input_hash_is_canonical_and_shape_excludes_identity_and_source_evidence():
    raw = _input()
    raw["ignored"] = "must fail, not leak"
    with pytest.raises(ValidationError):
        ExplanationInput.model_validate(raw)
    first, digest1 = canonical_input(_input(), {"delivery", "collaboration"})
    reordered = dict(reversed(list(_input().items())))
    second, digest2 = canonical_input(reordered, {"delivery", "collaboration"})
    assert digest1 == digest2 and first == second
    assert set(first) == {"role", "comparison_group_label", "comparison_group_size", "status", "overall_score", "coverage", "buckets"}
    assert set(first["buckets"]["delivery"]["metrics"][0]) == {"label", "unit", "raw_value", "percentile", "missing_reason"}
    assert not any(key in repr(first) for key in ("userPk", "projectPk", "Alice", "respondent", "email", "evidence"))


def test_numeric_inputs_reject_booleans_without_rejecting_integer_or_float_scores():
    raw = _input()
    parsed = ExplanationInput.model_validate(raw)
    assert parsed.buckets["delivery"].weight == 40.0
    assert parsed.buckets["delivery"].score == 70.0
    assert parsed.buckets["delivery"].metrics[0].raw_value == 0.75

    invalid_paths = (
        ("overall_score",), ("coverage",), ("comparison_group_size",),
        ("buckets", "delivery", "weight"), ("buckets", "delivery", "score"),
        ("buckets", "delivery", "metrics", 0, "raw_value"),
        ("buckets", "delivery", "metrics", 0, "percentile"),
    )
    for path in invalid_paths:
        candidate = copy.deepcopy(raw)
        target = candidate
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = True
        with pytest.raises(ValidationError):
            ExplanationInput.model_validate(candidate)


def test_tool_output_is_strict_and_enforces_word_and_bucket_limits():
    output = _valid_output()
    assert ExplanationToolOutput.model_validate(output).for_buckets({"delivery", "collaboration"})
    with pytest.raises(ValidationError):
        ExplanationToolOutput.model_validate({**output, "extra": "forbidden"})
    with pytest.raises(ValidationError):
        ExplanationToolOutput.model_validate({**output, "summary": " ".join(["word"] * 121)})
    with pytest.raises(ValidationError):
        ExplanationToolOutput.model_validate({**output, "bucket_notes": {"delivery": " ".join(["word"] * 41), "collaboration": "ok"}})
    with pytest.raises(ValueError, match="bucket keys"):
        ExplanationToolOutput.model_validate({**output, "bucket_notes": {"unknown": "ok"}}).for_buckets({"delivery", "collaboration"})
    with pytest.raises(ValidationError):
        ExplanationToolOutput.model_validate({**output, "data_gaps": [" ".join(["word"] * 41)]})


def test_valid_response_is_stored_with_truthful_provider_provenance():
    client = _Client([_valid_output()])
    result = explain_one(_input(), "a" * 64, {"delivery", "collaboration"}, requested_model="requested-model",
                         api_key="recorded-test-key", client_factory=lambda _key: client, sleep=lambda _: None)
    assert result["generated"] is True
    assert result["model"] == "recorded-model-2026-01"
    assert result["requested_model"] == "requested-model"
    assert result["prompt_version"] == "explain-v1" and result["input_sha256"] == "a" * 64
    assert is_valid_stored(result, bucket_keys={"delivery", "collaboration"}, input_sha256="a" * 64)


def test_invalid_response_retries_once_then_uses_deterministic_fallback():
    delays = []
    client = _Client([{"summary": "too short"}, {"summary": "still malformed"}])
    result = explain_one(_input(), "b" * 64, {"delivery", "collaboration"}, requested_model="requested-model",
                         api_key="recorded-test-key", client_factory=lambda _key: client, sleep=delays.append)
    assert len(delays) == 1 and 0 <= delays[0] <= 2
    assert result["generated"] is False and result["model"] == "deterministic-fallback"
    assert result["requested_model"] == "requested-model"
    assert "Engineers on Project X" in result["summary"]
    assert result["data_gaps"] == ["no_sow"]
    assert set(result["bucket_notes"]) == {"delivery", "collaboration"}
    assert is_valid_stored(result, bucket_keys={"delivery", "collaboration"}, input_sha256="b" * 64)


@pytest.mark.parametrize("provider_failures", [False, True])
def test_long_valid_comparison_label_never_breaks_deterministic_fallback(provider_failures):
    raw = _input()
    raw["comparison_group_label"] = "Engineers on " + " ".join(["LongProjectName"] * 150)
    input_data, digest = canonical_input(raw, set(raw["buckets"]))
    client = _Client([{"summary": "malformed"}, {"summary": "still malformed"}])
    result = explain_one(
        input_data,
        digest,
        set(input_data["buckets"]),
        requested_model="requested-model",
        api_key="recorded-test-key" if provider_failures else None,
        client_factory=lambda _key: client,
        sleep=lambda _: None,
    )
    assert result["generated"] is False
    assert result["model"] == "deterministic-fallback"
    assert result["input_sha256"] == digest
    assert len(result["summary"].split()) <= 120
    assert all(len(note.split()) <= 40 for note in result["bucket_notes"].values())
    assert len(result["data_gaps"]) <= 32
    assert all(len(gap.split()) <= 40 for gap in result["data_gaps"])
    assert client.call_count == (2 if provider_failures else 0)


def test_client_initialization_failure_falls_back_without_a_provider_request():
    result = explain_one(_input(), "c" * 64, {"delivery", "collaboration"}, requested_model="requested-model",
                         api_key="recorded-test-key", client_factory=lambda _key: (_ for _ in ()).throw(RuntimeError("unavailable")),
                         sleep=lambda _: pytest.fail("must not sleep without a client"))
    assert result["generated"] is False


def test_rate_limit_retry_after_is_capped_and_total_attempts_stay_at_two():
    first = RuntimeError("rate limited")
    first.response = SimpleNamespace(headers={"Retry-After": "60"})
    second = RuntimeError("still unavailable")
    delays = []
    client = _Client([first, second])
    result = explain_one(_input(), "e" * 64, {"delivery", "collaboration"}, requested_model="requested-model",
                         api_key="recorded-test-key", client_factory=lambda _key: client, sleep=delays.append)
    assert client.call_count == 2
    assert delays == [2.0]
    assert result["generated"] is False


def test_compatible_cache_is_reused_without_constructing_a_client():
    cached = explain_one(_input(), "d" * 64, {"delivery", "collaboration"}, requested_model="requested-model",
                         api_key=None)
    rows = [{"input": _input(), "input_sha256": "d" * 64,
             "bucket_keys": {"delivery", "collaboration"}, "cached": cached}]
    result = explain_many(rows, requested_model="requested-model", api_key="unused",
                          client_factory=lambda _key: pytest.fail("cache hit called the provider"))
    assert result == [cached]
    # A valid fallback is cacheable with the truthful deterministic origin.
    assert is_valid_stored(result[0], bucket_keys=rows[0]["bucket_keys"], input_sha256="d" * 64)
    assert cache_compatible(result[0], bucket_keys=rows[0]["bucket_keys"], input_sha256="d" * 64,
                            requested_model="requested-model", prompt_version="explain-v1")
    assert not cache_compatible(result[0], bucket_keys=rows[0]["bucket_keys"], input_sha256="different",
                                requested_model="requested-model")
    assert not cache_compatible(result[0], bucket_keys=rows[0]["bucket_keys"], input_sha256="d" * 64,
                                requested_model="changed-model")
    assert not cache_compatible(result[0], bucket_keys=rows[0]["bucket_keys"], input_sha256="d" * 64,
                                requested_model="requested-model", prompt_version="explain-v2")


def test_provider_concurrency_is_bounded_to_four_active_requests():
    lock = threading.Lock()
    active = [lock, [0, 0]]
    rows = [{"input": _input(), "input_sha256": f"{index:064x}",
             "bucket_keys": {"delivery", "collaboration"}, "cached": None} for index in range(12)]
    result = explain_many(rows, requested_model="requested-model", api_key="recorded-test-key",
                          client_factory=lambda _key: _Client([_valid_output()], active), sleep=lambda _: None)
    assert len(result) == 12
    assert active[1][1] <= 4
    assert all(item["generated"] for item in result)
