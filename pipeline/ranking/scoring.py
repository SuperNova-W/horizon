"""Pure percentile and score calculations for a single comparison group."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Mapping

from .metrics_code import MetricValue
from .rubric import RoleRubric, RubricRules

_RANK_EPSILON = 1e-9


@dataclass(frozen=True)
class MetricScore:
    raw_value: float | None
    percentile: float | None
    group_size: int
    missing_reason: str | None


@dataclass(frozen=True)
class BucketScore:
    score: float | None
    metric_coverage: float


@dataclass(frozen=True)
class MemberScore:
    metrics: Mapping[str, MetricScore]
    buckets: Mapping[str, BucketScore]
    coverage: float
    overall_score: float | None
    status: str
    rank_in_group: int | None
    ranked_in_group: int | None


def _finite(value: float | int | None, label: str) -> float | None:
    if value is None:
        return None
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{label} must be finite")
    return result


def competition_ranks(scores: Mapping[str, float]) -> dict[str, int]:
    """Return standard competition ranks, treating scores within 1e-9 as tied."""
    normalized = {key: _finite(value, f"{key}.overall_score") for key, value in scores.items()}
    return {
        key: 1 + sum(other > score + _RANK_EPSILON for other in normalized.values())
        for key, score in normalized.items()
    }


def score_group(
    members: Mapping[str, Mapping[str, MetricValue]],
    role_rubric: RoleRubric,
    rules: RubricRules,
) -> dict[str, MemberScore]:
    """Score members that share one comparison group.

    ``members`` must contain every expected rubric metric for each member. A
    missing row is an incomplete upstream contract, rather than evidence of a
    missing value; an explicit ``MetricValue`` with ``raw_value=None`` carries
    legitimate missingness and its reason.
    """
    if not members:
        return {}

    metric_specs = [metric for bucket in role_rubric.buckets for metric in bucket.metrics]
    metric_keys = [metric.key for metric in metric_specs]
    if len(set(members)) != len(members):
        raise ValueError("member keys must be unique")
    for member_key, values in members.items():
        absent = set(metric_keys) - set(values)
        if absent:
            raise ValueError(f"member {member_key!r} is missing metric rows: {sorted(absent)}")
        for metric_key, value in values.items():
            if value.metric_key != metric_key:
                raise ValueError(f"metric row key mismatch for member {member_key!r}: {metric_key!r}")
            _finite(value.raw_value, f"{member_key}.{metric_key}.raw_value")
            if value.raw_value is None and not value.missing_reason:
                raise ValueError(f"{member_key}.{metric_key} is NULL without a missing reason")

    output_metrics: dict[str, dict[str, MetricScore]] = {key: {} for key in members}
    for metric in metric_specs:
        values = {key: _finite(rows[metric.key].raw_value, f"{key}.{metric.key}") for key, rows in members.items()}
        present = [(key, value) for key, value in values.items() if value is not None]
        n = len(present)
        for key, value in values.items():
            source = members[key][metric.key]
            reason = source.missing_reason
            percentile = None
            if value is None:
                pass
            elif n == 1:
                if reason != "group_too_small":
                    reason = f"{reason};group_too_small" if reason else "group_too_small"
            else:
                below = sum(other < value for _, other in present)
                equal = sum(other == value for _, other in present)
                average_rank = 1.0 + below + (equal - 1) / 2.0
                percentile = 100.0 * (average_rank - 1.0) / (n - 1)
                if metric.direction == "lower_is_better":
                    percentile = 100.0 - percentile
                _finite(percentile, f"{key}.{metric.key}.percentile")
            output_metrics[key][metric.key] = MetricScore(value, percentile, n, reason)

    bucket_results: dict[str, dict[str, BucketScore]] = {key: {} for key in members}
    coverages: dict[str, float] = {}
    overall: dict[str, float | None] = {}
    statuses: dict[str, str] = {}
    for member_key in members:
        weighted_bucket_scores: list[tuple[float, float]] = []
        coverage = 0.0
        for bucket in role_rubric.buckets:
            weight = bucket.weight / 100.0
            available = [(metric.share / 100.0, output_metrics[member_key][metric.key].percentile)
                         for metric in bucket.metrics if output_metrics[member_key][metric.key].percentile is not None]
            metric_coverage = sum(share for share, _ in available)
            bucket_score = (sum(share * percentile for share, percentile in available) / metric_coverage
                            if metric_coverage else None)
            _finite(bucket_score, f"{member_key}.{bucket.key}.score")
            bucket_results[member_key][bucket.key] = BucketScore(bucket_score, metric_coverage)
            coverage += weight * metric_coverage
            if bucket_score is not None:
                weighted_bucket_scores.append((weight, bucket_score))
        coverages[member_key] = coverage
        overall[member_key] = (
            sum(weight * score for weight, score in weighted_bucket_scores)
            / sum(weight for weight, _ in weighted_bucket_scores)
            if weighted_bucket_scores else None
        )
        _finite(overall[member_key], f"{member_key}.overall_score")
        if len(members) < rules.min_group_size:
            statuses[member_key] = "group_too_small"
        elif coverage < rules.min_coverage or overall[member_key] is None:
            statuses[member_key] = "insufficient_data"
        else:
            statuses[member_key] = "ranked"

    ranked = {key: overall[key] for key in members if statuses[key] == "ranked" and overall[key] is not None}
    ranks = competition_ranks(ranked)
    ranked_count = len(ranked)
    result: dict[str, MemberScore] = {}
    for key in members:
        rank = None
        count = None
        if statuses[key] == "ranked":
            score = overall[key]
            assert score is not None
            rank = ranks[key]
            count = ranked_count
        result[key] = MemberScore(
            metrics=output_metrics[key], buckets=bucket_results[key], coverage=coverages[key],
            overall_score=overall[key] if statuses[key] == "ranked" else None,
            status=statuses[key], rank_in_group=rank, ranked_in_group=count,
        )
    return result
