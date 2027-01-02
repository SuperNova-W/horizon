"""T4.5 scoring: percentiles, bucket scores, overall scores and ranks.

Pure functions over one comparison group. Every intermediate value stays an
unrounded float; rounding is for display only and never happens before ranking.

A bucket the run excluded for a group (``RoleRubric.excluded_buckets``) has no
metric rows and is left out of that group's scores; its weight is split equally
over the role's other buckets (``RoleRubric.effective_weights``), so everyone in
the group is scored with the same weights.

An ``optional`` bucket (rubric v3) is set aside for the whole group when too little
of it was recorded: its weight becomes 0 and the other buckets grow in proportion.
Its metric rows stay, so the page can say "No data yet".
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from .metrics_code import NO_PROJECT_REPOSITORIES, NO_RESOLVED_GIT_IDENTITY, MetricValue
from .rubric import Bucket, RoleRubric, RubricRules

RANK_EPSILON = 1e-9
GROUP_TOO_SMALL = "group_too_small"
NO_TEAM_DATA = "no_team_data"  # too few people in the group have this, or all have the same value
NO_MERGED_CODE = "no_merged_code"  # none of the rubric's needs_any_of metrics is above 0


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
    weights: Mapping[str, float]
    coverage: float
    overall_score: float | None
    status: str
    rank_in_group: int | None
    ranked_in_group: int | None
    status_reason: str | None = None  # why a member with insufficient_data is not ranked


def _finite(value: float | None, label: str) -> float | None:
    if value is None:
        return None
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{label} must be finite")
    return result


def scored_metric_keys(role_rubric: RoleRubric, excluded: Iterable[str] = ()) -> set[str]:
    """The metric keys a member with these excluded buckets must have a row for.

    The kept buckets come from T4.1's ``RoleRubric.effective_weights``, the same
    rule the metric steps use to skip an excluded bucket.
    """

    kept = role_rubric.effective_weights(excluded)
    return {metric.key for bucket in role_rubric.buckets if bucket.key in kept for metric in bucket.metrics}


def percentiles(values: Mapping[str, float | None], direction: str) -> dict[str, float | None]:
    """Average-rank percentiles (0-100) among the non-NULL values.

    Ties share the mean of the ranks they occupy, raw values are compared
    exactly, and lower-is-better metrics are flipped. NULL stays NULL and is
    never ranked last. With fewer than two values every percentile is NULL.
    """

    present = [value for value in values.values() if value is not None]
    n = len(present)
    result: dict[str, float | None] = {}
    for key, value in values.items():
        if value is None or n < 2:
            result[key] = None
            continue
        below = sum(other < value for other in present)
        equal = sum(other == value for other in present)
        rank = 1.0 + below + (equal - 1) / 2.0
        percentile = 100.0 * (rank - 1.0) / (n - 1)
        result[key] = 100.0 - percentile if direction == "lower_is_better" else percentile
    return result


def competition_ranks(scores: Mapping[str, float]) -> dict[str, int]:
    """Standard competition ranks (1, 2, 2, 4); scores within 1e-9 tie."""

    return {
        key: 1 + sum(other > score + RANK_EPSILON for other in scores.values())
        for key, score in scores.items()
    }


def _append_reason(reason: str | None, extra: str) -> str:
    if not reason:
        return extra
    if extra in reason.split(";"):
        return reason
    return f"{reason};{extra}"


def recorded_metrics(
    bucket: Bucket, members: Mapping[str, Mapping[str, MetricValue]]
) -> set[str]:
    """The bucket's metrics that can tell the group's members apart.

    At least half of the group needs a value, and the values must differ. Otherwise
    two people with a review request would be ranked on it and nobody else would.
    """

    recorded = set()
    for metric in bucket.metrics:
        values = [rows[metric.key].raw_value for rows in members.values()]
        present = [value for value in values if value is not None]
        if len(present) * 2 >= len(values) and len(set(present)) > 1:
            recorded.add(metric.key)
    return recorded


def _status_reason(
    rows: Mapping[str, MetricValue], missing_required: Iterable[Bucket], unproven: bool
) -> str | None:
    """The one thing to tell a member who is not ranked; None when it is only low coverage."""

    reasons = {row.missing_reason for row in rows.values()}
    for reason in (NO_PROJECT_REPOSITORIES, NO_RESOLVED_GIT_IDENTITY):
        if reason in reasons:
            return reason
    if unproven:
        return NO_MERGED_CODE
    for bucket in missing_required:
        return rows[bucket.metrics[0].key].missing_reason
    return None


def score_group(
    members: Mapping[str, Mapping[str, MetricValue]],
    role_rubric: RoleRubric,
    rules: RubricRules,
    excluded: Iterable[str] = (),
) -> dict[str, MemberScore]:
    """Score every member of one comparison group.

    ``members`` maps a member key to its metric rows by metric key. Each member
    must have exactly the rubric's metrics outside the excluded buckets: a
    missing row means an upstream step did not run, which is not the same as a
    NULL value with a reason, so it is an error.
    """

    excluded = tuple(sorted(set(excluded)))
    buckets = [bucket for bucket in role_rubric.buckets if bucket.key not in excluded]
    expected = scored_metric_keys(role_rubric, excluded)
    for member_key, rows in members.items():
        if set(rows) != expected:
            raise ValueError(
                f"member {member_key!r} metric rows {sorted(rows)} "
                f"do not match the rubric's {sorted(expected)}"
            )
        for metric_key, row in rows.items():
            if row.metric_key != metric_key:
                raise ValueError(f"{member_key}: row for {row.metric_key!r} filed as {metric_key!r}")
            _finite(row.raw_value, f"{member_key}.{metric_key}")

    unscored: set[str] = set()  # metrics of optional buckets this group has no data for
    set_aside: set[str] = set()
    for bucket in buckets:
        if not bucket.optional:
            continue
        recorded = recorded_metrics(bucket, members)
        if sum(metric.share for metric in bucket.metrics if metric.key in recorded) < 50:
            recorded = set()
            set_aside.add(bucket.key)
        unscored |= {metric.key for metric in bucket.metrics} - recorded
    # The parts that still count keep their size relative to each other.
    shared_out = role_rubric.effective_weights(excluded)
    counted = sum(weight for key, weight in shared_out.items() if key not in set_aside)
    weights = {key: 0.0 if key in set_aside else weight / counted for key, weight in shared_out.items()}

    metric_scores: dict[str, dict[str, MetricScore]] = {key: {} for key in members}
    for bucket in buckets:
        for metric in bucket.metrics:
            raw = {key: rows[metric.key].raw_value for key, rows in members.items()}
            group_size = sum(value is not None for value in raw.values())
            if metric.key in unscored:
                for key, value in raw.items():
                    metric_scores[key][metric.key] = MetricScore(
                        value, None, group_size, members[key][metric.key].missing_reason or NO_TEAM_DATA
                    )
                continue
            ranked = percentiles(raw, metric.direction)
            if rules.zero_scores_zero and metric.direction == "higher_is_better":
                ranked = {key: 0.0 if raw[key] == 0 and ranked[key] is not None else percentile
                          for key, percentile in ranked.items()}
            for key, value in raw.items():
                reason = members[key][metric.key].missing_reason
                if value is not None and group_size == 1:
                    reason = _append_reason(reason, GROUP_TOO_SMALL)
                metric_scores[key][metric.key] = MetricScore(
                    value, ranked[key], group_size, reason
                )

    bucket_scores: dict[str, dict[str, BucketScore]] = {}
    coverage: dict[str, float] = {}
    overall: dict[str, float | None] = {}
    status: dict[str, str] = {}
    reasons: dict[str, str | None] = {}
    for key, rows in members.items():
        per_bucket: dict[str, BucketScore] = {}
        for bucket in buckets:
            available = [
                (metric.share / 100.0, metric_scores[key][metric.key].percentile)
                for metric in bucket.metrics
                if metric_scores[key][metric.key].percentile is not None
            ]
            share_sum = sum(share for share, _ in available)
            score = (
                sum(share * percentile for share, percentile in available) / share_sum
                if available else None
            )
            per_bucket[bucket.key] = BucketScore(score, share_sum)
        bucket_scores[key] = per_bucket
        coverage[key] = sum(weights[b] * value.metric_coverage for b, value in per_bucket.items())
        present = [(weights[b], value.score) for b, value in per_bucket.items() if value.score is not None]
        overall[key] = (
            sum(weight * score for weight, score in present) / sum(weight for weight, _ in present)
            if present else None
        )
        missing_required = [b for b in buckets if b.required and per_bucket[b.key].score is None]
        unproven = bool(role_rubric.needs_any_of) and not any(
            (rows[metric_key].raw_value or 0) > 0
            for metric_key in role_rubric.needs_any_of if metric_key in rows
        )
        if len(members) < rules.min_group_size:
            status[key] = GROUP_TOO_SMALL
        elif (coverage[key] < rules.min_coverage or overall[key] is None
              or missing_required or unproven):
            status[key] = "insufficient_data"
            reasons[key] = _status_reason(rows, missing_required, unproven)
        else:
            status[key] = "ranked"

    ranked_scores = {key: overall[key] for key in members if status[key] == "ranked"}
    ranks = competition_ranks(ranked_scores)
    result = {}
    for key in members:
        is_ranked = status[key] == "ranked"
        result[key] = MemberScore(
            metrics=metric_scores[key],
            buckets=bucket_scores[key],
            weights=weights,
            coverage=coverage[key],
            overall_score=overall[key] if is_ranked else None,
            status=status[key],
            rank_in_group=ranks[key] if is_ranked else None,
            ranked_in_group=len(ranked_scores) if is_ranked else None,
            status_reason=reasons.get(key),
        )
    return result
