import json
import math
from pathlib import Path

import pytest

from pipeline.ranking.metrics_code import MetricValue
from pipeline.ranking.rubric import Bucket, Metric, RoleRubric, RubricRules, load_rubric
from pipeline.ranking.scoring import competition_ranks, score_group
from pipeline.ranking.read_models import public_explanation, public_metric_evidence

FIXTURE = Path(__file__).parent / "fixtures" / "ranking_worked_example.json"


def _metric_rows(raw_values, rubric):
    keys = [metric.key for bucket in rubric.buckets for metric in bucket.metrics]
    result = {}
    for member, values in raw_values.items():
        rows = {}
        for key in keys:
            value = values[key]
            if isinstance(value, dict):
                raw, reason = value["raw"], value["reason"]
            else:
                raw, reason = value, None
            rows[key] = MetricValue(key, raw, reason, {})
        result[member] = rows
    return result


def test_worked_example_matches_every_metric_bucket_coverage_and_rank():
    fixture = json.loads(FIXTURE.read_text())
    loaded = load_rubric("v1")
    scores = score_group(
        _metric_rows(fixture["members"], loaded.rubric.roles[fixture["role"]]),
        loaded.rubric.roles[fixture["role"]], loaded.rubric.rules,
    )
    expected = fixture["expected"]
    for metric_key, values in expected["percentiles"].items():
        for member, percentile in values.items():
            assert scores[member].metrics[metric_key].percentile == pytest.approx(percentile, abs=1e-12)
    for metric_key, group_size in expected["group_sizes"].items():
        for member in scores:
            assert scores[member].metrics[metric_key].group_size == group_size
    for member, reasons in expected["missing_reasons"].items():
        for metric_key, reason in reasons.items():
            assert scores[member].metrics[metric_key].missing_reason == reason
    for member, buckets in expected["buckets"].items():
        for bucket_key, value in buckets.items():
            actual = scores[member].buckets[bucket_key].score
            assert actual == pytest.approx(value, abs=1e-12) if value is not None else actual is None
            assert scores[member].buckets[bucket_key].metric_coverage == pytest.approx(
                expected["bucket_coverage"][member][bucket_key], abs=1e-12
            )
    for member in scores:
        assert scores[member].coverage == pytest.approx(expected["coverage"][member], abs=1e-12)
        assert scores[member].overall_score == pytest.approx(expected["overall"][member], abs=1e-12)
        assert scores[member].rank_in_group == expected["rank"][member]
        assert scores[member].ranked_in_group == 4
        assert scores[member].status == "ranked"
    assert scores["D"].metrics["verified_completion"].missing_reason == "no_owned_tasks"
    assert scores["D"].metrics["end_loading"].missing_reason == "semester_not_finished"
    assert scores["D"].buckets["delivery"].metric_coverage == 0


def _one_bucket_rubric(*shares):
    metrics = tuple(
        Metric(key=f"m{i}", label=f"M{i}", unit="ratio", share=share,
               direction="higher_is_better")
        for i, share in enumerate(shares)
    )
    return RoleRubric(comparison_group="project", buckets=(
        Bucket(key="b", label="B", weight=100, metrics=metrics),
    ))


def _simple_values(member_values, rubric):
    return {
        member: {
            f"m{i}": MetricValue(f"m{i}", value, None if value is not None else "missing", {})
            for i, value in enumerate(values)
        }
        for member, values in member_values.items()
    }


def test_group_size_one_keeps_null_percentiles_and_adds_reason_once():
    rubric = load_rubric("v1").rubric
    role = rubric.roles["engineer"]
    rows = _metric_rows({"solo": {metric.key: 1 for bucket in role.buckets for metric in bucket.metrics}}, role)
    result = score_group(rows, role, rubric.rules)["solo"]
    assert result.status == "group_too_small"
    assert result.overall_score is None
    assert result.rank_in_group is None and result.ranked_in_group is None
    for metric in result.metrics.values():
        assert metric.percentile is None
        assert metric.group_size == 1
        assert metric.missing_reason == "group_too_small"
    retried = score_group({"solo": {key: MetricValue(key, m.raw_value, m.missing_reason, {})
                                      for key, m in result.metrics.items()}}, role, rubric.rules)["solo"]
    assert all(m.missing_reason == "group_too_small" for m in retried.metrics.values())


@pytest.mark.parametrize(("coverage", "status"), [(0.5999, "insufficient_data"), (0.60, "ranked")])
def test_coverage_gate_is_strictly_below_threshold(coverage, status):
    rubric = _one_bucket_rubric(coverage * 100, (1 - coverage) * 100)
    rows = _simple_values({"a": [1, None], "b": [2, None]}, rubric)
    result = score_group(rows, rubric, RubricRules(min_coverage=0.60, min_group_size=2))
    assert result["a"].coverage == pytest.approx(coverage)
    assert result["a"].status == status
    assert result["a"].overall_score is None if status != "ranked" else result["a"].overall_score == 0


def test_raw_ties_are_exact_while_overall_competition_ties_use_epsilon():
    rubric = _one_bucket_rubric(100)
    rows = _simple_values({"a": [1], "b": [1], "c": [1 + 1e-12]}, rubric)
    scores = score_group(rows, rubric, RubricRules(min_coverage=0, min_group_size=2))
    assert scores["a"].metrics["m0"].percentile == pytest.approx(25)
    assert scores["b"].metrics["m0"].percentile == pytest.approx(25)
    assert scores["c"].metrics["m0"].percentile == 100
    assert competition_ranks({"first": 100, "near": 100 - 1e-12, "next": 50}) == {
        "first": 1, "near": 1, "next": 3,
    }


def test_competition_ranks_skip_after_tie():
    assert competition_ranks({"a": 10, "b": 8, "c": 8, "d": 1}) == {
        "a": 1, "b": 2, "c": 2, "d": 4,
    }


def test_empty_group_and_missing_expected_rows_are_explicit():
    loaded = load_rubric("v1")
    assert score_group({}, loaded.rubric.roles["engineer"], loaded.rubric.rules) == {}
    with pytest.raises(ValueError, match="missing metric rows"):
        score_group({"a": {}}, loaded.rubric.roles["engineer"], loaded.rubric.rules)
    small = _one_bucket_rubric(100)
    invalid = {
        "a": {"m0": MetricValue("m0", None, None, {})},
        "b": {"m0": MetricValue("m0", 1, None, {})},
    }
    with pytest.raises(ValueError, match="NULL without a missing reason"):
        score_group(invalid, small, RubricRules(min_coverage=0, min_group_size=2))


def test_non_finite_raw_inputs_are_rejected():
    rubric = _one_bucket_rubric(100)
    rows = _simple_values({"a": [math.inf], "b": [1]}, rubric)
    with pytest.raises(ValueError, match="finite"):
        score_group(rows, rubric, RubricRules(min_coverage=0, min_group_size=2))


def test_public_evidence_is_allowlisted_at_each_nesting_level():
    evidence = {
        "repositories": ["org/repo", "secret@example.test"],
        "run_ids": {"org/repo": "run-123", "contact@example.test": "secret"},
        "contribution_rows": 4,
        "respondent_email": "secret@example.test",
        "nested": {"safe": "leak", "email": "secret@example.test"},
    }
    assert public_metric_evidence("files_majority_owned", evidence) == {
        "repositories": ["org/repo"], "run_ids": {"org/repo": "run-123"}, "contribution_rows": 4,
    }


def test_public_pr_urls_must_match_canonical_structured_identity():
    valid = {"organization":"org", "repository":"repo", "number":12,
             "url":"https://gitea.example/org/repo/pulls/12"}
    urls = [
        "https://gitea.example/org/repo/private.sentinel@example.test",
        "https://gitea.example/org/repo/pulls/12%2Fprivate.sentinel%40example.test",
        "https://private.sentinel@example.test@gitea.example/org/repo/pulls/12",
        "https://gitea.example/other/repo/pulls/12",
        "https://gitea.example/org/other/pulls/12",
        "https://gitea.example/org/repo/pulls/99",
        "https://gitea.example:99999/org/repo/pulls/12",
        "https://[::1/org/repo/pulls/12",
    ]
    evidence = {"pr_numbers":[12], "pr_refs":[valid] + [
        {"organization":"org", "repository":"repo", "number":12, "url":url} for url in urls
    ]}
    assert public_metric_evidence("prs_reviewed", evidence) == {
        "pr_numbers":[12], "pr_refs":[valid]
    }


def test_public_explanation_drops_unexpected_private_fields():
    explanation, notes = public_explanation({
        "summary": "Evidence-based summary", "data_gaps": [], "model": "fixture", "generated": False,
        "respondent_email": "secret@example.test", "raw_answers": ["secret"],
        "bucket_notes": {"delivery": "Short note", "secret@example.test": "private"},
    })
    assert explanation is not None
    assert explanation.model_dump(mode="json", by_alias=True) == {
        "summary": "Evidence-based summary", "dataGaps": [], "model": "fixture", "generated": False,
    }
    assert notes == {"delivery": "Short note"}


def test_engineer_groups_are_project_local_and_tech_lead_group_is_club_wide():
    loaded = load_rubric("v1")
    engineer_role = loaded.rubric.roles["engineer"]
    engineer_rows = _metric_rows({"person": {metric.key: 1 for bucket in engineer_role.buckets for metric in bucket.metrics}}, engineer_role)
    assert score_group(engineer_rows, engineer_role, loaded.rubric.rules)["person"].status == "group_too_small"
    club_role = loaded.rubric.roles["tech_lead"]
    club_rows = {name: {metric.key: MetricValue(metric.key, float(index), None, {})
                        for bucket in club_role.buckets for metric in bucket.metrics}
                 for index, name in enumerate(("lead-a", "lead-b"))}
    club = score_group(club_rows, club_role, loaded.rubric.rules)
    assert club["lead-a"].status == club["lead-b"].status == "ranked"
    assert club["lead-b"].rank_in_group == 1 and club["lead-a"].rank_in_group == 2
