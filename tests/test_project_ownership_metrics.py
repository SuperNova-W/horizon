from datetime import datetime, timedelta, timezone

import pytest

from pipeline.projects.metrics_ownership import (
    OWNERSHIP_METRIC_KEYS,
    compute_project_ownership_metrics,
)


AS_OF = datetime(2026, 11, 14, 12, tzinfo=timezone.utc)


def compute(*, projects=None, repositories=None, members=None, summaries=None, activities=None,
            source_runs=None, complete_pins=None, as_of=AS_OF):
    return compute_project_ownership_metrics(
        projects=projects if projects is not None else [{"project_pk": "p", "window_start": AS_OF.date()}],
        repositories=repositories if repositories is not None else [
            {"project_pk": "p", "organization": "club", "repository": "app"}],
        members=members or [], summaries=summaries or [], activities=activities or [],
        source_runs=source_runs if source_runs is not None else {"club/app": "r1"},
        complete_pins=complete_pins if complete_pins is not None else {
            "r1": {"organization": "club", "repository": "app", "status": "complete",
                   "completed_at": AS_OF - timedelta(minutes=1)}},
        as_of=as_of,
    )


def by_key(rows):
    assert len(rows) == len(OWNERSHIP_METRIC_KEYS)
    return {row.metric_key: row for row in rows}


def summary(pk, count, *, commit="c", file="f", eligible=True):
    return {"run_id": "r1", "organization": "club", "repository": "app",
            "authentik_user_pk": pk, "line_count": count, "eligible": eligible,
            "commit_sha": commit, "blamed_file_path": file}


def activity(pk, at, source="default_branch", delta=1):
    return {"organization": "club", "repository": "app", "authentik_user_pk": pk,
            "activity_at": at, "source": source, "eligible_lines_changed": delta}


def test_worked_values_use_total_lines_for_shares_and_resolved_lines_for_hhi():
    rows = by_key(compute(
        members=[{"project_pk": "p", "authentik_user_pk": pk, "roles": ["engineer"]}
                 for pk in ("a", "b")],
        summaries=[summary("a", 600), summary("b", 300, commit="d"),
                   summary("former", 50, commit="e"), summary(None, 50, commit="u")],
    ))
    assert rows["bus_factor_50"].value == 1
    assert rows["top_owner_share"].value == 0.6
    assert rows["ownership_hhi"].value == pytest.approx(181 / 361)
    assert rows["unresolved_identity_share"].value == 0.05
    assert rows["former_member_line_share"].value == 0.05


def test_tie_at_exactly_half_does_not_satisfy_strict_bus_threshold():
    rows = by_key(compute(summaries=[summary("a", 50), summary("b", 50, commit="b")]))
    assert rows["bus_factor_50"].value == 2
    rows = by_key(compute(summaries=[summary("a", 50), summary(None, 50, commit="u")]))
    assert rows["bus_factor_50"].value is None
    assert rows["bus_factor_50"].missing_reason == "too_many_unresolved"


def test_only_unresolved_lines_and_zero_lines_have_frozen_null_reasons():
    rows = by_key(compute(summaries=[summary(None, 8)]))
    assert rows["bus_factor_50"].missing_reason == "too_many_unresolved"
    assert rows["top_owner_share"].value == 0
    assert rows["ownership_hhi"].missing_reason == "no_resolved_lines"
    assert rows["unresolved_identity_share"].value == 1
    assert rows["former_member_line_share"].value == 0
    empty = by_key(compute())
    for key in ("bus_factor_50", "top_owner_share", "unresolved_identity_share",
                "former_member_line_share"):
        assert empty[key].value is None
        assert empty[key].missing_reason == "no_eligible_lines"
    assert empty["ownership_hhi"].missing_reason == "no_resolved_lines"


def test_activity_interval_source_rules_roster_intersection_and_pm_counting():
    lower = AS_OF - timedelta(days=14)
    members = [
        {"project_pk": "p", "authentik_user_pk": "engineer", "roles": ["engineer"]},
        {"project_pk": "p", "authentik_user_pk": "lead", "roles": ["tech_lead", "engineer"]},
        {"project_pk": "p", "authentik_user_pk": "pm", "roles": ["project_manager"]},
        {"project_pk": "p", "authentik_user_pk": "inactive", "roles": ["tech_lead"]},
    ]
    rows = by_key(compute(members=members, activities=[
        activity("engineer", lower),
        activity("engineer", AS_OF),
        activity("lead", AS_OF + timedelta(seconds=1)),
        activity("pm", AS_OF, delta=0),
        activity("pm", AS_OF, source="pr_branch", delta=None),
        activity("other", AS_OF),
        activity("inactive", AS_OF, delta=0),
    ]))
    assert rows["active_contributors"].value == 2
    assert rows["team_size_engineering"].value == 3
    assert rows["active_engineers"].value == 1


def test_missing_pin_nulls_seven_source_metrics_but_keeps_roster_size():
    rows = by_key(compute(
        members=[{"project_pk": "p", "authentik_user_pk": "e", "roles": ["engineer"]}],
        source_runs={}, complete_pins={},
    ))
    for key in set(OWNERSHIP_METRIC_KEYS) - {"team_size_engineering"}:
        assert rows[key].value is None
        assert rows[key].missing_reason == "source_unavailable"
    assert rows["team_size_engineering"].value == 1


def test_empty_repository_scope_is_known_zero_not_missing():
    rows = by_key(compute(repositories=[], source_runs={}, complete_pins={}))
    assert rows["team_size_engineering"].value == 0
    assert rows["active_contributors"].value == 0
    assert rows["bus_factor_50"].missing_reason == "no_eligible_lines"


@pytest.mark.parametrize("proof", [
    {"organization": "club", "repository": "other", "status": "complete",
     "completed_at": AS_OF - timedelta(seconds=1)},
    {"organization": "club", "repository": "app", "status": "running",
     "completed_at": AS_OF - timedelta(seconds=1)},
    {"organization": "club", "repository": "app", "status": "complete",
     "completed_at": AS_OF + timedelta(seconds=1)},
])
def test_invalid_supplied_source_pins_fail(proof):
    with pytest.raises(ValueError, match="pinned source run"):
        compute(complete_pins={"r1": proof})


def test_ineligible_summary_lines_are_not_added():
    rows = by_key(compute(summaries=[summary("a", 100, eligible=False)]))
    assert rows["top_owner_share"].missing_reason == "no_eligible_lines"
    assert rows["top_owner_share"].evidence["eligible_summary_rows"] == 0
    assert rows["top_owner_share"].evidence["eligible_total_lines"] == 0


def test_eligible_summary_evidence_excludes_ineligible_pinned_rows():
    rows = by_key(compute(summaries=[summary("a", 10), summary("a", 100, commit="ignored", eligible=False)]))
    assert rows["top_owner_share"].evidence["eligible_summary_rows"] == 1
    assert rows["top_owner_share"].evidence["eligible_total_lines"] == 10


def test_current_week_is_new_york_monday_across_dst():
    # 2026-03-08 is the spring DST transition; local Sunday maps to its Monday week.
    as_of = datetime(2026, 3, 8, 6, 30, tzinfo=timezone.utc)
    proof = {"r1": {"organization": "club", "repository": "app", "status": "complete",
                    "completed_at": as_of - timedelta(seconds=1)}}
    rows = compute(projects=[{"project_pk": "p", "window_start": as_of.date()}],
                   as_of=as_of, complete_pins=proof)
    assert {row.week_start.isoformat() for row in rows} == {"2026-03-02"}
