from datetime import date, datetime, timezone

from pipeline.ranking.metrics_code import compute_code_and_tenure_metrics


def metric_map(**kwargs):
    rows = compute_code_and_tenure_metrics(**kwargs)
    return {row.metric_key: row for row in rows}


def test_t42_three_members_two_repositories_code_consistency_tenure_and_missing_reasons():
    repos = [dict(organization="org-a", repository="api"), dict(organization="org-b", repository="api")]
    runs = {"org-a/api": "r1", "org-b/api": "r2"}
    as_of = datetime(2026, 11, 8, 17, tzinfo=timezone.utc)
    summary = [
        dict(run_id="r1", organization="org-a", repository="api", commit_sha="c1", authentik_user_pk="a", eligible=True),
        dict(run_id="r1", organization="org-a", repository="api", commit_sha="c1", authentik_user_pk="a", eligible=True),
        dict(run_id="r1", organization="org-a", repository="api", commit_sha="c2", authentik_user_pk="a", eligible=True),
        dict(run_id="r2", organization="org-b", repository="api", commit_sha="c9", authentik_user_pk="a", eligible=True),
        dict(run_id="r1", organization="org-a", repository="api", commit_sha="docs", authentik_user_pk="b", eligible=False),
        dict(run_id="r1", organization="org-a", repository="api", commit_sha="uneligible-c", authentik_user_pk="c", eligible=False),
        dict(run_id="r-old", organization="org-a", repository="api", commit_sha="unpinned-c", authentik_user_pk="c", eligible=True),
    ]
    contributions = [dict(run_id="r1", organization="org-a", repository="api", authentik_user_pk="a", majority_owned_files=2, non_boundary_surviving_lines=15), dict(run_id="r2", organization="org-b", repository="api", authentik_user_pk="a", majority_owned_files=1, non_boundary_surviving_lines=7)]
    activities = []
    for week, user in zip((36, 37, 40, 41, 45), ("a", "a", "a", "a", "a")):
        activities.append(dict(organization="org-a", repository="api", authentik_user_pk=user, activity_at=datetime.fromisocalendar(2026, week, 2).replace(tzinfo=timezone.utc), source="pr_branch", eligible_lines_changed=None))
    activities += [
        dict(organization="org-a", repository="api", authentik_user_pk="a", activity_at=datetime(2026, 11, 9, tzinfo=timezone.utc), source="pr_branch", eligible_lines_changed=None),
        dict(organization="org-a", repository="api", authentik_user_pk="c", activity_at=datetime(2026, 11, 8, 20, tzinfo=timezone.utc), source="pr_branch", eligible_lines_changed=None),
        dict(organization="org-a", repository="api", authentik_user_pk="b", activity_at=datetime(2026, 11, 1, tzinfo=timezone.utc), source="default_branch", eligible_lines_changed=0),
    ]
    commits = [dict(organization="org-a", repository="api", authentik_user_pk="a", authored_at=datetime(2026, 12, 1, tzinfo=timezone.utc), eligible_lines_added=100, on_default_branch=True), dict(organization="org-b", repository="api", authentik_user_pk="a", authored_at=datetime(2026, 10, 1, tzinfo=timezone.utc), eligible_lines_added=300, on_default_branch=True)]
    base = dict(repositories=repos, source_runs=runs, contributions=contributions, blame_summaries=summary, activities=activities, commits=commits, as_of=as_of)
    common_member = dict(project_pk="p", window_start=date(2026, 8, 31), window_end=date(2026, 12, 11), tenure_semesters=3)
    a = metric_map(member={**common_member, "authentik_user_pk": "a", "role": "engineer"}, team_member_pks={"a", "b"}, **base)
    assert a["files_majority_owned"].raw_value == 3
    assert a["non_boundary_lines"].raw_value == 22
    assert a["non_boundary_lines"].evidence["log1p"] > 3.13
    assert a["surviving_commits"].raw_value == 3  # same as the Scope fixture: duplicate-file c1 counts once.
    assert a["active_week_ratio"].raw_value == .5  # ISO week 36–45 includes partial ends
    assert a["active_week_ratio"].evidence["active_weeks"] == ["2026-W36", "2026-W37", "2026-W40", "2026-W41", "2026-W45"]
    final = metric_map(member={**common_member, "authentik_user_pk": "a", "role": "engineer"}, team_member_pks={"a", "b"}, **{**base, "as_of": datetime(2026, 12, 12, tzinfo=timezone.utc)})
    assert final["end_loading"].raw_value == .25  # late window begins Nov 21 inclusive
    assert a["tenure_semesters"].raw_value == 3

    b = metric_map(member={**common_member, "authentik_user_pk": "b", "role": "engineer"}, team_member_pks={"a", "b"}, **base)
    assert b["files_majority_owned"].raw_value == 0 and b["surviving_commits"].raw_value == 0
    assert b["active_week_ratio"].raw_value == 0  # identity is present despite docs-only/lockfile-only work
    assert b["end_loading"].missing_reason == "semester_not_finished"
    b_final = metric_map(member={**common_member, "authentik_user_pk": "b", "role": "engineer"}, team_member_pks={"a", "b"}, **{**base, "as_of": datetime(2026, 12, 12, tzinfo=timezone.utc)})
    assert b_final["end_loading"].missing_reason == "no_eligible_lines"

    c = metric_map(member={**common_member, "authentik_user_pk": "c", "role": "engineer"}, team_member_pks={"a", "b", "c"}, **base)
    assert all(c[key].missing_reason == "no_resolved_git_identity" for key in ("files_majority_owned", "non_boundary_lines", "surviving_commits"))
    assert c["active_week_ratio"].missing_reason == "no_resolved_git_identity"
    assert c["end_loading"].missing_reason == "semester_not_finished"


def test_t42_team_end_loading_partial_year_iso_week_and_real_window_end():
    member = dict(authentik_user_pk="tl", project_pk="p", role="tech_lead", window_start=date(2026, 12, 28), window_end=date(2027, 1, 12), tenure_semesters=2)
    repos = [dict(organization="org", repository="shared")]
    common = dict(member=member, team_member_pks={"tl", "eng"}, repositories=repos, source_runs={"org/shared": "r"}, contributions=[], blame_summaries=[], activities=[], as_of=datetime(2026, 12, 30, tzinfo=timezone.utc), commits=[])
    year_boundary = metric_map(member={**member, "authentik_user_pk": "eng", "role": "engineer"}, team_member_pks={"tl", "eng"}, repositories=repos, source_runs={"org/shared": "r"}, contributions=[], blame_summaries=[], activities=[dict(organization="org", repository="shared", authentik_user_pk="eng", activity_at=datetime(2026, 12, 29, tzinfo=timezone.utc), source="pr_branch", eligible_lines_changed=None), dict(organization="org", repository="shared", authentik_user_pk="eng", activity_at=datetime(2027, 1, 4, 12, tzinfo=timezone.utc), source="pr_branch", eligible_lines_changed=None)], commits=[], as_of=datetime(2027, 1, 13, tzinfo=timezone.utc))
    assert year_boundary["active_week_ratio"].raw_value == 2 / 3  # W53, W01 and the partial W02
    assert year_boundary["active_week_ratio"].evidence["active_weeks"] == ["2026-W53", "2027-W01"]
    partial = metric_map(**common)
    assert partial["team_end_loading"].missing_reason == "semester_not_finished"
    common["as_of"] = datetime(2027, 1, 13, tzinfo=timezone.utc)
    common["commits"] = [dict(organization="org", repository="shared", authentik_user_pk="eng", authored_at=datetime(2026, 12, 29, tzinfo=timezone.utc), eligible_lines_added=4, on_default_branch=True)]
    complete = metric_map(**common)
    assert complete["team_end_loading"].raw_value == 1
    assert complete["team_end_loading"].evidence["late_window_start"] == "2026-12-23"
    assert "active_week_ratio" not in complete and "surviving_commits" not in complete


def test_t42_end_loading_uses_exact_as_of_and_inclusive_21_day_window_for_member_and_team():
    as_of = datetime(2026, 12, 11, 17, tzinfo=timezone.utc)
    base = dict(organization="org", repository="api", on_default_branch=True)
    commits = [
        dict(base, authentik_user_pk="u", authored_at=datetime(2026, 10, 1, 12, tzinfo=timezone.utc), eligible_lines_added=100),
        dict(base, authentik_user_pk="u", authored_at=datetime(2026, 11, 20, 12, tzinfo=timezone.utc), eligible_lines_added=300),
        dict(base, authentik_user_pk="u", authored_at=datetime(2026, 11, 21, 12, tzinfo=timezone.utc), eligible_lines_added=100),
        dict(base, authentik_user_pk="u", authored_at=datetime(2026, 12, 11, 16, tzinfo=timezone.utc), eligible_lines_added=100),
        dict(base, authentik_user_pk="u", authored_at=datetime(2026, 12, 11, 18, tzinfo=timezone.utc), eligible_lines_added=800),
        dict(base, authentik_user_pk="u", authored_at=datetime(2026, 12, 5, 12, tzinfo=timezone.utc), eligible_lines_added=900, on_default_branch=False),
        dict(base, authentik_user_pk="outside", authored_at=datetime(2026, 12, 5, 12, tzinfo=timezone.utc), eligible_lines_added=1000),
        dict(base, authentik_user_pk="u", authored_at=datetime(2026, 7, 31, 12, tzinfo=timezone.utc), eligible_lines_added=500),
    ]
    common = dict(repositories=[dict(organization="org", repository="api")], source_runs={"org/api": "r"}, contributions=[], blame_summaries=[], activities=[], commits=commits, as_of=as_of)
    engineer = metric_map(member=dict(authentik_user_pk="u", project_pk="p", role="engineer", window_start=date(2026, 8, 31), window_end=date(2026, 12, 11), tenure_semesters=1), team_member_pks={"u"}, **common)
    assert engineer["end_loading"].raw_value == 1 / 3  # Nov 20 is early; Nov 21 and Dec 11 are late; 18Z is after as_of.
    tech_lead = metric_map(member=dict(authentik_user_pk="lead", project_pk="p", role="tech_lead", window_start=date(2026, 8, 31), window_end=date(2026, 12, 11), tenure_semesters=1), team_member_pks={"u", "lead"}, **common)
    assert tech_lead["team_end_loading"].raw_value == 1 / 3


def test_t42_compute_rejects_naive_as_of_or_source_timestamps():
    import pytest

    args = dict(member=dict(authentik_user_pk="u", project_pk="p", role="engineer", window_start=date(2026, 8, 31), window_end=date(2026, 12, 11), tenure_semesters=1), team_member_pks={"u"}, repositories=[], source_runs={}, contributions=[], blame_summaries=[], activities=[], commits=[], as_of=datetime(2026, 12, 12))
    with pytest.raises(ValueError, match="timezone-aware"):
        compute_code_and_tenure_metrics(**args)
    args["as_of"] = datetime(2026, 12, 12, tzinfo=timezone.utc)
    args["commits"] = [dict(organization="org", repository="api", authentik_user_pk="u", authored_at=datetime(2026, 12, 11), eligible_lines_added=10, on_default_branch=True)]
    args["repositories"] = [dict(organization="org", repository="api")]
    with pytest.raises(ValueError, match="timezone-aware"):
        compute_code_and_tenure_metrics(**args)
