from datetime import date, datetime, timedelta, timezone
from dagster import Failure
import pytest
from pipeline.projects.risk import calculate_flags, latest_complete_review_medians, overdue_flag, local_today
from pipeline.projects.publish_projects_asset import _public_risk_evidence


def test_review_rule_excludes_current_partial_week_even_on_sunday():
    weeks=[date(2026,11,2),date(2026,11,9),date(2026,11,16)]
    rows=list(zip(weeks,[80.0,81.0,99.0]))
    assert latest_complete_review_medians(rows,date(2026,11,22))==[80.0,81.0]
    assert latest_complete_review_medians(rows,date(2026,11,23))==[81.0,99.0]


def test_public_risk_evidence_allows_only_named_two_week_numeric_series():
    evidence={"complete_week_medians_hours":[73.0,96.0],"threshold_hours":72}
    assert _public_risk_evidence("review_bottleneck",evidence)==evidence
    for invalid in ([73.0], [73.0,True], [73.0,float('nan')], {"private":"leak"}):
        with pytest.raises(Failure):
            _public_risk_evidence("review_bottleneck",{
                "complete_week_medians_hours":invalid,"threshold_hours":72})


def test_overdue_strict_quarter_and_count_boundaries():
    assert overdue_flag(due_count=4,overdue_count=1)["severity"]=="warning"
    assert overdue_flag(due_count=4,overdue_count=2)["severity"]=="critical"
    assert overdue_flag(due_count=8,overdue_count=2)["severity"]=="warning"
    assert overdue_flag(due_count=0,overdue_count=0) is None
    assert overdue_flag(due_count=5,overdue_count=3)["severity"]=="critical"


def test_no_sow_and_no_recent_merge_threshold_days():
    base=dict(as_of=datetime(2026,11,22,12,tzinfo=timezone.utc),window_start=date(2026,11,1),has_sow=False,
        due_count=0,overdue_count=0,merged_at=[],last_two_complete_review_medians=None,
        bus_factor_50=None,team_size_engineering=0,unresolved_identity_share=None)
    keys={f["flag_key"] for f in calculate_flags(**base)}
    assert {"no_sow","no_recent_merges"} <= keys
    base["as_of"]=datetime(2026,11,21,12,tzinfo=timezone.utc)
    assert "no_sow" not in {f["flag_key"] for f in calculate_flags(**base)}


def test_review_owner_and_identity_thresholds():
    base=dict(as_of=datetime(2026,11,1,12,tzinfo=timezone.utc),window_start=date(2026,11,1),has_sow=True,
        due_count=0,overdue_count=0,merged_at=None,last_two_complete_review_medians=[72.01,73],
        bus_factor_50=1,team_size_engineering=3,unresolved_identity_share=.2001)
    flags=calculate_flags(**base)
    assert {f["flag_key"] for f in flags}=={"review_bottleneck","single_owner","unresolved_identities"}
    assert all(f["message"].endswith(".") for f in flags)


def test_no_sow_day_21_and_no_merge_day_14_strict_start_boundary():
    as_of=datetime(2026,11,15,17,tzinfo=timezone.utc)  # noon in New York
    base=dict(as_of=as_of,window_start=date(2026,11,1),has_sow=False,due_count=0,overdue_count=0,
        merged_at=[],last_two_complete_review_medians=None,bus_factor_50=None,
        team_size_engineering=0,unresolved_identity_share=None)
    keys={item["flag_key"] for item in calculate_flags(**base)}
    assert "no_recent_merges" in keys  # day 14 is eligible
    assert "no_sow" not in keys  # day 14 is too early
    base["as_of"]=datetime(2026,11,22,17,tzinfo=timezone.utc)
    keys={item["flag_key"] for item in calculate_flags(**base)}
    assert {"no_sow","no_recent_merges"} <= keys  # day 21
    base["has_sow"]=None
    assert "no_sow" not in {item["flag_key"] for item in calculate_flags(**base)}
    base["merged_at"]=None
    assert "no_recent_merges" not in {item["flag_key"] for item in calculate_flags(**base)}


def test_merge_window_uses_merge_time_and_is_open_closed():
    as_of=datetime(2026,11,15,17,tzinfo=timezone.utc)
    old_created_but_recent_merge=as_of-timedelta(days=1)
    assert local_today(datetime(2026,11,1,3,59,tzinfo=timezone.utc))==date(2026,10,31)
    base=dict(as_of=as_of,window_start=date(2026,10,1),has_sow=True,due_count=0,overdue_count=0,
        last_two_complete_review_medians=None,bus_factor_50=None,team_size_engineering=0,
        unresolved_identity_share=None)
    base["merged_at"]=[old_created_but_recent_merge]
    assert "no_recent_merges" not in {item["flag_key"] for item in calculate_flags(**base)}
    base["merged_at"]=[as_of-timedelta(days=14)]
    assert "no_recent_merges" in {item["flag_key"] for item in calculate_flags(**base)}
