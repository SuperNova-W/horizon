from datetime import date

from pipeline.health_rubric import (
    WEIGHTS, band_score, combine_dimensions, compute_delivery, compute_flow,
    compute_ownership, compute_quality, compute_risk, risk_count,
    latest_complete_week_anchor,
)


def test_hand_scored_example_a_is_67_5():
    dimensions = [
        {"key": key, "weight": weight, "score": score, "missingReason": None, "measures": []}
        for key, weight, score in [("delivery",30,50),("flow",20,50),("quality",15,100),
                                   ("ownership",20,100),("risk",15,50)]
    ]
    assert combine_dimensions(dimensions) == {
        "rubricVersion": "project-health-v4", "score": 67.5, "status": "at_risk",
        "coverage": 1.0, "dimensions": dimensions,
    }


def test_hand_scored_example_b_is_55_percent_and_null_score():
    dimensions = [
        {"key":"delivery","weight":30,"score":None,"missingReason":"no_sow","measures":[]},
        {"key":"flow","weight":20,"score":50,"missingReason":None,"measures":[]},
        {"key":"quality","weight":15,"score":100,"missingReason":None,"measures":[]},
        {"key":"ownership","weight":20,"score":100,"missingReason":None,"measures":[]},
        {"key":"risk","weight":15,"score":None,"missingReason":"no_current_findings","measures":[]},
    ]
    result = combine_dimensions(dimensions)
    assert result["coverage"] == .55 and result["score"] is None
    assert result["status"] == "insufficient_data"


def test_threshold_edges():
    # v3 keeps the band edges; scores are continuous inside them (100, 50-99.9, below 50).
    assert band_score(0.8,"higher",(.8,.5)) == ("on_track",100)
    assert band_score(.5,"higher",(.8,.5)) == ("at_risk",50)
    assert band_score(.499,"higher",(.8,.5)) == ("off_track",49.9)
    assert band_score(.25,"higher",(.8,.5)) == ("off_track",25)
    assert band_score(4,"lower",(4,7),equality=(False,True)) == ("at_risk",99.9)
    assert band_score(7,"lower",(4,7),equality=(False,True)) == ("at_risk",50)
    assert band_score(7.01,"lower",(4,7),equality=(False,True)) == ("off_track",49.9)
    assert band_score(14,"lower",(4,7),equality=(False,True)) == ("off_track",25)


def test_delivery_boundaries_and_gap_count():
    today=date(2026,11,8)
    tasks=[{"today":today,"due_date":date(2026,11,8),"evidence_state":"supported","completion":"not_done"} for _ in range(8)]
    tasks += [{"today":today,"due_date":date(2026,11,7),"evidence_state":"none","completion":"not_done"} for _ in range(2)]
    result=compute_delivery(tasks=tasks,has_sow=True)
    # Supported share .8 is on track (100); a .2 gap is in the at-risk band (66.7); v3 averages them.
    assert result["measures"][1]["value"] == .2 and result["measures"][1]["band"] == "at_risk"
    assert result["measures"][1]["score"] == 66.7 and result["score"] == 83.3
    tasks += [{"today":today,"due_date":date(2026,11,7),"evidence_state":"none","completion":"not_done"}]
    gap = compute_delivery(tasks=tasks,has_sow=True)["measures"][1]
    assert gap["band"] == "off_track" and gap["score"] < 50


def test_delivery_counts_due_today_and_empty_sow_is_not_zero_evidence():
    today=date(2026,11,8)
    due_today={"today":today,"due_date":today,"evidence_state":"none","completion":"not_done"}
    assert compute_delivery(tasks=[due_today],has_sow=True)["measures"][0]["value"]==0
    assert compute_delivery(tasks=[],has_sow=True)["missingReason"]=="no_tasks_due"
    assert compute_delivery(tasks=[],has_sow=False)["missingReason"]=="no_sow"
    done_without_override={"today":today,"due_date":today,"evidence_state":"uncertain","completion":"done"}
    assert compute_delivery(tasks=[done_without_override],has_sow=True)["measures"][0]["value"]==0
    done_override={**done_without_override,"override_done":True}
    assert compute_delivery(tasks=[done_override],has_sow=True)["measures"][0]["value"]==1


def test_no_observation_week_anchor_excludes_partial_sunday():
    assert latest_complete_week_anchor(date(2026,11,14))==date(2026,11,2)
    assert latest_complete_week_anchor(date(2026,11,15))==date(2026,11,9)


def test_flow_nulls_active_zero_and_missing_activity():
    values={"median_open_pr_age_days":4.6,"median_time_to_first_review_hours":30,
            "prs_merged":3,"open_prs_end_of_week":6}
    result=compute_flow(values=values,prs_touched=6,active_contributors=4)
    # A 4.6-day median open PR age is just inside the at-risk band (90); the others are on track.
    assert result["measures"][0]["score"]==90 and result["score"]==97.5 and result["measures"][3]["value"]==1.5
    assert compute_flow(values=values,prs_touched=6,active_contributors=0)["measures"][3]["skippedReason"]=="no_active_contributors"
    assert compute_flow(values=values,prs_touched=2,active_contributors=None)["score"] is None


def test_quality_and_ownership_skip_semantics():
    quality=compute_quality(merged=3,approved_share=.9,changes_requested_share=.4)
    assert quality["score"]==100 and quality["measures"][1]["score"] is None
    few=compute_quality(merged=1,approved_share=0,changes_requested_share=None)
    assert few["score"] is None and few["missingReason"]=="too_few_merged_prs"
    assert few["measures"][0]["skippedReason"]=="too_few_merged_prs" and few["measures"][0]["value"]==0
    ownership=compute_ownership(top_owner_share=.9,former_member_line_share=.2,active_engineers=1,
        team_size_engineering=2,complete_source=True,has_members=True)
    assert ownership["measures"][0]["skippedReason"]=="small_team"
    assert ownership["measures"][2]["value"]==.5
    unavailable=compute_ownership(top_owner_share=None,former_member_line_share=None,active_engineers=None,
        team_size_engineering=4,complete_source=True,has_members=True)
    assert unavailable["score"] is None
    assert WEIGHTS["delivery"]==30


def test_risk_requires_real_rows_and_prior_publication():
    assert compute_risk(delta=1,current_finding_rows_exist=True,previous_published_count_exists=True)["score"]==50
    assert compute_risk(delta=0,current_finding_rows_exist=False,previous_published_count_exists=True)["score"] is None
    assert compute_risk(delta=0,current_finding_rows_exist=False,previous_published_count_exists=True,current_finding_state="no_sow")["missingReason"] == "no_sow"
    assert compute_risk(delta=0,current_finding_rows_exist=True,previous_published_count_exists=False)["score"] is None


def test_score_status_edges_and_exact_sixty_percent_coverage():
    def dimensions(scores):
        return [{"key":key,"weight":weight,"score":score,"missingReason":None if score is not None else "unavailable","measures":[]}
            for (key,weight),score in zip(WEIGHTS.items(),scores)]
    exact=combine_dimensions(dimensions([100,100,None,None,None]))
    assert exact["coverage"]==.5 and exact["score"] is None
    exactly_sixty=combine_dimensions(dimensions([100,None,100,None,100]))
    assert exactly_sixty["coverage"]==.6 and exactly_sixty["score"]==100
    at_75=combine_dimensions(dimensions([75,75,75,75,75]))
    assert at_75["score"]==75 and at_75["status"]=="on_track"
    at_50=combine_dimensions(dimensions([50,50,50,50,50]))
    assert at_50["score"]==50 and at_50["status"]=="at_risk"


def test_risk_counts_only_rule_based_warnings():
    assert risk_count(["info", "warning", "critical", "info"]) == 2
