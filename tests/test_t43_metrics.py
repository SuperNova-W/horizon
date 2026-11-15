from datetime import date, datetime
from zoneinfo import ZoneInfo

from pipeline.commit_log_parser import parse_coauthor_trailers_from_message, parse_coauthor_trailers_with_counts
from pipeline.ranking.metrics_reviews import compute_review_metrics
from pipeline.ranking.metrics_survey import compute_survey_metrics
from pipeline.ranking.read_models import public_metric_evidence

NY = ZoneInfo("America/New_York")
E = datetime(2026, 11, 8, 18, tzinfo=NY)


def test_t43_shared_coauthor_parser_handles_mixed_case_multiple_and_deduped_trailers():
    trailers = parse_coauthor_trailers_from_message(
        "subject\nCo-Authored-By: Alice Example <alice@example.test>\n"
        "co-authored-by: Bob Example <bob@example.test>\n"
        "CO-AUTHORED-BY: Alice Again <alice@example.test>\n"
        "Co-Authored-By: malformed"
    )
    assert [(trailer.name, trailer.email) for trailer in trailers] == [
        ("Alice Example", "alice@example.test"),
        ("Bob Example", "bob@example.test"),
    ]
    extracted, malformed, duplicate = parse_coauthor_trailers_with_counts(
        "Co-Authored-By: no email\nCO-AUTHORED-BY: Alice <alice@example.test>\n"
        "Co-Authored-By: Another Alice <alice@example.test>"
    )
    assert len(extracted) == 1 and malformed == 1 and duplicate == 1


def test_t43_public_pr_evidence_keeps_only_canonical_full_pr_references():
    evidence = {"request_count": 1, "pr_numbers": [12, -1], "pr_refs": [
        {"organization": "org", "repository": "repo", "number": 12,
         "url": "https://gitea.example/org/repo/pulls/12"},
        {"organization": "org", "repository": "other", "number": 99,
         "url": "https://gitea.example/org/other/pulls/12"},
    ], "respondent_pk": "private-person"}
    assert public_metric_evidence("review_turnaround_hours", evidence) == {
        "request_count": 1,
        "pr_numbers": [12],
        "pr_refs": [{"organization": "org", "repository": "repo", "number": 12,
                     "url": "https://gitea.example/org/repo/pulls/12"}],
    }


def _pr(number, author="a", *, created=(2026, 11, 1), merged=False, merged_at=None):
    return {"organization": "org", "repository": "one", "number": number,
            "author_pk": author, "author_login": author, "created_at": datetime(*created, tzinfo=NY),
            "merged": merged, "merged_at": merged_at}


def _review(number, when, pk="b", state="APPROVED", login=None):
    return {"organization": "org", "repository": "one", "pr_number": number,
            "reviewer_pk": pk, "reviewer_login": login or pk,
            "state": state, "submitted_at": when}


def test_t43_turnaround_median_censors_unanswered_and_ignores_pending_self_and_after_asof():
    member = {"authentik_user_pk": "b", "username": "Bee", "project_pk": "p", "role": "engineer",
              "window_start": date(2026, 11, 2), "window_end": date(2026, 11, 8)}
    prs = [_pr(12), _pr(15), _pr(20), _pr(18, "b"), _pr(21), _pr(22, None)]
    prs[-1]["author_login"] = "bEE"
    reviews = [_review(12, datetime(2026, 11, 2, 16, tzinfo=NY)),
               _review(15, datetime(2026, 11, 5, 9, tzinfo=NY)),
               _review(20, datetime(2026, 11, 8, 19, tzinfo=NY)),
               _review(20, datetime(2026, 11, 8, 17, tzinfo=NY), state="PENDING"),
               _review(18, datetime(2026, 11, 4, 10, tzinfo=NY)),
               _review(21, datetime(2026, 11, 4, 10, tzinfo=NY), pk=None, login="b"),
               _review(22, datetime(2026, 11, 4, 10, tzinfo=NY), login="Bee"),
               _review(12, datetime(2026, 11, 4, 10, tzinfo=NY), state="DISMISSED")]
    requests = [{"organization": "org", "repository": "one", "pr_number": 12, "requested_pk": "b", "requested_at": datetime(2026, 11, 2, 10, tzinfo=NY)},
                {"organization": "org", "repository": "one", "pr_number": 15, "requested_pk": "b", "requested_at": datetime(2026, 11, 3, 9, tzinfo=NY)},
                {"organization": "org", "repository": "one", "pr_number": 20, "requested_pk": "b", "requested_at": datetime(2026, 11, 7, 12, tzinfo=NY)},
                {"organization": "org", "repository": "one", "pr_number": 18, "requested_pk": "b", "requested_at": datetime(2026, 11, 4, 9, tzinfo=NY)},
                {"organization": "org", "repository": "one", "pr_number": 22, "requested_pk": "b", "requested_at": datetime(2026, 11, 4, 9, tzinfo=NY)}]
    values = {v.metric_key: v for v in compute_review_metrics(member=member, project_members=[{"authentik_user_pk": "a", "roles": ["engineer"]}, {"authentik_user_pk": "b", "roles": ["engineer"]}], repositories=[{"organization": "org", "repository": "one"}], pull_requests=prs, reviews=reviews, requests=requests, commits=[], as_of=E)}
    assert values["review_turnaround_hours"].raw_value == 30
    assert values["review_turnaround_hours"].evidence["request_count"] == 3
    assert values["prs_reviewed"].raw_value == 2


def test_t43_collaboration_uses_contributor_union_and_full_repo_identity():
    member = {"authentik_user_pk": "b", "username": "bee", "project_pk": "p", "role": "engineer",
              "window_start": date(2026, 11, 1), "window_end": date(2026, 11, 8)}
    prs = [_pr(5, "a", merged=True, merged_at=datetime(2026, 11, 5, tzinfo=NY)),
           {**_pr(5, "a", merged=True, merged_at=datetime(2026, 11, 5, tzinfo=NY)), "repository": "two"},
           {**_pr(5, "a", merged=True, merged_at=datetime(2026, 11, 5, tzinfo=NY)), "organization": "other"}]
    commits = [{"organization": "org", "repository": "one", "pull_request_number": 5, "authentik_user_pk": "b", "committed_at": datetime(2026, 11, 4, tzinfo=NY)},
               {"organization": "org", "repository": "two", "pull_request_number": 5, "authentik_user_pk": "a", "committed_at": datetime(2026, 11, 4, tzinfo=NY), "trailer_pks": ["b", "b"]},
               {"organization": "other", "repository": "one", "pull_request_number": 5, "authentik_user_pk": "b", "committed_at": datetime(2026, 11, 4, tzinfo=NY)}]
    result = compute_review_metrics(member=member, project_members=[{"authentik_user_pk": "a", "roles": ["engineer"]}, {"authentik_user_pk": "b", "roles": ["engineer"]}], repositories=[{"organization": "org", "repository": "one"}, {"organization": "org", "repository": "two"}, {"organization": "other", "repository": "one"}], pull_requests=prs, reviews=[], requests=[], commits=commits, as_of=E)
    collab = next(v for v in result if v.metric_key == "collaborative_prs")
    assert collab.raw_value == 3
    assert collab.evidence["pr_numbers"] == [5, 5, 5]


def test_t43_rerequest_after_review_is_a_new_censored_event():
    member = {"authentik_user_pk": "b", "username": "bee", "project_pk": "p", "role": "engineer",
              "window_start": date(2026, 11, 2), "window_end": date(2026, 11, 8)}
    pr = _pr(30, "a")
    requests = [{"organization": "org", "repository": "one", "pr_number": 30, "requested_pk": "b", "requested_at": datetime(2026, 11, 2, 10, tzinfo=NY)},
                {"organization": "org", "repository": "one", "pr_number": 30, "requested_pk": "b", "requested_at": datetime(2026, 11, 4, 10, tzinfo=NY)}]
    reviews = [_review(30, datetime(2026, 11, 3, 10, tzinfo=NY))]
    values = compute_review_metrics(member=member, project_members=[{"authentik_user_pk": "a", "roles": ["engineer"]}, {"authentik_user_pk": "b", "roles": ["engineer"]}], repositories=[{"organization": "org", "repository": "one"}], pull_requests=[pr], reviews=reviews, requests=requests, commits=[], as_of=E)
    turnaround = next(value for value in values if value.metric_key == "review_turnaround_hours")
    assert turnaround.raw_value == 64  # median(24h answered, 104h still waiting)


def test_t43_spread_denominator_excludes_engineers_without_prs():
    member = {"authentik_user_pk": "tl", "username": "lead", "project_pk": "p", "role": "tech_lead",
              "window_start": date(2026, 11, 1), "window_end": date(2026, 11, 8)}
    prs = [_pr(1, "e1", created=(2026, 11, 3)), _pr(2, "e2", created=(2026, 11, 3))]
    reviews = [_review(1, datetime(2026, 11, 4, tzinfo=NY), pk="tl")]
    roster = [{"authentik_user_pk": "tl", "roles": ["tech_lead"]}, {"authentik_user_pk": "e1", "roles": ["engineer"]}, {"authentik_user_pk": "e2", "roles": ["engineer"]}, {"authentik_user_pk": "e3", "roles": ["engineer"]}]
    values = compute_review_metrics(member=member, project_members=roster, repositories=[{"organization": "org", "repository": "one"}], pull_requests=prs, reviews=reviews, requests=[], commits=[], as_of=E)
    spread = next(v for v in values if v.metric_key == "review_spread")
    assert spread.raw_value == 0.5
    assert spread.evidence["engineer_count"] == 2
    assert spread.evidence["reviewed_engineer_count"] == 1


def test_t43_review_spread_requires_the_reviewed_pr_itself_in_window():
    member = {"authentik_user_pk": "tl", "username": "lead", "project_pk": "p", "role": "tech_lead",
              "window_start": date(2026, 11, 1), "window_end": date(2026, 11, 8)}
    # The old PR is reviewed during W, but the engineer's only PR created in W is unreviewed.
    prs = [_pr(40, "e1", created=(2026, 10, 20)), _pr(41, "e1", created=(2026, 11, 3))]
    reviews = [_review(40, datetime(2026, 11, 4, tzinfo=NY), pk="tl")]
    roster = [{"authentik_user_pk": "tl", "roles": ["tech_lead"]},
              {"authentik_user_pk": "e1", "roles": ["engineer"]}]
    values = compute_review_metrics(member=member, project_members=roster,
                                    repositories=[{"organization": "org", "repository": "one"}],
                                    pull_requests=prs, reviews=reviews, requests=[], commits=[], as_of=E)
    spread = next(value for value in values if value.metric_key == "review_spread")
    assert spread.raw_value == 0
    assert spread.evidence["engineer_count"] == 1
    assert spread.evidence["reviewed_engineer_count"] == 0


def test_t43_future_commit_trailers_do_not_add_collaboration_credit():
    member = {"authentik_user_pk": "b", "username": "bee", "project_pk": "p", "role": "engineer",
              "window_start": date(2026, 11, 1), "window_end": date(2026, 11, 8)}
    pr = _pr(42, "a", merged=True, merged_at=datetime(2026, 11, 5, tzinfo=NY))
    commit = {"organization": "org", "repository": "one", "pull_request_number": 42,
              "authentik_user_pk": "a", "committed_at": datetime(2026, 11, 9, tzinfo=NY),
              "trailer_pks": ["b"]}
    values = compute_review_metrics(member=member,
                                    project_members=[{"authentik_user_pk": "a", "roles": ["engineer"]},
                                                     {"authentik_user_pk": "b", "roles": ["engineer"]}],
                                    repositories=[{"organization": "org", "repository": "one"}],
                                    pull_requests=[pr], reviews=[], requests=[], commits=[commit], as_of=E)
    collab = next(value for value in values if value.metric_key == "collaborative_prs")
    assert collab.raw_value == 0


def test_t43_turnaround_uses_elapsed_hours_across_dst_fallback():
    member = {"authentik_user_pk": "b", "username": "bee", "project_pk": "p", "role": "engineer",
              "window_start": date(2026, 10, 26), "window_end": date(2026, 11, 1)}
    pr = _pr(43, "a", created=(2026, 10, 30))
    requested = datetime(2026, 10, 31, 12, tzinfo=NY)
    reviewed = datetime(2026, 11, 1, 12, tzinfo=NY)
    values = compute_review_metrics(member=member,
                                    project_members=[{"authentik_user_pk": "a", "roles": ["engineer"]},
                                                     {"authentik_user_pk": "b", "roles": ["engineer"]}],
                                    repositories=[{"organization": "org", "repository": "one"}],
                                    pull_requests=[pr], reviews=[_review(43, reviewed)],
                                    requests=[{"organization": "org", "repository": "one", "pr_number": 43,
                                               "requested_pk": "b", "requested_at": requested}],
                                    commits=[], as_of=reviewed)
    turnaround = next(value for value in values if value.metric_key == "review_turnaround_hours")
    assert turnaround.raw_value == 25


def test_t43_dst_fold_compares_event_instants_and_selects_earliest_review_instant():
    member = {"authentik_user_pk": "b", "username": "bee", "project_pk": "p", "role": "engineer",
              "window_start": date(2026, 11, 1), "window_end": date(2026, 11, 1)}
    pr = _pr(45, "a", created=(2026, 10, 30))
    requested = datetime(2026, 11, 1, 1, 0, tzinfo=NY, fold=0)
    # 01:45 EDT (05:45Z) precedes 01:15 EST (06:15Z), despite the wall-clock labels.
    reviews = [_review(45, datetime(2026, 11, 1, 1, 15, tzinfo=NY, fold=1)),
               _review(45, datetime(2026, 11, 1, 1, 45, tzinfo=NY, fold=0))]
    as_of = datetime(2026, 11, 1, 1, 30, tzinfo=NY, fold=1)
    values = compute_review_metrics(member=member,
                                    project_members=[{"authentik_user_pk": "a", "roles": ["engineer"]},
                                                     {"authentik_user_pk": "b", "roles": ["engineer"]}],
                                    repositories=[{"organization": "org", "repository": "one"}],
                                    pull_requests=[pr], reviews=reviews,
                                    requests=[{"organization": "org", "repository": "one", "pr_number": 45,
                                               "requested_pk": "b", "requested_at": requested}],
                                    commits=[], as_of=as_of)
    turnaround = next(value for value in values if value.metric_key == "review_turnaround_hours")
    assert turnaround.raw_value == 0.75


def test_t43_self_review_login_match_excludes_event_even_when_pks_differ():
    member = {"authentik_user_pk": "b", "username": "bee", "project_pk": "p", "role": "engineer",
              "window_start": date(2026, 11, 1), "window_end": date(2026, 11, 8)}
    pr = _pr(44, "a")
    pr["author_login"] = "BEE"
    review = _review(44, datetime(2026, 11, 4, tzinfo=NY), pk="b", login="bee")
    values = compute_review_metrics(member=member,
                                    project_members=[{"authentik_user_pk": "a", "roles": ["engineer"]},
                                                     {"authentik_user_pk": "b", "roles": ["engineer"]}],
                                    repositories=[{"organization": "org", "repository": "one"}],
                                    pull_requests=[pr], reviews=[review], requests=[], commits=[], as_of=E)
    assert next(value for value in values if value.metric_key == "prs_reviewed").raw_value == 0


def test_t43_lead_absent_or_all_na_questions_are_too_few_respondents():
    member = {"authentik_user_pk": "tl", "project_pk": "p", "role": "tech_lead"}
    absent = {value.metric_key: value for value in compute_survey_metrics(member=member, answers=[])}
    assert all(absent[key].missing_reason == "too_few_respondents" for key in absent)
    all_na = [{"project_pk": "p", "ratee_pk": "tl", "question_key": "lead_design",
               "round_id": "nov", "respondent_pk": "eng", "value": None}]
    values = {value.metric_key: value for value in compute_survey_metrics(member=member, answers=all_na)}
    assert values["lead_design"].missing_reason == "too_few_respondents"
    assert values["lead_design"].evidence["respondent_count"] == 0


def test_t43_survey_adapter_uses_t34_equal_round_means_and_two_distinct_respondents():
    member = {"authentik_user_pk": "tl", "project_pk": "p", "role": "tech_lead"}
    answers = [
        {"project_pk": "p", "ratee_pk": "tl", "question_key": "lead_design", "round_id": "sep", "respondent_pk": "a", "value": 3},
        {"project_pk": "p", "ratee_pk": "tl", "question_key": "lead_design", "round_id": "sep", "respondent_pk": "b", "value": 2},
        {"project_pk": "p", "ratee_pk": "tl", "question_key": "lead_design", "round_id": "oct", "respondent_pk": "a", "value": 2},
        {"project_pk": "p", "ratee_pk": "tl", "question_key": "lead_guidance", "round_id": "sep", "respondent_pk": "a", "value": 3},
        {"project_pk": "p", "ratee_pk": "tl", "question_key": "lead_guidance", "round_id": "oct", "respondent_pk": "a", "value": 2},
    ]
    values = {v.metric_key: v for v in compute_survey_metrics(member=member, answers=answers)}
    assert values["lead_design"].raw_value == 2.25
    assert values["lead_design"].evidence["respondent_count"] == 2
    assert values["lead_guidance"].raw_value is None
    assert values["lead_guidance"].missing_reason == "too_few_respondents"


def test_t43_engineer_survey_keeps_round_ids_and_omits_na_rounds():
    member = {"authentik_user_pk": "c", "project_pk": "p", "role": "engineer"}
    answers = [
        {"project_pk": "p", "ratee_pk": "c", "question_key": "eng_design", "round_id": "sep", "respondent_pk": "tl", "value": 3},
        {"project_pk": "p", "ratee_pk": "c", "question_key": "eng_design", "round_id": "sep", "respondent_pk": "pl", "value": 2},
        {"project_pk": "p", "ratee_pk": "c", "question_key": "eng_design", "round_id": "oct", "respondent_pk": "tl", "value": 2},
        {"project_pk": "p", "ratee_pk": "c", "question_key": "eng_design", "round_id": "nov", "respondent_pk": "tl", "value": None},
    ]
    values = {v.metric_key: v for v in compute_survey_metrics(member=member, answers=answers)}
    assert values["eng_design"].raw_value == 2.25
    assert values["eng_design"].evidence["round_ids"] == ["oct", "sep"]
