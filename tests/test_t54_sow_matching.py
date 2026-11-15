from datetime import date, datetime, timedelta, timezone

from pipeline.projects.sow_matching import batches, build_status, merge_matches, validate_batch_output
import pytest


AS_OF = datetime(2026, 11, 14, 16, tzinfo=timezone.utc)


def test_batches_limit_to_150_and_preserve_order():
    result = batches(list(range(151)))
    assert [len(x) for x in result] == [150, 1]
    assert result[0][0] == 0 and result[1] == [150]


def test_invalid_task_and_pr_references_are_dropped_and_logged():
    task = {"task_id": "task-1", "task_key": "API-1"}
    candidates = [{"organization": "alpha", "repository": "web", "number": 7,
                   "merged": True, "merged_at": AS_OF, "as_of": AS_OF, "state": "closed"}]
    raw = {"matches": [
        {"task_key": "WRONG", "pr_number": 7, "repository": "web", "confidence": "high", "reason": "x"},
        {"task_key": "API-1", "pr_number": 99, "repository": "web", "confidence": "high", "reason": "x"},
        {"task_key": "API-1", "pr_number": 7, "repository": "web", "confidence": "high", "reason": "verified"}],
        "completion": []}
    matches, proposals, warnings = validate_batch_output(raw, [task], candidates)
    assert len(matches) == 1 and proposals == []
    assert len(warnings) == 2


def test_same_repo_number_across_organizations_is_ambiguous():
    task = {"task_id": "task-1", "task_key": "API-1"}
    candidates = [{"organization": o, "repository": "web", "number": 7, "merged": False,
                   "merged_at": None, "as_of": AS_OF, "state": "open"} for o in ("alpha", "beta")]
    raw = {"matches": [{"task_key": "API-1", "pr_number": 7, "repository": "web",
                        "confidence": "medium", "reason": "maybe"}], "completion": []}
    matches, _, warnings = validate_batch_output(raw, [task], candidates)
    assert matches == [] and warnings


def test_full_identity_and_merge_are_response_order_independent():
    rows = [
        {"task_id": "t", "organization": "b", "repository": "r", "pr_number": 1,
         "confidence": "high", "reason": "z"},
        {"task_id": "t", "organization": "b", "repository": "r", "pr_number": 1,
         "confidence": "high", "reason": "a"},
        {"task_id": "t", "organization": "a", "repository": "r", "pr_number": 1,
         "confidence": "low", "reason": "other org"},
    ]
    assert merge_matches(rows) == merge_matches(list(reversed(rows)))
    assert len(merge_matches(rows)) == 2
    assert merge_matches(rows)[1]["reason"] == "a"


def _status(task, proposals, matches, pr_map, *, override=None):
    return build_status(task, matches, pr_map, proposals, as_of=AS_OF,
        linked_owners={("org", "repo", 1): {"user-2"}}, roster={"user-1", "user-2"}, override=override)


def test_completion_confidence_timeline_and_assignee_retention():
    task = {"task_id": "t", "task_key": "API-1", "due_date": date(2026, 11, 20),
            "assignee_pks": ["user-1"]}
    key = ("org", "repo", 1)
    pr = {key: {"organization": "org", "repository": "repo", "number": 1,
                "merged": True, "merged_at": AS_OF - timedelta(days=1), "state": "closed", "author_pk": "user-2"}}
    low = [{"task_id": "t", "organization": "org", "repository": "repo", "pr_number": 1,
            "confidence": "low", "reason": "weak evidence"}]
    done = [{"task_id": "t", "completion": "done", "rationale": "merged implementation"}]
    result = _status(task, done, low, pr)
    assert result.completion == "done" and result.completion_value == 1
    assert result.completed_at is None
    assert result.evidence_state == "uncertain" and result.timeline_status == "done"
    assert result.owner_pks == ("user-1", "user-2")
    open_pr = {key: {**pr[key], "merged": False, "merged_at": None, "state": "open"}}
    result = _status(task, done, low, open_pr)
    assert result.completion == "partial" and result.completion_value == 0.5
    assert result.timeline_status == "in_progress" and result.evidence_state == "uncertain"
    assert result.completed_at is None


def test_winning_completion_rationale_excludes_losing_no_evidence_batch():
    task = {"task_id": "t", "task_key": "API-1", "due_date": None, "assignee_pks": []}
    key = ("org", "repo", 1)
    pr = {key: {"organization": "org", "repository": "repo", "number": 1,
                "merged": True, "merged_at": AS_OF, "state": "closed", "author_pk": "user-1"}}
    matches = [{"task_id": "t", "organization": "org", "repository": "repo", "pr_number": 1,
                "confidence": "high", "reason": "Merged implementation."}]
    proposals = [{"task_id": "t", "completion": "done", "rationale": "Merged API meets acceptance."},
                 {"task_id": "t", "completion": "not_done", "rationale": "No eligible pull request evidence was found."},
                 {"task_id": "t", "completion": "done", "rationale": "Merged API meets acceptance."}]
    first = _status(task, proposals, matches, pr)
    reversed_result = _status(task, list(reversed(proposals)), matches, pr)
    assert first == reversed_result
    assert first.completion == "done"
    assert first.rationale == "Merged API meets acceptance.; Merged implementation."


def test_open_only_downgraded_completion_uses_supporting_rationale():
    task = {"task_id": "t", "task_key": "API-1", "due_date": None, "assignee_pks": []}
    key = ("org", "repo", 1)
    open_pr = {key: {"organization": "org", "repository": "repo", "number": 1,
                     "merged": False, "merged_at": None, "state": "open", "author_pk": "user-1"}}
    matches = [{"task_id": "t", "organization": "org", "repository": "repo", "pr_number": 1,
                "confidence": "medium", "reason": "Open API implementation PR."}]
    proposals = [{"task_id": "t", "completion": "partial", "rationale": "Open API is in progress."},
                 {"task_id": "t", "completion": "not_done", "rationale": "No eligible pull request evidence was found."}]
    result = _status(task, proposals, matches, open_pr)
    assert result.completion == "partial"
    assert "Open API is in progress." in result.rationale
    assert "No eligible pull request evidence" not in result.rationale


def test_mixed_open_and_merged_matches_use_latest_eligible_merge_and_high_evidence():
    task = {"task_id": "t", "task_key": "API-1", "due_date": date(2026, 11, 13), "assignee_pks": []}
    key1, key2 = ("org", "repo", 1), ("org", "repo", 2)
    prs = {
        key1: {"organization":"org","repository":"repo","number":1,"merged":True,
               "merged_at":AS_OF-timedelta(days=2),"state":"closed","author_pk":"user-1"},
        key2: {"organization":"org","repository":"repo","number":2,"merged":False,
               "merged_at":None,"state":"open","author_pk":None},
    }
    matches = [
        {"task_id":"t","organization":"org","repository":"repo","pr_number":1,
         "confidence":"high","reason":"Merged PR covers acceptance criteria."},
        {"task_id":"t","organization":"org","repository":"repo","pr_number":2,
         "confidence":"low","reason":"Open PR continues the work."},
    ]
    result=build_status(task,matches,prs,[{"task_id":"t","completion":"done","rationale":"Merged work."}],
       as_of=AS_OF,linked_owners={},roster={"user-1"})
    assert result.completion=="done" and result.completion_value==1.0
    assert result.timeline_status=="done" and result.evidence_state=="supported"
    assert result.completed_at==AS_OF-timedelta(days=2) and result.owner_pks==("user-1",)


def test_no_match_overdue_and_as_of_aware_overrides():
    task = {"task_id": "t", "task_key": "API-1", "due_date": date(2026, 11, 13),
            "assignee_pks": ["user-1"]}
    result = _status(task, [], [], {})
    assert (result.completion, result.timeline_status, result.evidence_state, result.owner_pks) == (
        "not_done", "overdue", "none", ("user-1",))
    result = _status(task, [], [], {}, override={"completion": "done", "owner_pks": [], "reason": "verified by lead"})
    assert result.completion == "done" and result.owner_pks == ()
    assert "verified by lead" in result.rationale


def test_override_rejects_owner_outside_project_roster():
    task = {"task_id": "t", "task_key": "API-1", "due_date": None, "assignee_pks": []}
    with pytest.raises(ValueError, match="outside the selected project roster"):
        _status(task, [], [], {}, override={"completion": None, "owner_pks": ["other-project-user"],
                                            "reason": "invalid scope"})


def test_completion_proposal_requires_same_batch_evidence_and_partial_can_be_open():
    task = {"task_id": "t", "task_key": "API-1"}
    pr = {"organization": "org", "repository": "repo", "number": 1,
          "merged": False, "merged_at": None, "as_of": AS_OF, "state": "open"}
    raw = {"matches": [{"task_key": "API-1", "pr_number": 1, "repository": "repo",
                        "confidence": "medium", "reason": "open PR"}],
           "completion": [{"task_key": "API-1", "completion": "done", "rationale": "done"}]}
    matches, proposals, warnings = validate_batch_output(raw, [task], [pr])
    assert matches and warnings and proposals[0]["completion"] == "partial"
    empty_matches, no_proposals, _ = validate_batch_output(
        {"matches": [], "completion": raw["completion"]}, [task], [pr])
    assert empty_matches == [] and no_proposals[0]["completion"] == "not_done"
    assert no_proposals[0]["rationale"] == "No eligible pull request evidence was found."
    assert proposals[0]["rationale"] == "Only an open matched pull request is available as of the project run timestamp."
