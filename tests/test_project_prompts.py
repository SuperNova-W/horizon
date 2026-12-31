"""Project notes, unreadable repository names, weak commits, and alerts on suggested dates."""
import re
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

from pipeline.projects import assets, commit_evidence, project_prompts
from pipeline.projects.risk import calculate_flags, overdue_flag
from pipeline.projects.sow_findings import build_messages
from pipeline.projects.sow_matching import unresolved_pr_numbers, validate_batch_output

TASK = {"task_id": "id-1", "task_key": "T1"}
PRS = [{"organization": "org", "repository": "app", "number": 1, "merged": True, "state": "closed",
        "merged_at": datetime(2026, 11, 1, tzinfo=timezone.utc), "as_of": datetime(2026, 12, 1, tzinfo=timezone.utc)}]


def _answer(repository):
    return {"matches": [{"task_key": "T1", "pr_number": 1, "repository": repository, "confidence": "high",
                         "reason": "Built it."}], "completion": []}


def test_slug_finds_the_file_for_a_real_project_name():
    assert project_prompts.project_slug("Children's National") == "childrens-national"
    assert "Tackle Vision" in project_prompts.project_prompt("Children's National", "FALL", 2026)
    assert project_prompts.project_prompt("Children's National", "SPRING", 2027) == ""
    assert project_prompts.project_prompt("", "FALL", 2026) == ""


def test_notes_hold_background_not_answers():
    # A note that said "PR #39 carries the whole product" made the model credit another project's #39 (2026-12-30).
    notes = sorted(project_prompts.PROJECT_PROMPT_DIR.glob("*/*.md"))
    assert notes
    for path in notes:
        text = path.read_text()
        assert not re.search(r"#\d|\b[0-9a-f]{7,40}\b|\bPR \d", text), path.name
        assert not re.search(r"\b(high|medium|low|done|partial|complete|tasks?|is shown by)\b", text, re.I), path.name


def test_a_note_changes_only_its_own_projects_judgment_version():
    for version in (assets._judgment_version, commit_evidence.judgment_version):
        assert version("") == version()
        assert version("note") != version() and version("note")[0] == version()[0]


def test_json_run_into_the_repository_name_still_resolves():
    # Seen from Gemini on 2026-12-30: all 33 links of one project were dropped, then cached as "no match".
    matches, _, warnings = validate_batch_output(_answer("org/app},{confidence:"), [TASK], PRS)
    assert [m["repository"] for m in matches] == ["app"] and warnings == []
    assert unresolved_pr_numbers(_answer("org/app},{confidence:"), PRS) == set()


def test_a_different_repository_is_never_guessed():
    for name in ("app-two", "other/app2", "elsewhere"):
        matches, _, _ = validate_batch_output(_answer(name), [TASK], PRS)
        assert matches == [] and unresolved_pr_numbers(_answer(name), PRS) == {1}


def test_small_or_tooling_commits_cannot_prove_a_task():
    base = {"organization": "org", "repository": "app", "sha": "a", "committed_at": PRS[0]["merged_at"]}
    raw = {"matches": [{"task_key": "T1", "commit_id": "C1", "confidence": "high", "reason": "Did it."}]}
    for subject, lines, expected in (("Add parcel API", 200, "high"), ("Add parcel API", 5, "medium"),
                                     ("ci: require tickets", 200, "medium"), ("Revert \"Add parcel API\"", 200, "medium"),
                                     ("Civic data import", 200, "high")):
        links, _ = commit_evidence.validate(raw, [TASK], [{**base, "subject": subject, "lines_added": lines}])
        assert links[0]["confidence"] == expected, subject


def test_suggested_dates_never_raise_a_critical_overdue_flag():
    assert overdue_flag(due_count=14, overdue_count=9)["severity"] == "critical"
    assert overdue_flag(due_count=14, overdue_count=9, deadline_overdue_count=1)["severity"] == "critical"
    suggested = overdue_flag(due_count=14, overdue_count=9, deadline_overdue_count=0)
    assert suggested["severity"] == "warning" and "overdue" not in suggested["message"]
    assert overdue_flag(due_count=14, overdue_count=1, deadline_overdue_count=0)["severity"] == "info"


def test_no_recent_merges_is_silent_in_a_quiet_period():
    now = datetime(2026, 12, 30, 17, tzinfo=timezone.utc)
    base = dict(as_of=now, window_start=date(2026, 9, 8), has_sow=True, due_count=0, overdue_count=0,
                merged_at=[now - timedelta(days=20)], last_two_complete_review_medians=None, bus_factor_50=None,
                team_size_engineering=5, unresolved_identity_share=None)
    assert [f["flag_key"] for f in calculate_flags(**base)] == ["no_recent_merges"]
    assert calculate_flags(**base, quiet_period=True) == []


def test_nothing_is_flagged_or_suggested_once_the_semester_is_over():
    from pipeline.academic_calendar import semester
    from pipeline.projects.sow_findings_asset import _tool_call
    fall = semester("FALL", 2026)
    assert not fall.is_over(date(2026, 12, 11)) and fall.is_over(date(2026, 12, 12))
    base = dict(as_of=datetime(2026, 12, 30, 17, tzinfo=timezone.utc), window_start=date(2026, 9, 8), has_sow=False,
                due_count=14, overdue_count=9, merged_at=[], last_two_complete_review_medians=[90, 90],
                bus_factor_50=1, team_size_engineering=5, unresolved_identity_share=0.9)
    assert len(calculate_flags(**base)) == 6  # every rule
    assert calculate_flags(**base, semester_over=True) == []
    run = SimpleNamespace(season_type="FALL", season_year=2026, as_of=base["as_of"])
    # No client: the model is not asked at all.
    assert _tool_call(None, "m", expected=run, tasks=[], risks=[], prs=[], allowed_pr_refs=set()) == []


def test_findings_are_told_which_dates_are_deadlines():
    import json
    task = {"task_key": "T1", "title": "A", "acceptance_criteria": "B", "due_date": date(2026, 12, 4),
            "completion": "not_done", "evidence_state": "none"}
    system, messages = build_messages(as_of="2026-12-30T00:00:00Z", risk_flags=[], unmatched_merged_prs=[],
        tasks=[{**task, "due_date_source": "none"}, {**task, "due_date_source": "stated"}],
        project_note="Project notes: X.")
    payload = json.loads(messages[0]["content"])
    assert [t["date_kind"] for t in payload["tasks"]] == ["suggested", "deadline"]
    assert system.rstrip().endswith("Project notes: X.")
