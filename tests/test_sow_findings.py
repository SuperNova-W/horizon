"""Strict T5.9 tool/reference and shared private snapshot contracts."""
import json
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from pipeline.projects.analysis_contracts import (ProjectRiskSnapshot,
    SowFindingsSnapshot, canonical_json, canonical_sha256)
from pipeline.projects.sow_findings import (MAX_FINDINGS, MAX_SUMMARY_WORDS,
    PROMPT_VERSION, build_messages, tool_spec, validate_tool_output)


def _finding(**overrides):
    value = {"finding_type": "evidence_gap", "severity": "warning",
        "summary": "No matching PR found for this planned task as of the run date.",
        "task_keys": ["M1-T1"], "pr_refs": []}
    return value | overrides


def test_finding_output_drops_unknown_refs_without_guessing_and_keeps_task_only_or_pr_only():
    result = validate_tool_output({"findings": [
        _finding(task_keys=["foreign-task"], pr_refs=[
            {"organization": "club", "repository": "other", "number": 41},
            {"organization": "club", "repository": "repo", "number": 41}]),
        _finding(finding_type="milestone_risk", task_keys=["M1-T1"], pr_refs=[]),
        _finding(finding_type="unplanned_work", task_keys=[], pr_refs=[
            {"organization": "club", "repository": "repo", "number": 41}]),
        _finding(task_keys=["unknown"], pr_refs=[]),
    ]}, allowed_task_keys={"M1-T1"},
        allowed_pr_refs={("club", "repo", 41)})

    assert [item["finding_type"] for item in result] == [
        "evidence_gap", "milestone_risk", "unplanned_work"]
    assert result[0]["task_keys"] == []
    assert result[0]["pr_refs"] == [{"organization": "club", "repository": "repo", "number": 41}]
    assert result[1]["task_keys"] == ["M1-T1"] and result[1]["pr_refs"] == []
    assert result[2]["task_keys"] == [] and result[2]["pr_refs"] == [
        {"organization": "club", "repository": "repo", "number": 41}]


def test_finding_references_deduplicate_in_stable_input_order():
    result = validate_tool_output({"findings": [_finding(
        task_keys=["M1-T2", "M1-T1", "M1-T2"], pr_refs=[
            {"organization": "club", "repository": "repo-b", "number": 7},
            {"organization": "club", "repository": "repo-a", "number": 7},
            {"organization": "club", "repository": "repo-b", "number": 7},
        ])]}, allowed_task_keys={"M1-T1", "M1-T2"},
        allowed_pr_refs={("club", "repo-a", 7), ("club", "repo-b", 7)})
    assert result[0]["task_keys"] == ["M1-T2", "M1-T1"]
    assert result[0]["pr_refs"] == [
        {"organization": "club", "repository": "repo-b", "number": 7},
        {"organization": "club", "repository": "repo-a", "number": 7},
    ]


def test_five_findings_and_fifty_word_summary_are_inclusive():
    item = _finding(summary=" ".join(["evidence"] * MAX_SUMMARY_WORDS))
    output = validate_tool_output({"findings": [item] * MAX_FINDINGS},
        allowed_task_keys={"M1-T1"}, allowed_pr_refs=set())
    assert len(output) == MAX_FINDINGS
    assert len(output[0]["summary"].split()) == MAX_SUMMARY_WORDS


@pytest.mark.parametrize("raw", [
    {"findings": [_finding(severity="urgent")]},
    {"findings": [_finding(extra="forbidden")]},
    {"findings": [_finding(pr_refs=[{"organization": "club", "repository": "repo", "number": True}])]},
    {"findings": [_finding(summary=" ".join(["word"] * (MAX_SUMMARY_WORDS + 1)))]},
    {"findings": [_finding()] * (MAX_FINDINGS + 1)},
    {"findings": "not-an-array"},
])
def test_malformed_or_over_cap_tool_result_rejects_as_a_whole(raw):
    with pytest.raises(ValueError):
        validate_tool_output(raw, allowed_task_keys={"M1-T1"},
                             allowed_pr_refs={("club", "repo", 1)})


def test_empty_result_is_a_valid_actual_tool_response():
    assert validate_tool_output({"findings": []}, allowed_task_keys=set(),
                                allowed_pr_refs=set()) == []


def test_tool_schema_is_strict_and_caps_findings():
    schema = tool_spec()
    assert schema["name"] == "record_sow_findings"
    assert schema["strict"] is True
    # Strict schemas reject maxItems; the cap is enforced after parsing.
    assert "maxItems" not in schema["input_schema"]["properties"]["findings"]
    too_many = {"findings": [{"finding_type": "other", "severity": "info", "summary": "x",
                              "task_keys": [], "pr_refs": []}] * 6}
    with pytest.raises(ValueError):
        validate_tool_output(too_many, allowed_task_keys=set(), allowed_pr_refs=set())
    assert schema["input_schema"]["additionalProperties"] is False


def test_provider_payload_excludes_nested_private_risk_evidence():
    system, messages = build_messages(as_of="2026-11-15T00:00:00Z", tasks=[],
        risk_flags=[{"flag_key": "fixture", "severity": "warning",
            "message": "A risk flag with opaque private SQL evidence.",
            "evidence": {"private_contact": {"email": "risk-private@example.invalid"}}}],
        unmatched_merged_prs=[])
    payload = json.loads(messages[0]["content"])
    assert payload["risk_flags"] == [{"key": "fixture", "severity": "warning",
                                       "message": "A risk flag with opaque private SQL evidence."}]
    assert "risk-private@example.invalid" not in messages[0]["content"]
    assert "private_contact" not in messages[0]["content"]
    assert "risk flags" in system


def test_provider_cancellation_releases_exactly_one_capacity_slot(monkeypatch):
    import pipeline.projects.sow_findings_asset as asset_module

    semaphore = threading.BoundedSemaphore(4)
    monkeypatch.setattr(asset_module, "_PROVIDER_SEMAPHORE", semaphore)

    class CancelingMessages:
        def create(self, **_kwargs):
            raise KeyboardInterrupt

    class Client:
        timeout_seconds = 0.1
        messages = CancelingMessages()
        def client(self): return self

    expected = SimpleNamespace(as_of=datetime(2026, 11, 15, tzinfo=timezone.utc), season_type="FALL", season_year=2026)
    with pytest.raises(KeyboardInterrupt):
        asset_module._tool_call(Client(), "local-stub", expected=expected, tasks=[],
                                risks=[], prs=[], allowed_pr_refs=set())
    acquired = 0
    try:
        for _ in range(4):
            assert semaphore.acquire(blocking=False)
            acquired += 1
    finally:
        for _ in range(acquired):
            semaphore.release()


def test_canonical_json_sorts_maps_normalizes_time_and_keeps_null_and_array_order():
    at = datetime(2026, 11, 15, 8, tzinfo=timezone(timedelta(hours=-5)))
    first = {"b": [2, None, 1], "a": at}
    second = {"a": at.astimezone(timezone.utc), "b": [2, None, 1]}
    assert canonical_json(first) == canonical_json(second)
    assert canonical_sha256(first) == canonical_sha256(second)
    assert "null" in canonical_json(first)
    assert canonical_sha256(first) != canonical_sha256({"a": at, "b": [1, None, 2]})


def test_risk_snapshot_requires_exact_scope_and_strict_lowercase_hashes():
    common = {"run_id": "business-run", "season_type": "FALL", "season_year": 2026,
        "as_of": datetime(2026, 11, 15, tzinfo=timezone.utc),
        "source_runs": {"club/repo": "source-run"}, "input_sha256": "a" * 64,
        "project_pks": ["p1", "p2"], "risk_rows_sha256": "b" * 64}
    risk = ProjectRiskSnapshot.from_mapping(common)
    assert risk.project_pks == ("p1", "p2")
    with pytest.raises(ValueError):
        ProjectRiskSnapshot.from_mapping(common | {"extra": "untrusted"})
    with pytest.raises(ValueError):
        ProjectRiskSnapshot.from_mapping(common | {"input_sha256": "A" * 64})
    with pytest.raises(ValueError):
        ProjectRiskSnapshot.from_mapping(common | {"project_pks": ["p1", "p1"]})


def test_findings_snapshot_distinguishes_complete_zero_from_proven_no_sow():
    common = {"run_id": "business-run", "season_type": "FALL", "season_year": 2026,
        "as_of": datetime(2026, 11, 15, tzinfo=timezone.utc),
        "source_runs": {"club/repo": "source-run"}, "input_sha256": "a" * 64,
        "findings_rows_sha256": "b" * 64, "project_counts": {"p1": 0, "p2": 0}}
    result = SowFindingsSnapshot(**(common | {"project_states": {"p1": "complete", "p2": "no_sow"}}))
    assert PROMPT_VERSION == "sow-findings-v3"
    assert result.project_counts == {"p1": 0, "p2": 0}
    assert result.project_states != {"p1": "no_sow", "p2": "no_sow"}
    with pytest.raises(ValueError):
        SowFindingsSnapshot(**(common | {"project_states": {"p1": "no_sow", "p2": "complete"},
                                        "project_counts": {"p1": 1, "p2": 0}}))


def test_prompt_names_tasks_by_title_and_keeps_keys_in_citations():
    from pipeline.projects.sow_findings import PROMPT_PATH

    assert PROMPT_PATH.name == "sow_findings_v3.md"
    prompt = " ".join(PROMPT_PATH.read_text().split())
    assert "Name tasks by their title in every summary" in prompt
    assert "Never write a task key" in prompt
    assert "Task keys belong only in the task_keys citation field" in prompt
    assert "at most 35 words" in prompt and "no more than five findings" in prompt  # v1 rules kept


def test_the_last_attempt_drops_an_overlong_finding_instead_of_failing_the_run():
    raw = {"findings": [_finding(summary=" ".join(["word"] * (MAX_SUMMARY_WORDS + 1))), _finding(summary="Short.")]}
    refs = dict(allowed_task_keys={k for f in raw["findings"] for k in f["task_keys"]}, allowed_pr_refs=set())
    assert [f["summary"] for f in validate_tool_output(raw, **refs, drop_overlong=True)] == ["Short."]
