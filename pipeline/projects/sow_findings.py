"""Strict forced-tool contract for private T5.9 weekly SOW findings."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationError

from ..llm import output_budget, thinking
from .project_prompts import with_project_prompt


# v2 (2026-12-03): summaries name tasks by title, never by key.
# v3 (2026-12-30): missing evidence is something to confirm, suggested dates are not deadlines, and
# a finished semester gets no pace advice.
PROMPT_VERSION = "sow-findings-v3"
PROMPT_PATH = Path(__file__).parent / "prompts" / "sow_findings_v3.md"
FINDING_TYPES = frozenset({"milestone_risk", "uncovered_scope", "unplanned_work", "evidence_gap", "other"})
SEVERITIES = frozenset({"info", "warning", "critical"})
MAX_FINDINGS = 5
MAX_SUMMARY_WORDS = 50


class PrReference(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    organization: str = Field(min_length=1)
    repository: str = Field(min_length=1)
    number: StrictInt = Field(gt=0)


class FindingProposal(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    finding_type: Literal["milestone_risk", "uncovered_scope", "unplanned_work", "evidence_gap", "other"]
    severity: Literal["info", "warning", "critical"]
    summary: str = Field(min_length=1, max_length=1000)
    task_keys: list[str]
    pr_refs: list[PrReference]


class FindingOutput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    findings: list[FindingProposal]


def tool_spec() -> dict[str, Any]:
    """Claude schema. Local semantic caps are checked as a whole after parsing.

    Strict tool schemas reject maxItems, maxLength and minimum, so the
    five-finding cap, summary length and PR number range are enforced only by
    validate_tool_output.
    """
    return {
        "name": "record_sow_findings",
        "description": "Return at most five cautious, evidence-cited SOW observations.",
        "strict": True,
        "input_schema": {
            "type": "object", "additionalProperties": False,
            "required": ["findings"],
            "properties": {"findings": {"type": "array",
                "items": {"type": "object", "additionalProperties": False,
                    "required": ["finding_type", "severity", "summary", "task_keys", "pr_refs"],
                    "properties": {
                        "finding_type": {"type": "string", "enum": sorted(FINDING_TYPES)},
                        "severity": {"type": "string", "enum": sorted(SEVERITIES)},
                        "summary": {"type": "string"},
                        "task_keys": {"type": "array", "items": {"type": "string"}},
                        "pr_refs": {"type": "array", "items": {"type": "object",
                            "additionalProperties": False,
                            "required": ["organization", "repository", "number"],
                            "properties": {"organization": {"type": "string"},
                                "repository": {"type": "string"},
                                "number": {"type": "integer"}}}},
                    }}}},
        },
    }


def validate_tool_output(raw: Any, *, allowed_task_keys: set[str],
                         allowed_pr_refs: set[tuple[str, str, int]],
                         drop_overlong: bool = False) -> list[dict[str, Any]]:
    """Validate the complete result, dropping unknown references and uncited findings.

    A malformed schema, over-cap result, or overlong summary rejects the entire
    result. Valid citations are kept in input order and exact duplicate refs
    collapse to one. ``drop_overlong`` (the last attempt) leaves out an overlong finding instead, so
    one wordy summary cannot fail a whole pipeline run. Public mapping is performed later from these private refs.
    """
    try:
        result = FindingOutput.model_validate(raw)
    except ValidationError:
        raise ValueError("Claude returned malformed SOW findings tool output") from None
    if len(result.findings) > MAX_FINDINGS:
        raise ValueError("Claude returned more than five findings")
    validated: list[dict[str, Any]] = []
    for proposal in result.findings:
        summary = proposal.summary.strip()
        if drop_overlong and len(summary.split()) > MAX_SUMMARY_WORDS:
            continue
        if not summary or len(summary.split()) > MAX_SUMMARY_WORDS:
            raise ValueError("Claude returned a finding summary outside the 50-word limit")
        # Pydantic validates the enum, but explicit checks keep this function's
        # contract clear if its model is ever relaxed by mistake.
        if proposal.finding_type not in FINDING_TYPES or proposal.severity not in SEVERITIES:
            raise ValueError("Claude returned an unsupported finding type or severity")
        task_keys: list[str] = []
        seen_tasks: set[str] = set()
        for task_key in proposal.task_keys:
            if task_key in allowed_task_keys and task_key not in seen_tasks:
                task_keys.append(task_key)
                seen_tasks.add(task_key)
        pr_refs: list[dict[str, Any]] = []
        seen_prs: set[tuple[str, str, int]] = set()
        for reference in proposal.pr_refs:
            key = (reference.organization, reference.repository, reference.number)
            if key in allowed_pr_refs and key not in seen_prs:
                pr_refs.append({"organization": key[0], "repository": key[1], "number": key[2]})
                seen_prs.add(key)
        if not task_keys and not pr_refs:
            continue
        validated.append({"finding_type": proposal.finding_type,
                          "severity": proposal.severity, "summary": summary,
                          "task_keys": task_keys, "pr_refs": pr_refs})
    return validated


def build_messages(*, as_of: str, tasks: list[dict[str, Any]],
                   risk_flags: list[dict[str, Any]], unmatched_merged_prs: list[dict[str, Any]],
                   classes_ended: bool = False, project_note: str = "") -> tuple[str, list[dict[str, str]]]:
    import json

    task_input = [{
        "task_key": task["task_key"], "title": task["title"],
        "acceptance_criteria": task["acceptance_criteria"],
        "due_date": task["due_date"].isoformat() if task["due_date"] else None,
        "date_kind": "suggested" if task.get("due_date_source") == "none" else "deadline",
        "completion": task["completion"], "evidence_state": task["evidence_state"],
    } for task in tasks]
    # Keep private structured evidence in SQL/provenance digests only. The
    # provider sees the narrow prose surface permitted by the Root contract.
    risk_input = [{"key": flag["flag_key"], "severity": flag["severity"],
                   "message": flag["message"]}
                  for flag in risk_flags]
    pr_input = [{"organization": pr["organization"], "repository": pr["repository"],
                 "number": pr["number"], "title": pr["title"], "merged_at": pr["merged_at"].isoformat()}
                for pr in unmatched_merged_prs]
    payload = {"as_of": as_of, "classes_ended": classes_ended, "tasks": task_input,
               "risk_flags": risk_input, "unmatched_merged_pull_requests": pr_input}
    return with_project_prompt(PROMPT_PATH.read_text(), project_note), [{"role": "user", "content": json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)}]


def structured_call(client: Any, *, model: str, messages: list[dict[str, str]], system: str) -> Any:
    """Make one provider attempt; caller owns the two-attempt total budget."""
    response = client.messages.create(model=model, max_tokens=output_budget(client, 4096), system=system,
        messages=messages, tools=[tool_spec()],
        tool_choice={"type": "tool", "name": "record_sow_findings"}, **thinking(client, "medium"))
    blocks = getattr(response, "content", [])
    return next((block.input for block in blocks
                 if getattr(block, "type", None) == "tool_use"
                 and getattr(block, "name", None) == "record_sow_findings"), None)
