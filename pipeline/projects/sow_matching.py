"""Validated model boundary and deterministic T5.4 SOW matching rules."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationError

PROMPT_VERSION = "sow-match-v2"  # v2 (2026-12-03): asks for every contributing PR, not only proofs
MAX_PR_BATCH = 150


class MatchProposal(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_key: str = Field(min_length=1)
    pr_number: StrictInt = Field(gt=0)
    repository: str = Field(min_length=1)
    confidence: Literal["high", "medium", "low"]
    reason: str = Field(min_length=1, max_length=1000)


class CompletionProposal(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_key: str = Field(min_length=1)
    completion: Literal["done", "partial", "not_done"]
    rationale: str = Field(min_length=1, max_length=1000)


class MatchOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    matches: list[MatchProposal]
    completion: list[CompletionProposal]


@dataclass(frozen=True)
class MatchRecord:
    task_id: str
    task_key: str
    organization: str
    repository: str
    pr_number: int
    confidence: Literal["high", "medium", "low"]
    reason: str


@dataclass(frozen=True)
class StatusRecord:
    task_id: str
    completion: str
    completion_value: float
    timeline_status: str
    evidence_state: str
    completed_at: datetime | None
    owner_pks: tuple[str, ...]
    rationale: str


def batches(items: list[Any], size: int = MAX_PR_BATCH) -> list[list[Any]]:
    return [items[i:i + size] for i in range(0, len(items), size)] or [[]]


def _repo_identity(reference: str, candidates: list[dict[str, Any]]) -> dict[str, Any] | None:
    matches = [p for p in candidates if reference in {p["repository"], f'{p["organization"]}/{p["repository"]}'}]
    return matches[0] if len(matches) == 1 else None


def validate_batch_output(raw: Any, tasks: list[dict[str, Any]], candidates: list[dict[str, Any]],
                          *, batch_index: int = 0) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    """Drop invalid model references with safe, private warnings; never guess identities."""
    warnings: list[str] = []
    try:
        parsed = MatchOutput.model_validate(raw)
    except ValidationError:
        return [], [], [f"batch {batch_index}: malformed matching tool output dropped"]
    task_by_key = {t["task_key"]: t for t in tasks}
    by_number: dict[int, list[dict[str, Any]]] = {}
    for pr in candidates:
        by_number.setdefault(pr["number"], []).append(pr)
    matches = []
    for proposal in parsed.matches:
        item = proposal.model_dump()
        key, num, repository = item.get("task_key"), item.get("pr_number"), item.get("repository")
        confidence, reason = item.get("confidence"), item.get("reason")
        if not isinstance(key, str) or key not in task_by_key:
            warnings.append(f"batch {batch_index}: invalid task key dropped")
            continue
        if isinstance(num, bool) or not isinstance(num, int) or num <= 0 or not isinstance(repository, str):
            warnings.append(f"batch {batch_index}: invalid PR reference dropped")
            continue
        ref = _repo_identity(repository, by_number.get(num, []))
        if ref is None or confidence not in {"high", "medium", "low"} or not isinstance(reason, str) or not reason.strip():
            warnings.append(f"batch {batch_index}: invalid or ambiguous PR reference dropped")
            continue
        matches.append({"task_id": str(task_by_key[key]["task_id"]), "task_key": key,
                        "organization": ref["organization"], "repository": ref["repository"],
                        "pr_number": num, "confidence": confidence, "reason": reason.strip()[:1000]})
    completion = []
    candidate_ids = {(p["organization"], p["repository"], p["number"]): p for p in candidates}
    kept_ids = {(m["organization"], m["repository"], m["pr_number"], m["task_id"]) for m in matches}
    for proposal in parsed.completion:
        item = proposal.model_dump()
        key, value, rationale = item.get("task_key"), item.get("completion"), item.get("rationale")
        task = task_by_key.get(key)
        if not isinstance(key, str) or task is None or value not in {"done", "partial", "not_done"} or not isinstance(rationale, str):
            warnings.append(f"batch {batch_index}: invalid completion proposal dropped")
            continue
        retained = [candidate_ids[(o, r, n)] for o, r, n, tid in kept_ids if tid == str(task["task_id"])
                    and (o, r, n) in candidate_ids]
        merged = any(p["merged"] and p["merged_at"] is not None and p["merged_at"] <= p["as_of"]
                     for p in retained)
        opened = any(p["state"] == "open" for p in retained)
        proposed_value = value
        if value == "done" and not merged:
            warnings.append(f"batch {batch_index}: unsupported done proposal downgraded")
            value = "partial" if opened else "not_done"
        elif value == "partial" and not (merged or opened):
            value = "not_done"
        rationale = item.get("rationale", "").strip()
        if not retained:
            rationale = "No eligible pull request evidence was found."
        elif proposed_value == "done" and value == "partial":
            rationale = "Only an open matched pull request is available as of the project run timestamp."
        elif proposed_value == "done" and value == "not_done":
            rationale = "No merged matched pull request supports completion as of the project run timestamp."
        completion.append({"task_id": str(task["task_id"]), "completion": value,
                           "rationale": rationale[:1000]})
    return matches, completion, warnings


def merge_matches(proposals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rank = {"low": 0, "medium": 1, "high": 2}
    selected: dict[tuple[str, str, str, int], dict[str, Any]] = {}
    for row in proposals:
        key = (row["task_id"], row["organization"], row["repository"], row["pr_number"])
        old = selected.get(key)
        if old is None or rank[row["confidence"]] > rank[old["confidence"]]:
            selected[key] = row
        elif rank[row["confidence"]] == rank[old["confidence"]]:
            selected[key] = {**old, "reason": min(row["reason"], old["reason"])}
    return [selected[k] for k in sorted(selected)]


def build_status(task: dict[str, Any], matches: list[dict[str, Any]], prs: dict[tuple[str, str, int], dict[str, Any]],
                 completion_proposals: list[dict[str, Any]], *, as_of: datetime,
                 linked_owners: dict[tuple[str, str, int], set[str]], roster: set[str],
                 override: dict[str, Any] | None = None) -> StatusRecord:
    own = [m for m in matches if m["task_id"] == str(task["task_id"])]
    own.sort(key=lambda m: (m["organization"], m["repository"], m["pr_number"]))
    eligible = [m for m in own if (m["organization"], m["repository"], m["pr_number"]) in prs]
    proposals = [p for p in completion_proposals if p["task_id"] == str(task["task_id"])]
    completion_rank = {"not_done": 0, "partial": 1, "done": 2}
    completion = max((p["completion"] for p in proposals), key=completion_rank.get, default="not_done")
    evidence_state = ("supported" if any(m["confidence"] == "high" for m in eligible)
                      else "uncertain" if eligible else "none")
    eligible_prs = [prs[(m["organization"], m["repository"], m["pr_number"])] for m in eligible]
    merged_eligible = [p for p in eligible_prs if p["merged"] and p["merged_at"] and p["merged_at"] <= as_of]
    open_pr = any(p["state"] == "open" for p in eligible_prs)
    if not merged_eligible and completion == "done":
        completion = "partial" if open_pr else "not_done"
    owners = set(task.get("assignee_pks") or ()) & roster
    for p in merged_eligible:
        if p.get("author_pk") in roster:
            owners.add(p["author_pk"])
        owners.update(linked_owners.get((p["organization"], p["repository"], p["number"]), set()) & roster)
    # Only rationales that support the selected proposal may explain status.
    # In particular, a no-evidence response from another PR batch must not
    # contradict the winning completion from a batch with eligible evidence.
    supporting_proposals = [p for p in proposals if p["completion"] == completion]
    reason_bits = sorted(set(p["rationale"] for p in supporting_proposals if p.get("rationale")))
    reason_bits.extend(sorted(set(m["reason"] for m in eligible)))
    reason = "; ".join(dict.fromkeys(reason_bits)) or "No eligible pull request evidence was found."
    completed_at = max((p["merged_at"] for p in merged_eligible
                        if any(m["confidence"] in {"high", "medium"} and
                               (m["organization"], m["repository"], m["pr_number"]) ==
                               (p["organization"], p["repository"], p["number"]) for m in eligible)), default=None) if completion == "done" else None
    if override:
        if override["completion"] is not None:
            completion = override["completion"]
        if override["owner_pks"] is not None:
            explicit_owners = set(override["owner_pks"])
            if not explicit_owners <= roster:
                raise ValueError("Owner override contains a person outside the selected project roster.")
            owners = explicit_owners
        provenance = f" override {override['override_id']} set at {override['set_at'].isoformat()}" \
            if override.get("override_id") and override.get("set_at") else ""
        reason += f" Applied{provenance}: {override['reason']}"
        if completion == "done" and completed_at is None:
            completed_at = max((p["merged_at"] for p in merged_eligible
                                if any(m["confidence"] in {"high", "medium"} and
                                       (m["organization"], m["repository"], m["pr_number"]) ==
                                       (p["organization"], p["repository"], p["number"]) for m in eligible)), default=None)
    due = task.get("due_date")
    local_today = as_of.astimezone(ZoneInfo("America/New_York")).date()
    timeline = ("done" if completion == "done" else "overdue" if due and due < local_today
                else "in_progress" if completion == "partial" or open_pr else "not_started")
    return StatusRecord(str(task["task_id"]), completion, {"done": 1.0, "partial": 0.5, "not_done": 0.0}[completion],
                        timeline, evidence_state, completed_at if completion == "done" else None,
                        tuple(sorted(owners)), reason)
