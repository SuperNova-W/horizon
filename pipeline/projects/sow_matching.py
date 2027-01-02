"""Validated model boundary and deterministic T5.4 SOW matching rules."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationError

# v2 (2026-12-03): asks for every contributing PR, not only proofs.
# v3 (2026-12-30): judges the outcome instead of the task's wording, says what counts as proof of
# planning and of outside events, and takes a note per project.
PROMPT_VERSION = "sow-match-v3"
MAX_PR_BATCH = 150

# Judgment cache: one stored answer per (prompt contract, task content, evidence content) pair.
# Evidence is generic: a pull request today; direct commits will be a second ``evidence_kind``.
EVIDENCE_PULL_REQUEST = "pull_request"
JudgmentKey = tuple[str, str, str, str]  # (evidence_kind, evidence_id, evidence_sha256, task_sha256)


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
    if not matches:
        # Gemini sometimes runs JSON syntax into the name ("org/repo},{confidence:"). The name is still
        # stated in full, so accept it when it can only mean one of the PRs with this number.
        matches = [p for p in candidates
                   if re.match(rf'(?:{re.escape(p["organization"])}/)?{re.escape(p["repository"])}(?![\w.-])', reference)]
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


def unresolved_pr_numbers(raw: Any, candidates: list[dict[str, Any]]) -> set[int]:
    """PR numbers the model linked under a repository name that identifies no candidate.

    The model did see a link there, so "not matched" must not be cached for these PRs.
    """
    try:
        parsed = MatchOutput.model_validate(raw)
    except ValidationError:
        return set()
    return {m.pr_number for m in parsed.matches
            if _repo_identity(m.repository, [p for p in candidates if p["number"] == m.pr_number]) is None}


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
    # str(): direct-commit evidence uses "commit:<sha>" in place of a PR number.
    own.sort(key=lambda m: (m["organization"], m["repository"], str(m["pr_number"])))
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


def content_sha256(value: Any) -> str:
    """Stable digest of JSON-serialisable content (sorted keys, no whitespace)."""
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                                     default=str).encode("utf-8")).hexdigest()


def task_model_input(task: dict[str, Any]) -> dict[str, Any]:
    """Exactly the task content the matching model sees; also the task half of a judgment key."""
    due = task.get("due_date")
    return {"task_key": task["task_key"], "title": task["title"], "description": task["description"],
            "acceptance_criteria": task["acceptance_criteria"],
            "due_date": due.isoformat() if due else None}


def task_sha256(task: dict[str, Any]) -> str:
    return content_sha256(task_model_input(task))


def pr_evidence_key(pr: dict[str, Any]) -> tuple[str, str, str]:
    """(evidence_kind, evidence_id, evidence_sha256) for a candidate pull request.

    The digest covers what the model judges a PR on: identity, title, body and commit messages
    (truncated as sent). State and merge facts are deliberately excluded: a PR that merges keeps
    its links, and completion follows its merge facts deterministically (``derive_completion``).
    """
    evidence_id = f'{pr["organization"]}/{pr["repository"]}#{pr["number"]}'
    digest = content_sha256({"organization": pr["organization"], "repository": pr["repository"],
                             "number": pr["number"], "title": pr["title"], "body": (pr["body"] or "")[:1500],
                             "commit_messages": [c["message"][:300] for c in pr["commit_messages"]]})
    return EVIDENCE_PULL_REQUEST, evidence_id, digest


def judgment_keys(tasks: list[dict[str, Any]], pr: dict[str, Any]) -> dict[str, JudgmentKey]:
    """The judgment key of each (task, PR) pair, by task id."""
    evidence = pr_evidence_key(pr)
    return {str(t["task_id"]): (*evidence, task_sha256(t)) for t in tasks}


def pair_judgments(matches: list[dict[str, Any]], tasks: list[dict[str, Any]],
                   prs: list[dict[str, Any]]) -> dict[JudgmentKey, dict[str, Any]]:
    """Turn one validated batch answer into a judgment for every (task, PR) pair it covered.

    A pair the model did not link is a stored "not matched" judgment, so a rerun needs no call.
    """
    best = {(m["task_id"], m["organization"], m["repository"], m["pr_number"]): m
            for m in merge_matches(matches)}
    result: dict[JudgmentKey, dict[str, Any]] = {}
    for pr in prs:
        for task_id, key in judgment_keys(tasks, pr).items():
            match = best.get((task_id, pr["organization"], pr["repository"], pr["number"]))
            result[key] = {"matched": match is not None,
                           "confidence": match["confidence"] if match else None,
                           "reason": match["reason"] if match else None}
    return result


def links_from_judgments(tasks: list[dict[str, Any]], prs: list[dict[str, Any]],
                         judgments: dict[JudgmentKey, dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """Match rows for every judged, matched pair; also the number of pairs with no judgment."""
    links, missing = [], 0
    for pr in prs:
        for task in tasks:
            judgment = judgments.get((*pr_evidence_key(pr), task_sha256(task)))
            if judgment is None:
                missing += 1
            elif judgment["matched"]:
                links.append({"task_id": str(task["task_id"]), "task_key": task["task_key"],
                              "organization": pr["organization"], "repository": pr["repository"],
                              "pr_number": pr["number"], "confidence": judgment["confidence"],
                              "reason": judgment["reason"]})
    return links, missing


COMPLETION_RATIONALES = {
    "done": "A merged high-confidence matched pull request demonstrates the acceptance criteria "
            "as of the project run timestamp.",
    "partial": "Matched pull request work is merged or open, but no merged pull request demonstrates "
               "the acceptance criteria as of the project run timestamp.",
    "stale": "No matched pull request was merged or still open as of the project run timestamp.",
    "none": "No eligible pull request evidence was found.",
}


def derive_completion(tasks: list[dict[str, Any]], matches: list[dict[str, Any]],
                      prs: dict[tuple[str, str, int], dict[str, Any]], *, as_of: datetime) -> list[dict[str, Any]]:
    """Completion per task from its links and PR merge facts as of the run, never from the model.

    done: a high-confidence match ("directly demonstrates acceptance criteria") merged as of the
    run. partial: any other match merged or still open. not_done: no such match. Because links
    are cached on content, an open PR that later merges turns its task done with no model call.
    """
    proposals = []
    for task in tasks:
        task_id = str(task["task_id"])
        own = [(m, prs[(m["organization"], m["repository"], m["pr_number"])]) for m in matches
               if m["task_id"] == task_id and (m["organization"], m["repository"], m["pr_number"]) in prs]

        def merged(pr: dict[str, Any]) -> bool:
            return bool(pr["merged"] and pr["merged_at"] is not None and pr["merged_at"] <= as_of)
        if any(m["confidence"] == "high" and merged(pr) for m, pr in own):
            completion, rationale = "done", COMPLETION_RATIONALES["done"]
        elif any(merged(pr) or pr["state"] == "open" for _, pr in own):
            completion, rationale = "partial", COMPLETION_RATIONALES["partial"]
        else:
            completion, rationale = "not_done", COMPLETION_RATIONALES["stale" if own else "none"]
        proposals.append({"task_id": task_id, "completion": completion, "rationale": rationale})
    return proposals
