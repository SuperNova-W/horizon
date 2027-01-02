"""Direct commits as SOW task evidence (T5.4), for teams that push without pull requests.

A direct commit is on the default branch, has one parent (not a merge), is not linked to any
pull request, and does not name one of the repository's PRs in its subject (a squash or merge of
that PR, which the PR already covers). It counts like a merged PR as of its commit time.

Judgments share the content-keyed cache with PRs under ``evidence_kind = "commit"`` and their own
prompt contract, so adding commits never re-judges cached PR pairs.
"""
from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ..llm import output_budget, thinking
from . import proof
from .project_prompts import with_project_prompt
from .sow_matching import content_sha256, task_model_input, task_sha256

PROMPT_VERSION = "sow-commit-match-v2"  # v2 (2026-12-30): see sow-match-v3
PROMPT_FILE = Path(__file__).parent / "prompts" / "sow_commit_match_v2.md"
EVIDENCE_COMMIT = "commit"
MAX_COMMIT_BATCH = 200
MAX_TOKENS = 16384
_PR_REFERENCE = re.compile(r"#(\d+)")
# A commit this small, or one that only changes tooling or formatting, cannot prove a task on its own.
MIN_PROOF_LINES = 40
_NOT_PROOF = re.compile(r"^(?:ci|style|chore|build|revert|reapply)\b", re.IGNORECASE)

TOOL = {"name": "sow_commit_match", "description": "Match supplied tasks and direct commits",
        "input_schema": {"type": "object", "additionalProperties": False, "required": ["matches"],
            "properties": {"matches": {"type": "array", "items": {"type": "object", "additionalProperties": False,
                "required": ["task_key", "commit_id", "confidence", "reason"],
                "properties": {"task_key": {"type": "string"}, "commit_id": {"type": "string"},
                               "confidence": {"enum": ["high", "medium", "low"]},
                               "reason": {"type": "string"}}}}}}}


class _Match(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_key: str
    commit_id: str
    confidence: Literal["high", "medium", "low"]
    reason: str = Field(min_length=1)


class _Output(BaseModel):
    model_config = ConfigDict(extra="forbid")
    matches: list[_Match]


def judgment_version(project_note: str = "") -> tuple[str, str]:
    return PROMPT_VERSION, content_sha256({"prompt_version": PROMPT_VERSION, "tool": TOOL,
                                           "prompt": with_project_prompt(PROMPT_FILE.read_text(), project_note),
                                           **proof.contract()})


def can_prove(commit: dict[str, Any]) -> bool:
    return (commit["lines_added"] or 0) >= MIN_PROOF_LINES and not _NOT_PROOF.match(commit["subject"] or "")


def candidate_commits(connection, repositories: list[tuple[str, str]], start, end,
                      as_of: datetime) -> list[dict[str, Any]]:
    """Direct commits in ``repositories`` committed inside the work window and by ``as_of``."""
    result = []
    for organization, repository in repositories:
        pr_numbers = {row[0] for row in connection.execute(
            """SELECT number FROM horizon_gt_features.gitea_pull_requests
                WHERE organization=%s AND repository=%s""", (organization, repository)).fetchall()}
        rows = connection.execute(
            """SELECT g.commit_sha,g.subject,g.authentik_user_pk,g.committed_at,g.files_changed,
                      g.lines_added,g.lines_deleted
                 FROM horizon_gt_features.git_commits g
                WHERE g.organization=%s AND g.repository=%s AND g.on_default_branch
                  AND cardinality(g.parent_shas)=1
                  AND g.committed_at::date BETWEEN %s AND %s AND g.committed_at<=%s
                  AND NOT EXISTS (SELECT 1 FROM horizon_gt_features.pr_linked_commit_messages l
                                   WHERE l.organization=g.organization AND l.repository=g.repository
                                     AND l.commit_sha=g.commit_sha)
                ORDER BY g.committed_at,g.commit_sha""",
            (organization, repository, start, end, as_of)).fetchall()
        for sha, subject, author_pk, committed_at, files, added, deleted in rows:
            if {int(n) for n in _PR_REFERENCE.findall(subject or "")} & pr_numbers:
                continue  # the squash or merge commit of a PR: the PR is the evidence
            result.append({"organization": organization, "repository": repository, "sha": sha,
                           "subject": (subject or "")[:300], "author_pk": author_pk,
                           "committed_at": committed_at, "files_changed": files,
                           "lines_added": added, "lines_deleted": deleted})
    return result


def evidence_key(commit: dict[str, Any]) -> tuple[str, str, str]:
    evidence_id = f'{commit["organization"]}/{commit["repository"]}@{commit["sha"]}'
    digest = content_sha256({key: commit[key] for key in ("organization", "repository", "sha", "subject",
                                                          "files_changed", "lines_added", "lines_deleted")})
    return EVIDENCE_COMMIT, evidence_id, digest


def judgment_keys(tasks: list[dict[str, Any]], commit: dict[str, Any]) -> dict[str, tuple[str, str, str, str]]:
    evidence = evidence_key(commit)
    return {str(t["task_id"]): (*evidence, task_sha256(t)) for t in tasks}


def batches(commits: list[dict[str, Any]], size: int = MAX_COMMIT_BATCH) -> list[list[dict[str, Any]]]:
    return [commits[i:i + size] for i in range(0, len(commits), size)]


def call(client: Any, model: str, tasks: list[dict[str, Any]], commits: list[dict[str, Any]],
         *, stop_reasons: list[str] | None = None, answered_models: list[str] | None = None,
         project_note: str = "") -> Any:
    """One model call; ``None`` when the answer is missing or cut off at the output limit."""
    commit_input = [{"commit_id": f"C{index}", "repository": c["repository"], "subject": c["subject"],
                     "committed_on": c["committed_at"].date().isoformat(), "files_changed": c["files_changed"],
                     "lines_added": c["lines_added"], "lines_deleted": c["lines_deleted"]}
                    for index, c in enumerate(commits, 1)]
    response = client.messages.create(
        model=model, max_tokens=output_budget(client, MAX_TOKENS), tools=[TOOL],
        system=with_project_prompt(PROMPT_FILE.read_text(), project_note),
        tool_choice={"type": "tool", "name": TOOL["name"]},
        messages=[{"role": "user", "content": json.dumps({"tasks": [task_model_input(t) for t in tasks],
                                                          "commits": commit_input})}],
        **thinking(client, "high"))
    stop = str(getattr(response, "stop_reason", "") or "")
    if stop_reasons is not None:
        stop_reasons.append(stop)
    if answered_models is not None:
        answered_models.append(str(getattr(response, "model", None) or model))
    if stop == "max_tokens":
        return None
    return next((block.input for block in response.content
                 if getattr(block, "type", None) == "tool_use" and getattr(block, "name", None) == TOOL["name"]), None)


def validate(raw: Any, tasks: list[dict[str, Any]], commits: list[dict[str, Any]],
             *, batch_index: int = 0) -> tuple[list[dict[str, Any]] | None, list[str]]:
    """Validated links, or ``None`` when the whole answer is unusable (never cached)."""
    try:
        parsed = _Output.model_validate(raw)
    except ValidationError:
        return None, [f"commit batch {batch_index}: malformed matching tool output dropped"]
    task_by_key = {t["task_key"]: t for t in tasks}
    by_id = {f"C{index}": c for index, c in enumerate(commits, 1)}
    links, warnings, rank = {}, [], {"low": 0, "medium": 1, "high": 2}
    for match in parsed.matches:
        task, commit = task_by_key.get(match.task_key), by_id.get(match.commit_id.strip())
        if task is None or commit is None or not match.reason.strip():
            warnings.append(f"commit batch {batch_index}: invalid task key or commit id dropped")
            continue
        key = (str(task["task_id"]), commit["organization"], commit["repository"], commit["sha"])
        confidence = "medium" if match.confidence == "high" and not can_prove(commit) else match.confidence
        if key not in links or rank[confidence] > rank[links[key]["confidence"]]:
            links[key] = {"task_id": key[0], "task_key": task["task_key"], "organization": key[1],
                          "repository": key[2], "commit_sha": key[3], "committed_at": commit["committed_at"],
                          "confidence": confidence, "reason": match.reason.strip()[:1000]}
    return [links[k] for k in sorted(links)], warnings


def pair_judgments(links: list[dict[str, Any]], tasks: list[dict[str, Any]],
                   commits: list[dict[str, Any]]) -> dict[tuple[str, str, str, str], dict[str, Any]]:
    """A judgment for every (task, commit) pair the answer covered, matched or not."""
    best = {(m["task_id"], m["organization"], m["repository"], m["commit_sha"]): m for m in links}
    result = {}
    for commit in commits:
        for task_id, key in judgment_keys(tasks, commit).items():
            match = best.get((task_id, commit["organization"], commit["repository"], commit["sha"]))
            result[key] = {"matched": match is not None, "confidence": match["confidence"] if match else None,
                           "reason": match["reason"] if match else None}
    return result


def links_from_judgments(tasks: list[dict[str, Any]], commits: list[dict[str, Any]],
                         judgments: dict) -> tuple[list[dict[str, Any]], int]:
    links, missing = [], 0
    for commit in commits:
        evidence = evidence_key(commit)
        for task in tasks:
            judgment = judgments.get((*evidence, task_sha256(task)))
            if judgment is None:
                missing += 1
            elif judgment["matched"]:
                links.append({"task_id": str(task["task_id"]), "task_key": task["task_key"],
                              "organization": commit["organization"], "repository": commit["repository"],
                              "commit_sha": commit["sha"], "committed_at": commit["committed_at"],
                              "confidence": judgment["confidence"], "reason": judgment["reason"]})
    return links, missing
