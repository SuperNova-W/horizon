"""Second look at the matching answer, one task at a time (T5.4).

The matching call reads every pull request at once and tends to spread them over the tasks like a
timeline, so a drawing fix became "user testing" (2026-12-30). This call asks the opposite question,
"what proves this task?", and code checks that each quoted proof really is in the evidence. Only a
proven link keeps "high" confidence, which is what makes a task done.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ..llm import output_budget, thinking
from .project_prompts import with_project_prompt
from .retrieval import Retriever
from .sow_matching import task_model_input

PROMPT_FILE = Path(__file__).parent / "prompts" / "sow_proof_v1.md"
MAX_TOKENS = 8192
MIN_QUOTE_CHARS = 12
TASKS_PER_CALL = 5  # with 14 tasks in one call the answers changed from run to run

TOOL = {"name": "sow_proof", "description": "Say what proves each task",
        "input_schema": {"type": "object", "additionalProperties": False, "required": ["verdicts"],
            "properties": {"verdicts": {"type": "array", "items": {"type": "object", "additionalProperties": False,
                "required": ["task_key", "closest_work", "verdict", "proofs"],
                "properties": {"task_key": {"type": "string"}, "closest_work": {"type": "string"},
                    "verdict": {"enum": ["proven", "partly", "none"]},
                    "proofs": {"type": "array", "items": {"type": "object", "additionalProperties": False,
                        "required": ["item", "quote", "reason"],
                        "properties": {"item": {"type": "string"}, "quote": {"type": "string"},
                                       "reason": {"type": "string"}}}}}}}}}}


class _Proof(BaseModel):
    model_config = ConfigDict(extra="forbid")
    item: str
    quote: str
    reason: str = Field(min_length=1)


class _Verdict(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_key: str
    closest_work: str = ""  # makes the model look before it decides; not stored
    verdict: Literal["proven", "partly", "none"]
    proofs: list[_Proof] = []


class _Output(BaseModel):
    model_config = ConfigDict(extra="forbid")
    verdicts: list[_Verdict]


def contract() -> dict[str, Any]:
    """What a cached judgment depends on besides the matching prompt itself."""
    return {"proof_prompt": PROMPT_FILE.read_text(), "proof_tool": TOOL}


def can_count(pr: dict[str, Any]) -> bool:
    """A pull request closed without merging never makes a task done, so it is not offered as proof."""
    return bool(pr["merged"]) or pr["state"] != "closed"


def pr_item(pr: dict[str, Any]) -> dict[str, Any]:
    return {"kind": "pull_request", "repository": pr["repository"], "number": pr["number"], "title": pr["title"],
            "merged": bool(pr["merged"]),
            "description": (pr["body"] or "")[:1500],
            "commit_messages": [c["message"][:300] for c in pr["commit_messages"]]}


def commit_item(commit: dict[str, Any]) -> dict[str, Any]:
    return {"kind": "commit", "repository": commit["repository"], "subject": commit["subject"],
            "lines_added": commit["lines_added"]}


def check(client: Any, model: str, tasks: list[dict[str, Any]], items: list[dict[str, Any]],
          *, retriever: Retriever | None = None, expected: set[str] = frozenset(),
          project_note: str = "") -> tuple[dict[str, dict[str, Any]], int]:
    """``_ask`` for every task, then once more, alone, for each unproven ``expected`` task.

    The model sometimes answers "none" for a whole group it skimmed: judging five finished projects from
    scratch, most mistakes were finished tasks it had passed over (2027-01-01). On its own a task gets the
    whole call and its own best evidence. It keeps the better answer; quotes are checked the same way.
    """
    result, calls = _ask(client, model, tasks, items, retriever=retriever, project_note=project_note)
    doubted = [t for t in tasks if t["task_key"] in expected
               and result.get(t["task_key"], {}).get("verdict") in ("partly", "none")]
    if doubted:
        again, extra = _ask(client, model, doubted, items, retriever=retriever, project_note=project_note,
                             tasks_per_call=1)
        calls += extra
        rank = {"none": 0, "partly": 1, "proven": 2}
        for key, verdict in again.items():
            if rank[verdict["verdict"]] > rank[result[key]["verdict"]]:
                result[key] = verdict
    return result, calls


def _plain(text: str) -> str:
    return " ".join(re.findall(r"\w+", (text or "").lower()))


def quoted(quote: str, item: dict[str, Any]) -> bool:
    """Whether the quote is really in the item, ignoring case, punctuation and line breaks."""
    wanted = _plain(quote)
    head = item.get("title") or item.get("subject") or ""
    texts = [head, item.get("description", ""), *item.get("commit_messages", [])]
    if not wanted or (len(wanted) < MIN_QUOTE_CHARS and wanted != _plain(head)):
        return False
    return any(f" {wanted} " in f" {_plain(text)} " for text in texts)


def _ask(client: Any, model: str, tasks: list[dict[str, Any]], items: list[dict[str, Any]],
         *, retriever: Retriever | None = None, project_note: str = "",
         tasks_per_call: int = TASKS_PER_CALL) -> tuple[dict[str, dict[str, Any]], int]:
    """``{task_key: {"verdict", "proofs": {item index: reason}}}`` and the number of calls made.

    ``retriever`` picks the evidence, the leads and the past corrections each group sees; without
    one, a group sees every item.
    A task missing from the result got no usable answer: its pairs must not be cached.
    """
    evidence = [{"item": f"E{index}", **item} for index, item in enumerate(items, 1)]
    by_id = {entry["item"]: index for index, entry in enumerate(evidence)}
    result: dict[str, dict[str, Any]] = {}
    pending = [tasks[i:i + tasks_per_call] for i in range(0, len(tasks), tasks_per_call)] if items else []
    calls = 0
    while pending:
        group = pending.pop(0)
        shown = retriever.evidence(group) if retriever else range(len(items))
        payload = {"tasks": [{**{k: v for k, v in task_model_input(t).items() if k != "due_date"},
                              "leads": [f"E{index + 1}" for index in (retriever.leads(t) if retriever else [])]}
                             for t in group],
                   "evidence": [evidence[index] for index in shown]}
        if examples := retriever.lessons(group) if retriever else []:
            payload["reviewed_examples"] = examples
        response = client.messages.create(
            model=model, max_tokens=output_budget(client, MAX_TOKENS), tools=[TOOL],
            system=with_project_prompt(PROMPT_FILE.read_text(), project_note),
            tool_choice={"type": "tool", "name": TOOL["name"]},
            messages=[{"role": "user", "content": json.dumps(payload)}],
            **thinking(client, "high"))
        calls += 1
        raw = None if str(getattr(response, "stop_reason", "") or "") == "max_tokens" else next(
            (block.input for block in response.content if getattr(block, "type", None) == "tool_use"
             and getattr(block, "name", None) == TOOL["name"]), None)
        try:
            verdicts = _Output.model_validate(raw).verdicts
        except ValidationError:
            verdicts = []
        wanted = {t["task_key"] for t in group}
        for verdict in verdicts:
            if verdict.task_key not in wanted or verdict.task_key in result:
                continue
            proofs = {by_id[p.item.strip()]: p.reason.strip()[:1000] for p in verdict.proofs
                      if p.item.strip() in by_id and quoted(p.quote, items[by_id[p.item.strip()]])}
            strongest = next(iter(proofs), None)
            if strongest is not None and items[strongest].get("merged") is False:
                # The deciding work is still open. A merged helper cited beside it must not make the task done.
                proofs = {strongest: proofs[strongest]}
            # "Proven" without one genuine quote is only a claim.
            settled = "partly" if verdict.verdict == "proven" and not proofs else verdict.verdict
            result[verdict.task_key] = {"verdict": settled, "proofs": proofs if settled == "proven" else {}}
        left = [t for t in group if t["task_key"] not in result]
        if left and len(group) > 1:  # ask again for the missing tasks, in smaller groups
            half = max(1, len(left) // 2) if len(left) == len(group) else len(left)
            pending[:0] = [part for part in (left[:half], left[half:]) if part]
    return result, calls


def settle(judgment: dict[str, Any], verdict: dict[str, Any], proof_reason: str | None) -> dict[str, Any]:
    """One (task, evidence) judgment after the check."""
    if proof_reason is not None:
        return {**judgment, "matched": True, "confidence": "high", "reason": proof_reason}
    if not judgment["matched"]:
        return judgment
    if verdict["verdict"] == "none":
        return {**judgment, "matched": False, "confidence": None, "reason": None}
    return {**judgment, "confidence": "medium"} if judgment["confidence"] == "high" else judgment
