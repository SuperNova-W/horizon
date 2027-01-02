"""The note Horizon writes for itself when a project has no hand-written one (T5.4).

A new project used to need a person to explain its vocabulary before its progress list was right
(``project_prompts``). One model call now drafts the same kind of note from the plan, the repository's
documents and its pull request and commit titles. It is background, like the project's own README:
code keeps only terms that really occur in the repository and drops anything that reads like a
verdict or points at a particular change, so a note cannot decide a task.
"""
from __future__ import annotations

import json
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError

from ..llm import output_budget, thinking

PROMPT_FILE = Path(__file__).parent / "prompts" / "project_note_v1.md"
MAX_TOKENS = 4096
MAX_TERMS = 12
MAX_TITLES = 120
MAX_DOCUMENT_CHARS = 20_000
MIN_TITLES = 3  # before that there is nothing to explain
# The same rule the hand-written notes are tested against, plus dates.
NOT_BACKGROUND = re.compile(r"#\s?\d|\b(?=[0-9a-f]*\d)[0-9a-f]{7,40}\b|\bPRs? ?\d|\b20\d\d-\d\d|"
                            r"\b(done|finished|completed?|partial(ly)?|missing|overdue|late|is shown by|proves?)\b", re.I)

TOOL = {"name": "project_note", "description": "Explain the project's vocabulary",
        "input_schema": {"type": "object", "additionalProperties": False,
            "required": ["product", "terms", "practice", "outside"],
            "properties": {"product": {"type": "string"}, "practice": {"type": "string"}, "outside": {"type": "string"},
                "terms": {"type": "array", "items": {"type": "object", "additionalProperties": False,
                    "required": ["term", "meaning"],
                    "properties": {"term": {"type": "string"}, "meaning": {"type": "string"}}}}}}}


class _Term(BaseModel):
    model_config = ConfigDict(extra="forbid")
    term: str
    meaning: str


class _Note(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product: str = ""
    terms: list[_Term] = []
    practice: str = ""
    outside: str = ""


def _sentence(text: str) -> str:
    text = " ".join(text.split())[:300].rstrip(" .")
    return "" if NOT_BACKGROUND.search(text) else text


def render(raw: Any, evidence_text: str) -> str:
    """Prompt text from the model's answer, or "" when nothing usable is left."""
    try:
        note = _Note.model_validate(raw)
    except ValidationError:
        return ""
    seen, terms = evidence_text.casefold(), []
    for item in note.terms[:MAX_TERMS]:
        term, meaning = " ".join(item.term.split())[:60], _sentence(item.meaning)
        if len(term) > 1 and meaning and term.casefold() in seen and not NOT_BACKGROUND.search(term):
            terms.append(f"{term}: {meaning}")
    lines = [("Product", _sentence(note.product)), ("Vocabulary", "; ".join(terms)),
             ("How work landed", _sentence(note.practice)), ("Kept outside the repository", _sentence(note.outside))]
    body = [f"- {label}: {text}." for label, text in lines if text]
    return "\n".join(["Project notes, drafted from the repository. They explain vocabulary and are never evidence:",
                      *body]) if terms and body else ""


def draft(client: Any, model: str, tasks: Sequence[dict[str, Any]], documents: Sequence[str],
          pull_requests: Sequence[dict[str, Any]], commits: Sequence[dict[str, Any]]) -> tuple[str, int]:
    """(note, model calls). Provider errors are raised: the caller already knows how to wait and retry."""
    titles = [str(p["title"])[:160] for p in pull_requests][:MAX_TITLES]
    subjects = [str(c["subject"])[:160] for c in commits][:MAX_TITLES]
    if len(titles) + len(subjects) < MIN_TITLES:
        return "", 0
    text = "\n\n".join(documents)[:MAX_DOCUMENT_CHARS]
    payload = {"plan": [{"title": t["title"], "description": t["description"]} for t in tasks],
               "documents": text, "pull_request_titles": titles, "commit_titles": subjects}
    response = client.messages.create(model=model, max_tokens=output_budget(client, MAX_TOKENS),
        system=PROMPT_FILE.read_text(), tools=[TOOL], tool_choice={"type": "tool", "name": "project_note"},
        messages=[{"role": "user", "content": json.dumps(payload, ensure_ascii=False)}], **thinking(client, "medium"))
    raw = next((block.input for block in response.content if getattr(block, "type", None) == "tool_use"
                and getattr(block, "name", None) == "project_note"), None)
    return render(raw, "\n".join([text, *titles, *subjects])), 1
