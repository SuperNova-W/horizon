"""Strict SOW export, document parsing and structured Claude breakdown (T5.3)."""
from __future__ import annotations

import base64
import hashlib
import re
from datetime import date, datetime
from io import BytesIO
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator, model_validator

# v3 (2026-12-03): adds a recommended pace on the UMD calendar.
# v4 (2026-12-03): detailed, week-sized tasks and at least one task due in every teaching week.
PROMPT_VERSION = "sow-breakdown-v4"
PROMPT_PATH = Path(__file__).parent / "prompts" / "sow_breakdown_v4.md"


def prompt_path(version: str = PROMPT_VERSION) -> Path:
    """The prompt file of a breakdown prompt version. Old versions stay on disk: a semester keeps
    the version it was pinned to, so a SOW that arrives late is broken down the same way."""

    if not re.fullmatch(r"sow-breakdown-v[0-9]+", version or ""):
        raise ValueError(f"Unknown SOW breakdown prompt version {version!r}.")
    path = Path(__file__).parent / "prompts" / (version.replace("-", "_") + ".md")
    if not path.is_file():
        raise ValueError(f"SOW breakdown prompt {version!r} has no prompt file.")
    return path
MAX_OUTPUT_TOKENS = 16384  # a detailed task every week is about 15 to 25 tasks
MAX_SOW_BYTES = 15 * 1024 * 1024


class SowPayloadError(ValueError):
    """Invalid or unsafe People Portal SOW export."""


class SowMetadata(BaseModel):
    model_config = ConfigDict(extra="ignore", strict=True, populate_by_name=True)
    sow_id: str = Field(alias="sowId", min_length=1)
    project_pk: str = Field(alias="projectPk", min_length=1)
    season_type: Literal["FALL", "SPRING"] = Field(alias="seasonType")
    season_year: StrictInt = Field(alias="seasonYear", ge=2000, le=2200)
    file_name: str = Field(alias="fileName", min_length=1, max_length=255)
    content_type: str = Field(alias="contentType", min_length=1)
    sha256: str = Field(min_length=64, max_length=64)
    size_bytes: StrictInt = Field(alias="sizeBytes", gt=0, le=MAX_SOW_BYTES)
    uploaded_by: str = Field(alias="uploadedBy", min_length=1)
    uploaded_at: datetime = Field(alias="uploadedAt")
    download_url: str = Field(alias="downloadUrl", min_length=1)

    @field_validator("sha256")
    @classmethod
    def valid_sha(cls, value: str) -> str:
        if not re.fullmatch(r"[0-9a-f]{64}", value):
            raise ValueError("sha256 must be a lowercase hex digest")
        return value

    @field_validator("uploaded_at", mode="before")
    @classmethod
    def aware_upload_date(cls, value: Any) -> Any:
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        elif isinstance(value, datetime):
            parsed = value
        else:
            raise ValueError("uploadedAt must be an aware ISO timestamp")
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("uploadedAt must include a UTC offset")
        return parsed


def parse_sow_export(payload: Any, season_type: str, season_year: int) -> list[dict[str, Any]]:
    if not isinstance(payload, list):
        raise SowPayloadError("People Portal SOW export must be a JSON array.")
    result: list[dict[str, Any]] = []
    ids: set[str] = set()
    projects: set[str] = set()
    for row in payload:
        try:
            doc = SowMetadata.model_validate(row)
        except Exception:
            # Pydantic includes invalid input values in its rich message; that
            # may contain signed download links, so never copy it to Dagster.
            raise SowPayloadError("Malformed SOW metadata; validation failed.") from None
        if doc.season_type != season_type or doc.season_year != season_year:
            raise SowPayloadError("SOW export contains a document from another semester.")
        if doc.sow_id in ids:
            raise SowPayloadError(f"SOW export contains duplicate sowId {doc.sow_id!r}.")
        if doc.project_pk in projects:
            raise SowPayloadError(f"SOW export contains multiple current SOWs for project {doc.project_pk!r}.")
        parsed = urlparse(doc.download_url)
        if parsed.username or parsed.password or not parsed.hostname or parsed.scheme not in {"https", "http"}:
            raise SowPayloadError("SOW downloadUrl must be absolute and contain no embedded credentials.")
        if parsed.scheme == "http" and parsed.hostname not in {"127.0.0.1", "localhost"}:
            raise SowPayloadError("Non-loopback SOW downloadUrl must use HTTPS.")
        ext = Path(doc.file_name).suffix.lower()
        expected = {".pdf": "application/pdf", ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document"}.get(ext)
        if expected is None or doc.content_type.split(";")[0].strip().lower() != expected:
            raise SowPayloadError("SOW extension and declared content type must be PDF or DOCX and agree.")
        ids.add(doc.sow_id)
        projects.add(doc.project_pk)
        result.append(doc.model_dump())
    return result


class AssigneeClaim(BaseModel):
    model_config = ConfigDict(extra="forbid")
    user_pk: str | None = None
    username: str | None = None
    source_text: str
    source_ref: str


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_key: str = Field(min_length=1, max_length=80)
    title: str = Field(min_length=1, max_length=300)
    description: str
    acceptance_criteria: str
    deliverable_type: Literal["code", "design", "documentation", "research", "other"]
    milestone: str | None
    due_date: date | None
    due_date_source: Literal["stated", "inferred", "none"]
    source_ref: str = Field(min_length=1)
    assignees: list[AssigneeClaim] = Field(default_factory=list)
    # The model's recommended finish date on the UMD calendar (v3). Horizon follows it only
    # when the SOW itself states no date; it is snapped onto a teaching day or replaced by an
    # even pace when missing or out of range (see schedule_tasks).
    recommended_due_date: date | None = None
    pace_rationale: str | None = None

    @model_validator(mode="after")
    def consistent_date(self):
        if self.due_date is None and self.due_date_source != "none":
            raise ValueError("A task without a date must use due_date_source=none.")
        if self.due_date is not None and self.due_date_source == "none":
            raise ValueError("A dated task cannot use due_date_source=none.")
        return self


class Breakdown(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tasks: list[Task]
    warnings: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def unique_keys(self):
        keys = [task.task_key for task in self.tasks]
        if len(set(keys)) != len(keys):
            raise ValueError("task_key values must be unique within one breakdown")
        return self

    def validate_window(self, window_start: date, window_end: date) -> "Breakdown":
        if window_end < window_start:
            raise ValueError("project semester window is inverted")
        for task in self.tasks:
            if task.due_date and not (window_start <= task.due_date <= window_end):
                raise ValueError(f"{task.task_key} due date falls outside the semester window")
        return self


def document_text(file_name: str, content_type: str, content: bytes) -> str | None:
    """Parse actual DOCX text; PDF content is passed to Claude as base64 pages."""
    ext = Path(file_name).suffix.lower()
    if ext == ".pdf" and content_type.split(";")[0].lower() == "application/pdf":
        if not content.startswith(b"%PDF-"):
            raise ValueError("SOW content is not a PDF document")
        from pypdf import PdfReader
        reader = PdfReader(BytesIO(content), strict=True)
        if not reader.pages:
            raise ValueError("PDF SOW contains no pages")
        return None
    if ext == ".docx" and "wordprocessingml.document" in content_type:
        from docx import Document
        from docx.oxml.table import CT_Tbl
        from docx.oxml.text.paragraph import CT_P
        from docx.table import Table
        from docx.text.paragraph import Paragraph

        doc = Document(BytesIO(content))
        parts: list[str] = []
        for block in doc.element.body.iterchildren():
            if isinstance(block, CT_P):
                text = Paragraph(block, doc).text.strip()
                if text:
                    parts.append(text)
            elif isinstance(block, CT_Tbl):
                table = Table(block, doc)
                for row in table.rows:
                    cells = [cell.text.strip() for cell in row.cells]
                    if any(cells):
                        parts.append(" | ".join(cells))
        text = "\n".join(parts).strip()
        if not text:
            raise ValueError("DOCX SOW contains no readable text")
        return text
    raise ValueError("SOW file extension/content type is unsupported")


def validate_download(metadata: dict[str, Any], content: bytes) -> None:
    if len(content) != metadata["size_bytes"]:
        raise ValueError(f"SOW {metadata['sow_id']} size does not match People Portal metadata")
    digest = hashlib.sha256(content).hexdigest()
    if digest != metadata["sha256"]:
        raise ValueError(f"SOW {metadata['sow_id']} SHA-256 does not match People Portal metadata")
    document_text(metadata["file_name"], metadata["content_type"], content)


def tool_spec() -> dict[str, Any]:
    claim = {"type": "object", "additionalProperties": False, "required": ["user_pk", "username", "source_text", "source_ref"], "properties": {"user_pk": {"type": ["string", "null"]}, "username": {"type": ["string", "null"]}, "source_text": {"type": "string"}, "source_ref": {"type": "string"}}}
    nullable = {"type": ["string", "null"]}
    task = {"type": "object", "additionalProperties": False, "required": ["task_key", "title", "description", "acceptance_criteria", "deliverable_type", "milestone", "due_date", "due_date_source", "source_ref", "assignees", "recommended_due_date", "pace_rationale"], "properties": {
        "task_key": {"type": "string"}, "title": {"type": "string"}, "description": {"type": "string"}, "acceptance_criteria": {"type": "string"},
        "deliverable_type": {"type": "string", "enum": ["code", "design", "documentation", "research", "other"]}, "milestone": nullable,
        "due_date": nullable, "due_date_source": {"type": "string", "enum": ["stated", "inferred", "none"]}, "source_ref": {"type": "string"}, "assignees": {"type": "array", "items": claim},
        "recommended_due_date": nullable, "pace_rationale": nullable}}
    return {"name": "sow_breakdown", "description": "Return the complete structured SOW task breakdown.", "strict": True, "input_schema": {"type": "object", "additionalProperties": False, "required": ["tasks", "warnings"], "properties": {"tasks": {"type": "array", "items": task}, "warnings": {"type": "array", "items": {"type": "string"}}}}}


def build_messages(*, file_name: str, content_type: str, content: bytes, project_name: str, window_start: date, window_end: date, today: date,
                   calendar: str | None = None, schedule_window: tuple[date, date] | None = None,
                   weeks: list[tuple[date, date]] | None = None,
                   prompt_version: str = PROMPT_VERSION) -> tuple[str, list[dict[str, Any]]]:
    instructions = prompt_path(prompt_version).read_text()
    text = f"Project: {project_name}\nSemester window: {window_start} through {window_end}\nToday's date: {today}\n"
    if calendar and schedule_window:
        text += (f"\nUniversity of Maryland academic calendar:\n{calendar}\n"
                 f"Recommended pace window: {schedule_window[0]} through {schedule_window[1]}\n")
    if weeks:
        text += (f"\nTeaching weeks in the pace window ({len(weeks)}; each needs at least one task with its "
                 "recommended_due_date inside it):\n"
                 + "\n".join(f"Week {n}: {a:%a %b %d} to {b:%a %b %d}" for n, (a, b) in enumerate(weeks, 1)) + "\n")
    user: list[dict[str, Any]] = [{"type": "text", "text": text + "\nAnalyze the attached SOW."}]
    parsed = document_text(file_name, content_type, content)
    if parsed is None:
        user.append({"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": base64.b64encode(content).decode("ascii")}})
    else:
        user[0]["text"] += "\n\nSOW text (extracted from the actual DOCX):\n" + parsed
    return instructions, [{"role": "user", "content": user}]


def structured_call(client: Any, *, model: str, messages: list[dict[str, Any]], system: str, window_start: date, window_end: date,
                    used_models: list[str] | None = None, term: Any = None,
                    pace_window: tuple[date, date] | None = None) -> tuple[Breakdown, dict[str, Any]]:
    """``used_models``, when given, collects the model that actually answered each attempt.

    An invalid result is retried once. With ``term`` and ``pace_window``, a valid plan that leaves
    a teaching week without a task is also sent back once, naming the empty weeks; if the second
    plan still leaves gaps it is kept with a warning, and ``schedule_tasks`` fills what it can.
    """
    from ..academic_calendar import teaching_weeks

    last_error: Exception | None = None
    schema_retries, coverage_retries = 1, 1
    while True:
        response = client.messages.create(model=model, max_tokens=MAX_OUTPUT_TOKENS, system=system, messages=messages,
                                          tools=[tool_spec()], tool_choice={"type": "tool", "name": "sow_breakdown"})
        if used_models is not None:
            used_models.append(str(getattr(response, "model", None) or model))
        blocks = getattr(response, "content", [])
        block = next((item for item in blocks if getattr(item, "type", None) == "tool_use" and getattr(item, "name", None) == "sow_breakdown"), None)
        raw = block.input if block is not None else None
        result = None
        if getattr(response, "stop_reason", None) == "max_tokens":
            # A cut-short call can still parse as a valid but incomplete plan; never keep it.
            last_error = ValueError("The model's sow_breakdown answer was cut off at the output limit")
        elif raw is None:
            last_error = ValueError("The model response omitted the required sow_breakdown tool result")
        else:
            try:
                result = Breakdown.model_validate(raw).validate_window(window_start, window_end)
            except Exception as exc:
                last_error = exc
        if result is None:
            if schema_retries == 0:
                raise ValueError("The model returned an invalid SOW breakdown after one retry.") from last_error
            schema_retries -= 1
            # A user turn that names the actual problem. An assistant-final turn is a prefill that
            # current Claude models reject, and it never told the model what was wrong.
            detail = str(last_error)[:1500]
            messages = [*messages, {"role": "user", "content": (
                "Your previous sow_breakdown result was rejected: " + detail
                + "\nReturn the complete breakdown again with every schema and date error corrected.")}]
            continue
        empty = uncovered_weeks(result.tasks, term, pace_window) if term is not None and pace_window else []
        if not empty:
            return result, raw
        if coverage_retries == 0:
            result.warnings.append(f"The plan left {len(empty)} teaching week(s) without a task: "
                                   + ", ".join(f"{a:%b %d}" for a, _ in empty) + ".")
            return result, raw
        coverage_retries -= 1
        feedback = (f"Not accepted: {len(empty)} teaching week(s) have no task due. Every teaching week needs at least "
                    f"one task with its recommended_due_date inside it; you returned {len(result.tasks)} task(s) for "
                    f"{len(teaching_weeks(term, pace_window))} weeks. Weeks without a task: "
                    + "; ".join(f"{a:%a %b %d} to {b:%a %b %d}" for a, b in empty)
                    + ". Return the complete breakdown again: split deliverables into their sequential steps and keep "
                      "every description and acceptance criterion detailed.")
        # Ask again from the original request plus the feedback, rather than replaying the rejected
        # call: Gemini 3 rejects a replayed function call that lacks its thought signature.
        messages = [*messages, {"role": "user", "content": feedback}]


def _planned(tasks: list[Task], term: Any, window: tuple[date, date]) -> list[tuple[date | None, str, str | None]]:
    from ..academic_calendar import even_pace, to_teaching_day

    fallback = even_pace(term, window, len(tasks)) if term is not None else []
    scheduled: list[tuple[date | None, str, str | None]] = []
    for index, task in enumerate(tasks):
        if task.due_date is not None:
            scheduled.append((task.due_date, "sow", None))
        elif term is None:
            scheduled.append((None, "sow", None))
        elif task.recommended_due_date is not None and window[0] <= task.recommended_due_date <= window[1]:
            day = to_teaching_day(term, task.recommended_due_date, window)
            note = (task.pace_rationale or "").strip() or None
            scheduled.append((day, "recommended_pace", note))
        else:
            scheduled.append((fallback[index] if fallback else None, "recommended_pace",
                              "Even pace over the semester's teaching days (no usable recommendation)."))
    return scheduled


def _empty_weeks(dates: list[date | None], weeks: list[tuple[date, date]]) -> list[tuple[date, date]]:
    return [week for week in weeks if not any(day is not None and week[0] <= day <= week[1] for day in dates)]


def uncovered_weeks(tasks: list[Task], term: Any, window: tuple[date, date]) -> list[tuple[date, date]]:
    """The teaching weeks in which the model's plan has no task due."""
    from ..academic_calendar import teaching_weeks

    return _empty_weeks([day for day, _, _ in _planned(tasks, term, window)], teaching_weeks(term, window))


def schedule_tasks(tasks: list[Task], term: Any, window: tuple[date, date]) -> list[tuple[date | None, str, str | None]]:
    """Each task's effective (due_date, schedule_basis, schedule_note).

    A date the SOW states (or that is anchored in it) always wins: basis "sow". Otherwise the
    model's recommended date is followed, snapped onto a UMD teaching day inside the window;
    a missing or out-of-window recommendation falls back to an even pace over the teaching days.
    Without a known UMD semester, undated tasks stay undated.

    Every teaching week must have a task due. If the plan leaves one empty and there are enough
    paced tasks, the paced tasks are re-spread in their planned order so each week the SOW's own
    dates leave open gets at least one; a too-short plan is left as it is (its breakdown warns).
    """
    from ..academic_calendar import teaching_weeks

    scheduled = _planned(tasks, term, window)
    if term is None:
        return scheduled
    weeks = teaching_weeks(term, window)
    if not _empty_weeks([day for day, _, _ in scheduled], weeks):
        return scheduled
    open_weeks = _empty_weeks([day for day, basis, _ in scheduled if basis == "sow"], weeks)
    paced = sorted((i for i, (_, basis, _) in enumerate(scheduled) if basis == "recommended_pace"),
                   key=lambda i: (scheduled[i][0] or window[1], i))
    if not open_weeks or len(paced) < len(open_weeks):
        return scheduled
    moved = list(scheduled)
    for position, index in enumerate(paced):
        first, last = open_weeks[position * len(open_weeks) // len(paced)]
        day, basis, note = scheduled[index]
        if day is not None and first <= day <= last:
            continue
        reason = "Moved so every teaching week has a task due."
        moved[index] = (last, basis, f"{note} {reason}" if note else reason)
    return moved
