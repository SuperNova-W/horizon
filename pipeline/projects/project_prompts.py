"""Per-project notes appended to the shared SOW prompts.

One Markdown file per project and semester, ``prompts/projects/<season>-<year>/<project-name>.md``.
A note explains the team's vocabulary, how its work landed, and what its repositories cannot show.
It is background, never evidence: no pull request numbers, commit ids or verdicts, or the model
repeats the note instead of reading the work. A project without a file uses the shared prompt alone. Editing a file re-judges only that project,
because the note is part of its cached judgments' key.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Any

PROJECT_PROMPT_DIR = Path(__file__).parent / "prompts" / "projects"


def project_slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", re.sub(r"['’]", "", (name or "").lower())).strip("-")


def project_prompt(name: str, season_type: str, season_year: int) -> str:
    path = PROJECT_PROMPT_DIR / f"{season_type.lower()}-{season_year}" / f"{project_slug(name)}.md"
    return path.read_text().strip() if project_slug(name) and path.is_file() else ""


def load_project_prompts(connection: Any, season_type: str, season_year: int) -> dict[str, str]:
    """Notes by project key, for the season's projects that have a file."""
    rows = connection.execute(
        "SELECT project_pk,friendly_name FROM horizon_gt_features.projects WHERE season_type=%s AND season_year=%s",
        (season_type, season_year)).fetchall()
    notes = {pk: project_prompt(name, season_type, season_year) for pk, name in rows}
    return {pk: text for pk, text in notes.items() if text}


def with_project_prompt(shared: str, note: str) -> str:
    return f"{shared.rstrip()}\n\n{note}\n" if note else shared
