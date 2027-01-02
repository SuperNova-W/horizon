"""Per-project on/off switches (pipeline/project_settings.yaml).

``in_horizon: false`` is applied once, where projects enter the pipeline: the project is stored as
archived, and every later stage already leaves archived projects out. ``progress_list: false`` drops
the project's SOW before it is stored, so no SOW stage has anything to work on.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

from .project_sources import ProjectRow

SETTINGS_FILE = Path(__file__).parent / "project_settings.yaml"


@dataclass(frozen=True)
class ProjectSettings:
    """Casefolded project names with a switch turned off."""

    left_out: frozenset[str] = frozenset()
    no_progress_list: frozenset[str] = frozenset()

    def in_horizon(self, name: str) -> bool:
        return name.casefold() not in self.left_out

    def has_progress_list(self, name: str) -> bool:
        return name.casefold() not in self.no_progress_list


def load_project_settings(path: Path | None = None) -> ProjectSettings:
    """Read the switches. A typo fails loudly: it would silently keep a project in the pipeline."""
    file = path or SETTINGS_FILE
    raw = yaml.safe_load(file.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict) or set(raw) - {"projects"}:
        raise ValueError(f"{file.name} may only have a 'projects' section.")
    projects = raw.get("projects") or {}
    if not isinstance(projects, dict):
        raise ValueError(f"{file.name}: projects maps project names to switches.")
    off: dict[str, set[str]] = {"in_horizon": set(), "progress_list": set()}
    for name, switches in projects.items():
        if not isinstance(name, str) or not isinstance(switches, dict) or not switches:
            raise ValueError(f"{file.name}: {name!r} must list at least one switch.")
        for key, value in switches.items():
            if key not in off:
                raise ValueError(f"{file.name}: {name} has an unknown switch {key!r}.")
            if not isinstance(value, bool):
                raise ValueError(f"{file.name}: {key} for {name} must be true or false.")
            if not value:
                off[key].add(name.casefold())
    return ProjectSettings(frozenset(off["in_horizon"]), frozenset(off["progress_list"]))


def leave_out(projects: Iterable[ProjectRow], settings: ProjectSettings) -> list[ProjectRow]:
    """The same projects, with those switched off marked archived."""
    return [project if settings.in_horizon(project.name) else replace(project, archived=True)
            for project in projects]


def projects_without_progress_list(connection, season_type: str, season_year: int,
                                   settings: ProjectSettings | None = None) -> frozenset[str]:
    """Project pks of the semester whose SOW, if any, Horizon ignores."""
    settings = settings or load_project_settings()
    rows = connection.execute(
        "SELECT project_pk,name FROM horizon_gt_features.projects WHERE season_type=%s AND season_year=%s",
        (season_type, season_year)).fetchall()
    return frozenset(pk for pk, name in rows if not settings.has_progress_list(name))


def unwanted_sow_projects(connection, season_type: str, season_year: int,
                          settings: ProjectSettings | None = None) -> frozenset[str]:
    """Project pks whose SOW must not enter the pipeline: left out, archived or without a progress list."""
    archived = connection.execute(
        """SELECT project_pk FROM horizon_gt_features.projects
            WHERE season_type=%s AND season_year=%s AND archived""", (season_type, season_year)).fetchall()
    return frozenset(row[0] for row in archived) | projects_without_progress_list(
        connection, season_type, season_year, settings)
