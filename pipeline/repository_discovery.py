"""Find a project's repositories that live outside its Gitea organization (T1.1).

Some teams keep their code in a member's personal repository on the club Gitea instead of the
project organization. A personal repository belongs to project P when, among its owner and its
collaborators:

* the owner is on P's roster;
* at least ``MIN_MEMBERS`` people are on P's roster, and they are more than half of everyone; and
* no other project has as many of them.

Repositories last updated before P's window started are not considered for P. Forks, empty
repositories and organization-owned repositories are filtered out before this rule runs. A
repository with a near miss (an owner-less majority, a tie, or a minority) is reported as
unclear and left out; pipeline/project_repositories.yaml can include or exclude it by hand.

Pure logic: no network, no database.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

from .project_sources import ProjectMemberRow, ProjectRow

MIN_MEMBERS = 2


@dataclass(frozen=True)
class OutsideCandidate:
    owner: str
    name: str
    default_branch: str
    updated_at: datetime | None
    people: frozenset[str]  # casefolded logins: the owner and every collaborator

    @property
    def slug(self) -> str:
        return f"{self.owner}/{self.name}"


@dataclass(frozen=True)
class DiscoveryDecision:
    candidate: OutsideCandidate
    project_pk: str | None  # set only when attached
    project_name: str | None  # the leading project, also for unclear decisions
    members: int
    reason: str  # attached | tie | owner_not_member | minority


def roster_logins(members: Iterable[ProjectMemberRow]) -> dict[str, frozenset[str]]:
    """Project pk -> casefolded usernames, the same identity rule as resolve_gitea_login."""
    logins: dict[str, set[str]] = {}
    for member in members:
        if (member.username or "").strip():
            logins.setdefault(member.project_pk, set()).add(member.username.strip().casefold())
    return {pk: frozenset(names) for pk, names in logins.items()}


def decide(candidate: OutsideCandidate, projects: list[ProjectRow],
           logins: dict[str, frozenset[str]], *, min_members: int = MIN_MEMBERS) -> DiscoveryDecision | None:
    """The decision for one candidate, or None when it is plainly someone's personal repository."""
    counts = []
    for project in projects:
        if project.archived:
            continue
        if candidate.updated_at is not None and candidate.updated_at.date() < project.window_start:
            continue
        overlap = len(candidate.people & logins.get(project.project_pk, frozenset()))
        if overlap:
            counts.append((overlap, project))
    if not counts:
        return None
    counts.sort(key=lambda item: (-item[0], item[1].project_pk))
    best, project = counts[0]
    if best < min_members:
        return None
    tied = len(counts) > 1 and counts[1][0] == best
    owner_member = candidate.owner.casefold() in logins.get(project.project_pk, frozenset())
    if tied:
        reason = "tie"
    elif not owner_member:
        reason = "owner_not_member"
    elif best * 2 <= len(candidate.people):
        reason = "minority"
    else:
        reason = "attached"
    return DiscoveryDecision(candidate, project.project_pk if reason == "attached" else None,
                             project.name, best, reason)


__all__ = ["MIN_MEMBERS", "DiscoveryDecision", "OutsideCandidate", "decide", "roster_logins"]
