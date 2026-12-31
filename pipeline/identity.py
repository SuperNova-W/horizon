"""Pure mapping from raw Git author identities to Authentik member IDs."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from typing import Protocol

from .blame_parser import BlameRecord
from .resources import AuthentikRoster, PullRequestCommit
from .commit_log_parser import GitCommit


@dataclass(frozen=True)
class IdentityCluster:
    """One distinct raw Git author identity and its exact-email resolution."""

    author_name: str
    author_email: str
    authentik_user_pk: str | None
    match_method: str
    candidate_count: int
    evidence_sources: tuple[str, ...]
    blame_line_count: int
    pull_request_commit_count: int
    source_name: str
    source_retrieved_at: datetime
    git_commit_count: int = 0


PEOPLEPORTAL_ROSTER_SOURCE = "peopleportal_authentik_onboarded_users"
# Rows resolved by PR authorship rather than the Authentik email directory.
PR_AUTHOR_EVIDENCE_SOURCE = "pr_author_evidence"
# Rows resolved because the Git name or mailbox is exactly one member's full name.
ROSTER_NAME_SOURCE = "roster_full_name"
# Rows a person confirmed with scripts/identities.py.
CONFIRMED_LINK_SOURCE = "confirmed_link"
MIN_NAME_CHARS = 8  # "alexchen"; a shorter name must be typed as separate words ("Bo Li"), not as a handle


def _joined(text: str | None) -> str:
    plain = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z]", "", plain.casefold())


def full_name_index(roster: AuthentikRoster) -> dict[str, str]:
    """Joined full name ("alexchen") -> pk, only for first-and-last names exactly one member has."""
    owners: dict[str, set[str]] = {}
    for user in roster.users:
        key = _joined(user.name)
        if len((user.name or "").split()) >= 2 and key:
            owners.setdefault(key, set()).add(user.authentik_user_pk)
    return {key: next(iter(pks)) for key, pks in owners.items() if len(pks) == 1}


def match_full_name(author_name: str, author_email: str, names: Mapping[str, str]) -> str | None:
    """The member whose whole name is the Git author name, or the mailbox name when that says nothing.

    First names, initials and nicknames never match: those need a confirmed link.
    """
    mailbox = (author_email or "").split("@")[0].split("+")[-1]
    typed, handle = _joined(author_name), _joined(mailbox)
    if len(typed) >= MIN_NAME_CHARS or len((author_name or "").split()) >= 2:
        if typed in names:
            return names[typed]
    return names.get(handle) if len(handle) >= MIN_NAME_CHARS else None


def pr_author_candidates(pull_request_commits: Sequence[PullRequestCommit],
                         roster: AuthentikRoster) -> dict[str, str]:
    """Commit email (casefolded) -> Authentik pk, from PR authorship alone.

    An email resolves only when every PR-linked commit carrying it belongs to PRs
    opened by one Gitea login, and that login matches exactly one roster
    username. Anything else (several PR authors, unknown or duplicate login)
    stays unresolved: it is never guessed.
    """
    logins: dict[str, set[str]] = {}
    for commit in pull_request_commits:
        email = (commit.author_email or "").strip().casefold()
        if email:
            logins.setdefault(email, set()).add((commit.pull_request_author_login or "").strip().casefold())
    resolved = {}
    for email, authors in logins.items():
        if len(authors) == 1 and "" not in authors:
            pk = resolve_gitea_login(next(iter(authors)), roster)
            if pk:
                resolved[email] = pk
    return resolved


def resolve_git_identities(
    blame_records: list[BlameRecord],
    roster: AuthentikRoster,
    pull_request_commits: Sequence[PullRequestCommit] = (),
    commit_history: Sequence[GitCommit] = (),
    links: Mapping[str, str] | None = None,
) -> list[IdentityCluster]:
    """Resolve each Git author by the strongest exact evidence, in this order.

    1. a link a person confirmed (``links``: casefolded email -> pk), 2. the directory email,
    3. a full name exactly one member has, 4. PR authorship. The name goes before PR authorship
    because a teammate's commit inside somebody's PR would otherwise be credited to the PR author.
    Anything else, and a duplicate directory email, stays in the output with a null PK so it can
    be reviewed. Partial names and similar spellings never match.
    """
    links = links or {}
    roster_pks = {user.authentik_user_pk for user in roster.users}
    names = full_name_index(roster)

    users_by_email: dict[str, list[str]] = {}
    for user in roster.users:
        if user.email:
            users_by_email.setdefault(user.email, []).append(user.authentik_user_pk)

    evidence: dict[tuple[str, str], Counter[str]] = {}
    for record in blame_records:
        identity = (record.author_name, record.author_email)
        evidence.setdefault(identity, Counter())["git_blame"] += 1
    for commit in pull_request_commits:
        identity = (commit.author_name, commit.author_email)
        evidence.setdefault(identity, Counter())["gitea_pr_commit"] += 1
    for commit in commit_history:
        identity = (commit.author_name, commit.author_email)
        evidence.setdefault(identity, Counter())["git_log"] += 1
        for coauthor in commit.coauthors:
            evidence.setdefault((coauthor.name, coauthor.email), Counter())["git_log_coauthor"] += 1

    by_pr_author = pr_author_candidates(pull_request_commits, roster)
    raw_identities = sorted(
        evidence,
        key=lambda identity: (identity[1], identity[0]),
    )
    clusters: list[IdentityCluster] = []
    for author_name, author_email in raw_identities:
        candidates = users_by_email.get(author_email, []) if author_email else []
        source_name = PEOPLEPORTAL_ROSTER_SOURCE
        sources = set(evidence[(author_name, author_email)])
        email_key = (author_email or "").strip().casefold()
        linked = links.get(email_key)
        named = match_full_name(author_name, author_email, names) if not candidates else None
        if linked in roster_pks:
            # Downstream reads "directory_email" as "resolved"; source_name keeps the real reason.
            authentik_user_pk, match_method, source_name = linked, "directory_email", CONFIRMED_LINK_SOURCE
            candidates = [linked]
        elif len(candidates) == 1:
            authentik_user_pk = candidates[0]
            match_method = "directory_email"
        elif named:
            authentik_user_pk, match_method, source_name = named, "directory_email", ROSTER_NAME_SOURCE
            candidates = [named]
        elif not candidates and email_key in by_pr_author:
            # Yash, 2026-11-15: accept PR-authorship evidence for commit emails
            # that match no directory email (most members commit with personal
            # addresses). Recorded as a one-candidate match whose source is
            # pr_author_evidence, so downstream treats it as resolved and every
            # such row stays distinguishable and reversible.
            authentik_user_pk = by_pr_author[email_key]
            match_method = "directory_email"
            candidates = [authentik_user_pk]
            source_name = PR_AUTHOR_EVIDENCE_SOURCE
            sources.add("pr_author")
        else:
            authentik_user_pk = None
            match_method = "ambiguous_email" if candidates else "unmatched"

        clusters.append(
            IdentityCluster(
                author_name=author_name,
                author_email=author_email,
                authentik_user_pk=authentik_user_pk,
                match_method=match_method,
                candidate_count=len(candidates),
                evidence_sources=tuple(sorted(sources)),
                blame_line_count=evidence[(author_name, author_email)]["git_blame"],
                pull_request_commit_count=evidence[(author_name, author_email)][
                    "gitea_pr_commit"
                ],
                git_commit_count=evidence[(author_name, author_email)]["git_log"],
                source_name=source_name,
                source_retrieved_at=roster.retrieved_at,
            )
        )
    return clusters


class _RosterMember(Protocol):
    authentik_user_pk: str
    username: str


def resolve_gitea_login(
    login: str | None,
    roster: AuthentikRoster | Iterable[_RosterMember],
) -> str | None:
    """Resolve a Gitea login to an Authentik pk: username equals login, case-insensitively.

    The one place Gitea logins are resolved (T1.1). Returns None when the login
    is blank, unknown, or matches more than one member: an ambiguous match is
    never guessed. T1.3 adds manual aliases inside this helper.
    """

    key = (login or "").strip().casefold()
    if not key:
        return None
    members = roster.users if isinstance(roster, AuthentikRoster) else roster
    candidates = {
        member.authentik_user_pk
        for member in members
        if (member.username or "").strip().casefold() == key
    }
    return next(iter(candidates)) if len(candidates) == 1 else None
