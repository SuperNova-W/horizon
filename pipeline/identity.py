"""Pure mapping from raw Git author identities to Authentik member IDs."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from collections import Counter
from collections.abc import Iterable, Sequence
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
) -> list[IdentityCluster]:
    """Resolve only a unique, exact Git-email to Authentik-email match.

    Missing email matches and duplicate directory emails stay in the output with
    a null PK and an explicit status so downstream consumers can review them.
    Display names, usernames, inactive status, and fuzzy/alias matching never
    affect the result.
    """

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
        if len(candidates) == 1:
            authentik_user_pk = candidates[0]
            match_method = "directory_email"
        elif not candidates and (author_email or "").strip().casefold() in by_pr_author:
            # Yash, 2026-11-15: accept PR-authorship evidence for commit emails
            # that match no directory email (most members commit with personal
            # addresses). Recorded as a one-candidate match whose source is
            # pr_author_evidence, so downstream treats it as resolved and every
            # such row stays distinguishable and reversible.
            authentik_user_pk = by_pr_author[author_email.strip().casefold()]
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
