"""Find the member behind each Git author. docs/commit-authors.md explains the rules."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from collections import Counter
from collections.abc import Iterable, Sequence
from typing import Protocol

from .blame_parser import BlameRecord
from .resources import AuthentikRoster, PullRequestCommit, PushedCommit
from .commit_log_parser import GitCommit


@dataclass(frozen=True)
class IdentityCluster:
    """One distinct raw Git author identity and the member it belongs to, if known."""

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


# IdentityCluster.source_name: which fact linked the author.
PEOPLEPORTAL_ROSTER_SOURCE = "peopleportal_authentik_onboarded_users"  # the commit uses the member's club email
PUSH_EVIDENCE_SOURCE = "gitea_push_records"  # the member's Gitea account pushed the commits
PR_AUTHOR_EVIDENCE_SOURCE = "pr_author_evidence"  # the member opened the pull requests the commits are in

# Addresses shared by bots and AI tools. Whoever pushed their commits did not write them.
_SHARED_EMAIL = re.compile(r"^(no-?reply|cursoragent)@|\[bot\]|\+copilot@")


def _email(value: str | None) -> str:
    return (value or "").strip().casefold()


def push_author_candidates(pushed_commits: Sequence[PushedCommit], roster: AuthentikRoster) -> dict[str, str]:
    """Commit email -> Authentik pk, from who pushed the commits first.

    People also push each other's commits, so one push proves little. An author is linked to an account
    only when that account first pushed most of the author's commits, and the author wrote most of what the
    account pushed. Commits with a club email are left out of both counts: their author is already known.
    """
    known = {_email(user.email) for user in roster.users}
    by_author: dict[str, Counter[str]] = {}
    by_account: Counter[str] = Counter()
    for commit in pushed_commits:
        email, login = _email(commit.author_email), commit.pushed_by_login.strip().casefold()
        if email and email not in known and not _SHARED_EMAIL.search(email):
            by_author.setdefault(email, Counter())[login] += 1
            by_account[login] += 1
    resolved = {}
    for email, accounts in by_author.items():
        login, count = accounts.most_common(1)[0]
        if count * 2 > accounts.total() and count * 2 > by_account[login]:
            pk = resolve_gitea_login(login, roster)
            if pk:
                resolved[email] = pk
    return resolved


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
        email = _email(commit.author_email)
        if email and not _SHARED_EMAIL.search(email):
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
    pushed_commits: Sequence[PushedCommit] = (),
) -> list[IdentityCluster]:
    """Link each Git author to one member, by the first fact that applies:

    1. the commit uses the member's club email, 2. the member's Gitea account pushed the commits,
    3. the member opened every pull request the commits are in.

    An author nothing links, or whose email two members share, stays in the output with a null pk.
    Author names are never used.
    """

    users_by_email: dict[str, list[str]] = {}
    for user in roster.users:
        if user.email:
            users_by_email.setdefault(_email(user.email), []).append(user.authentik_user_pk)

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

    by_gitea = (
        (push_author_candidates(pushed_commits, roster), PUSH_EVIDENCE_SOURCE, "gitea_push"),
        (pr_author_candidates(pull_request_commits, roster), PR_AUTHOR_EVIDENCE_SOURCE, "pr_author"),
    )
    raw_identities = sorted(
        evidence,
        key=lambda identity: (identity[1], identity[0]),
    )
    clusters: list[IdentityCluster] = []
    for author_name, author_email in raw_identities:
        email = _email(author_email)
        candidates = users_by_email.get(email, [])
        source_name = PEOPLEPORTAL_ROSTER_SOURCE
        sources = set(evidence[(author_name, author_email)])
        if not candidates:
            for linked, linked_source, label in by_gitea:
                if email in linked:
                    candidates, source_name = [linked[email]], linked_source
                    sources.add(label)
                    break
        authentik_user_pk = candidates[0] if len(candidates) == 1 else None
        # Every later step reads "directory_email" as "linked"; source_name keeps the actual reason.
        match_method = "directory_email" if authentik_user_pk else "ambiguous_email" if candidates else "unmatched"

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
    never guessed.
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
