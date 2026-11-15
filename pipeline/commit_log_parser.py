"""Parser for the stable, control-character-delimited ``git log`` capture."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from datetime import datetime, timezone

from .ownership import classify_source_path


@dataclass(frozen=True)
class GitCommitCoauthor:
    name: str
    email: str


@dataclass(frozen=True)
class GitCommit:
    commit_sha: str
    parent_shas: tuple[str, ...]
    author_name: str
    author_email: str
    authored_at: datetime
    committer_name: str
    committer_email: str
    committed_at: datetime
    subject: str
    files_changed: int
    lines_added: int
    lines_deleted: int
    eligible_lines_added: int
    eligible_lines_deleted: int
    coauthors: tuple[GitCommitCoauthor, ...]
    malformed_trailers: int = 0
    duplicate_coauthors: int = 0


_TRAILER = re.compile(r"^\s*(.*?)\s*<([^<>\s]+)>\s*$")
_SHA = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_COAUTHOR_MESSAGE_LINE = re.compile(r"^co-authored-by:\s*(.*?)\s*<([^>]+)>\s*$", re.IGNORECASE)


def parse_coauthor_trailer(value: str) -> GitCommitCoauthor | None:
    """Parse a co-author trailer value using the existing T2.6 rules."""
    match = _TRAILER.fullmatch(value)
    if not match or not match.group(1).strip() or "@" not in match.group(2):
        return None
    return GitCommitCoauthor(match.group(1).strip(), match.group(2))


def parse_coauthor_trailers_from_message(message: str) -> tuple[GitCommitCoauthor, ...]:
    """Extract valid message trailers, sharing T2.6's exact value parser."""
    trailers, _malformed, _duplicates = parse_coauthor_trailers_with_counts(message)
    return trailers


def parse_coauthor_trailers_with_counts(message: str) -> tuple[tuple[GitCommitCoauthor, ...], int, int]:
    """Return valid trailers plus private malformed and duplicate counts."""
    output: list[GitCommitCoauthor] = []
    seen_emails: set[str] = set()
    malformed = duplicate = 0
    for line in message.splitlines():
        match = _COAUTHOR_MESSAGE_LINE.fullmatch(line)
        if not match:
            if line.casefold().startswith("co-authored-by:"):
                malformed += 1
            continue
        trailer = parse_coauthor_trailer(f"{match.group(1)} <{match.group(2)}>")
        if trailer is None:
            malformed += 1
        elif trailer.email in seen_emails:
            duplicate += 1
        else:
            seen_emails.add(trailer.email)
            output.append(trailer)
    return tuple(output), malformed, duplicate


def parse_commit_log(text: str) -> list[GitCommit]:
    """Parse every record, raising on malformed headers or numstat rows.

    Git's ``-z`` numstat form is not requested by the source contract, so this
    accepts ordinary and quoted paths emitted by ``git log``. Counts include
    binary rows (as files) while binary line counts are zero.
    """
    if not text:
        return []
    records = text.split("\x1e")
    if records[0].strip():
        raise ValueError("commit log does not begin with a record separator")
    commits: list[GitCommit] = []
    for raw in records[1:]:
        if not raw.strip():
            continue
        lines = raw.split("\n")
        fields = lines[0].split("\x1f")
        if len(fields) != 10:
            raise ValueError(f"malformed commit header: expected 10 fields, got {len(fields)}")
        sha, parents, aname, aemail, atime, cname, cemail, ctime, subject, trailers = fields
        if not _SHA.fullmatch(sha) or any(not _SHA.fullmatch(p) for p in parents.split()):
            raise ValueError(f"malformed commit or parent SHA: {sha!r}")
        try:
            authored = datetime.fromtimestamp(int(atime), timezone.utc)
            committed = datetime.fromtimestamp(int(ctime), timezone.utc)
        except (ValueError, OverflowError) as exc:
            raise ValueError(f"malformed commit timestamp for {sha}") from exc
        files = added = deleted = eligible_added = eligible_deleted = malformed = 0
        for row in lines[1:]:
            if not row:
                continue
            parts = row.split("\t", 2)
            if len(parts) != 3:
                raise ValueError(f"malformed numstat row for {sha}: {row!r}")
            a, d, path = parts
            files += 1
            if path.startswith('"'):
                try:
                    path = ast.literal_eval(path)
                except (SyntaxError, ValueError) as exc:
                    raise ValueError(f"malformed quoted numstat path for {sha}: {path!r}") from exc
            binary = a == "-" and d == "-"
            if binary:
                continue
            try:
                add_n, del_n = int(a), int(d)
            except ValueError as exc:
                raise ValueError(f"malformed numstat counts for {sha}: {row!r}") from exc
            if add_n < 0 or del_n < 0:
                raise ValueError(f"negative numstat counts for {sha}: {row!r}")
            added += add_n
            deleted += del_n
            eligible, _ = classify_source_path(path)
            if eligible:
                eligible_added += add_n
                eligible_deleted += del_n
        coauthors: list[GitCommitCoauthor] = []
        coauthor_emails: set[str] = set()
        duplicate_coauthors = 0
        for trailer in filter(None, trailers.split("\x1d")):
            coauthor = parse_coauthor_trailer(trailer)
            if coauthor is None:
                malformed += 1
                continue
            email = coauthor.email
            if email in coauthor_emails:
                duplicate_coauthors += 1
                continue
            coauthor_emails.add(email)
            coauthors.append(coauthor)
        commits.append(GitCommit(
            sha, tuple(parents.split()), aname, aemail, authored, cname, cemail,
            committed, subject, files, added, deleted, eligible_added,
            eligible_deleted, tuple(coauthors), malformed, duplicate_coauthors,
        ))
    return commits


def require_complete_commit_history(text: str, commits: list[GitCommit], files_captured: int) -> None:
    """Reject truncated or empty log captures for a nonempty repository."""
    records = text.count("\x1e")
    if records != len(commits):
        raise ValueError(f"commit log record accounting mismatch: {records} records, {len(commits)} parsed")
    if files_captured > 0 and not commits:
        raise ValueError("nonempty repository produced no non-merge commit history records")
