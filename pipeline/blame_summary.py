"""Compact, deterministic per-file/per-commit summaries of surviving blame lines."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

from .blame_parser import BlameRecord
from .identity import IdentityCluster
from .ownership import classify_source_path


@dataclass(frozen=True)
class BlameCommitSummary:
    organization: str
    repository: str
    blamed_file_path: str
    commit_sha: str
    author_name: str
    author_email: str
    authentik_user_pk: str | None
    identity_resolution: str
    authored_at: datetime
    eligible: bool
    eligibility_reason: str
    reaches_history_boundary: bool
    line_count: int


def summarize_blame(
    records: Sequence[BlameRecord], identities: Sequence[IdentityCluster]
) -> list[BlameCommitSummary]:
    """Group parsed lines by file and commit, requiring a complete identity map."""
    identity_by_raw = {(i.author_name, i.author_email): i for i in identities}
    if len(identity_by_raw) != len(identities):
        raise ValueError("identity clusters contain duplicate raw Git identities")
    missing = {(r.author_name, r.author_email) for r in records} - identity_by_raw.keys()
    if missing:
        raise ValueError(f"identity clusters do not cover {len(missing)} parsed blame identity(ies)")

    groups: dict[tuple[str, str, str, str], list[BlameRecord]] = defaultdict(list)
    for r in records:
        groups[(r.organization, r.repository, r.blamed_file_path, r.commit_sha)].append(r)
    result = []
    for (org, repo, path, sha), rows in sorted(groups.items()):
        author_pairs = {(r.author_name, r.author_email) for r in rows}
        boundaries = {r.reaches_history_boundary for r in rows}
        authored = {r.authored_at_epoch for r in rows}
        if len(author_pairs) != 1 or len(boundaries) != 1 or len(authored) != 1:
            raise ValueError(f"inconsistent author, authored time, or boundary for {path}:{sha}")
        name, email = next(iter(author_pairs))
        identity = identity_by_raw[(name, email)]
        epoch = next(iter(authored))
        if epoch is None:
            raise ValueError(f"missing authored_at_epoch for {path}:{sha}")
        eligible, reason = classify_source_path(path)
        result.append(BlameCommitSummary(
            org, repo, path, sha, name, email, identity.authentik_user_pk,
            identity.match_method, datetime.fromtimestamp(epoch, timezone.utc),
            eligible, reason, next(iter(boundaries)), len(rows),
        ))
    return result
