from dataclasses import replace
from datetime import datetime, timezone

import pytest

from pipeline.blame_parser import BlameRecord
from pipeline.blame_summary import summarize_blame
from pipeline.assets.persistence import _summary_count_metadata
from pipeline.identity import IdentityCluster


def _record(path, sha, name, *, boundary=False, epoch=1):
    return BlameRecord(
        "org", "repo", path, 1, sha, "summary", None, 1, name, f"{name}@example.test",
        epoch, "+0000", name, f"{name}@example.test", epoch, "+0000", path, None, None, boundary,
    )


def _identity(name):
    return IdentityCluster(name, f"{name}@example.test", f"pk-{name}", "directory_email", 1,
                           ("git_blame",), 2, 0, "fixture", datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_summarize_blame_hand_counts_files_commits_boundaries_and_ineligible_path():
    records = [
        _record("src/a.py", "a" * 40, "Alice", boundary=True),
        _record("src/a.py", "a" * 40, "Alice", boundary=True),
        _record("src/a.py", "b" * 40, "Bob"),
        _record("README.md", "c" * 40, "Alice"),
    ]
    rows = summarize_blame(records, [_identity("Alice"), _identity("Bob")])
    assert [(r.blamed_file_path, r.commit_sha, r.line_count, r.eligible, r.reaches_history_boundary)
            for r in rows] == [
        ("README.md", "c" * 40, 1, False, False),
        ("src/a.py", "a" * 40, 2, True, True),
        ("src/a.py", "b" * 40, 1, True, False),
    ]
    assert rows[0].eligibility_reason == "non_source"
    assert rows[1].authored_at == datetime.fromtimestamp(1, timezone.utc)


def test_summarize_blame_rejects_two_authors_for_one_file_commit():
    first = _record("src/a.py", "a" * 40, "Alice")
    second = replace(first, author_name="Bob", author_email="Bob@example.test")
    with pytest.raises(ValueError, match="inconsistent author"):
        summarize_blame([first, second], [_identity("Alice"), _identity("Bob")])


def test_summarize_blame_rejects_missing_identity():
    with pytest.raises(ValueError, match="do not cover"):
        summarize_blame([_record("src/a.py", "a" * 40, "Alice")], [])


def test_summary_materialization_counts_mixed_resolved_and_unresolved_rows():
    records = [
        _record("src/a.py", "a" * 40, "Alice"),
        _record("src/a.py", "a" * 40, "Alice"),
        _record("src/b.py", "b" * 40, "Unknown"),
        _record("src/b.py", "b" * 40, "Unknown"),
        _record("src/b.py", "b" * 40, "Unknown"),
    ]
    unresolved = replace(_identity("Unknown"), authentik_user_pk=None, match_method="unmatched")
    rows = summarize_blame(records, [_identity("Alice"), unresolved])
    assert _summary_count_metadata(rows) == {
        "summary_rows": 2,
        "summarized_lines": 5,
        "unresolved_identity_rows": 1,
        "unresolved_identity_lines": 3,
    }
