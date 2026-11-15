from datetime import datetime, timezone

from pipeline.blame_parser import parse_blame_capture
from pipeline.identity import resolve_git_identities
from pipeline.pull_requests import materialize_pr_linked_commit_messages
from pipeline.resources import (
    AuthentikRoster,
    AuthentikUser,
    PullRequestCommit,
)


def _blame_line(sha: str, line_number: int, name: str, email: str) -> str:
    return (
        f"{sha} {line_number} {line_number}\n"
        f"author {name}\n"
        f"author-mail <{email}>\n"
        "author-time 1710000000\n"
        "author-tz +0000\n"
        f"committer {name}\n"
        f"committer-mail <{email}>\n"
        "committer-time 1710000000\n"
        "committer-tz +0000\n"
        "summary add source\n"
        "filename src/app.py\n"
        f"\tline {line_number}\n"
    )


def test_identity_resolution_covers_blame_and_pr_only_authors_exactly():
    roster_time = datetime(2026, 10, 26, tzinfo=timezone.utc)
    roster = AuthentikRoster(
        users=[
            AuthentikUser("pk-alice", "alice", "alice@example.test", "Alice", True, roster_time),
            AuthentikUser("pk-shared-a", "shared-a", "shared@example.test", "Shared A", True, roster_time),
            AuthentikUser("pk-shared-b", "shared-b", "shared@example.test", "Shared B", True, roster_time),
        ],
        retrieved_at=roster_time,
    )
    sha = "a" * 40
    capture = (
        "===== git blame --line-porcelain -w -M -C -- org/repo:src/app.py =====\n"
        + _blame_line(sha, 1, "Alice", "alice@example.test")
        + _blame_line(sha, 2, "Shared", "shared@example.test")
    )
    blame = parse_blame_capture(capture)
    commits = [
        PullRequestCommit(
            "org", "repo", 7, "b" * 40, "Alice", "alice@example.test",
            roster_time, "Alice's PR commit",
        ),
        PullRequestCommit(
            "org", "repo", 8, "c" * 40, "PR Only", "pr@example.test",
            roster_time, "PR-only identity",
        ),
    ]

    rows = resolve_git_identities(blame, roster, commits)
    by_raw = {(row.author_name, row.author_email): row for row in rows}

    alice = by_raw[("Alice", "alice@example.test")]
    assert alice.authentik_user_pk == "pk-alice"
    assert alice.evidence_sources == ("git_blame", "gitea_pr_commit")
    assert alice.blame_line_count == 1
    assert alice.pull_request_commit_count == 1

    shared = by_raw[("Shared", "shared@example.test")]
    assert shared.authentik_user_pk is None
    assert shared.match_method == "ambiguous_email"
    assert shared.candidate_count == 2

    pr_only = by_raw[("PR Only", "pr@example.test")]
    assert pr_only.authentik_user_pk is None
    assert pr_only.match_method == "unmatched"
    assert pr_only.pull_request_commit_count == 1

    linked = materialize_pr_linked_commit_messages(commits, rows, "run-1")
    assert linked[0].authentik_user_pk == "pk-alice"
    assert linked[1].identity_resolution == "unmatched"


def test_default_branch_history_only_authors_and_coauthors_are_identity_evidence():
    from pipeline.commit_log_parser import GitCommit, GitCommitCoauthor

    at = datetime(2026, 11, 14, tzinfo=timezone.utc)
    roster = AuthentikRoster(
        [
            AuthentikUser("pk-known", "known", "known@example.test", "Known", True, at),
            AuthentikUser("pk-amb-a", "amb-a", "ambiguous@example.test", "Ambiguous A", True, at),
            AuthentikUser("pk-amb-b", "amb-b", "ambiguous@example.test", "Ambiguous B", True, at),
        ],
        at,
    )
    commit = GitCommit(
        "d" * 40, (), "Unknown Git Author", "history-only@example.test", at,
        "Committer", "committer@example.test", at, "history-only", 0, 0, 0, 0, 0,
        (GitCommitCoauthor("Known Coauthor", "known@example.test"),
         GitCommitCoauthor("Ambiguous Coauthor", "ambiguous@example.test")),
    )
    rows = resolve_git_identities([], roster, commit_history=[commit])
    by_raw = {(row.author_name, row.author_email): row for row in rows}

    author = by_raw[("Unknown Git Author", "history-only@example.test")]
    assert author.match_method == "unmatched"
    assert author.authentik_user_pk is None
    assert author.evidence_sources == ("git_log",)
    assert author.git_commit_count == 1

    known_coauthor = by_raw[("Known Coauthor", "known@example.test")]
    assert known_coauthor.authentik_user_pk == "pk-known"
    assert known_coauthor.evidence_sources == ("git_log_coauthor",)
    assert known_coauthor.git_commit_count == 0

    ambiguous = by_raw[("Ambiguous Coauthor", "ambiguous@example.test")]
    assert ambiguous.match_method == "ambiguous_email"
    assert ambiguous.authentik_user_pk is None
    assert ambiguous.evidence_sources == ("git_log_coauthor",)
    assert ambiguous.git_commit_count == 0


def _pr_evidence_case():
    roster_time = datetime(2026, 11, 15, tzinfo=timezone.utc)
    roster = AuthentikRoster(
        users=[
            AuthentikUser("pk-ana", "ana", "ana@umd.test", "Ana", True, roster_time),
            AuthentikUser("pk-bo", "bo", "bo@umd.test", "Bo", True, roster_time),
        ],
        retrieved_at=roster_time,
    )
    def commit(number, sha, email, login):
        return PullRequestCommit("org", "repo", number, sha * 40, "Someone", email, roster_time,
                                 "work", pull_request_author_login=login)
    return roster, commit


def test_personal_email_resolves_through_a_single_rostered_pr_author():
    roster, commit = _pr_evidence_case()
    rows = resolve_git_identities([], roster, [commit(1, "a", "Ana.Personal@gmail.test", "Ana"),
                                               commit(2, "b", "ana.personal@gmail.test", "ana")])
    [row] = [r for r in rows if r.author_email == "Ana.Personal@gmail.test"]
    assert (row.authentik_user_pk, row.match_method, row.candidate_count) == ("pk-ana", "directory_email", 1)
    assert row.source_name == "pr_author_evidence" and "pr_author" in row.evidence_sources


def test_pr_evidence_never_guesses():
    roster, commit = _pr_evidence_case()
    rows = resolve_git_identities([], roster, [
        commit(1, "a", "shared@gmail.test", "ana"), commit(2, "b", "shared@gmail.test", "bo"),  # two authors
        commit(3, "c", "ghost@gmail.test", "not-on-roster"),                                 # unknown login
        commit(4, "d", "nobody@gmail.test", None),                                           # no author
    ])
    assert {r.author_email: r.authentik_user_pk for r in rows} == {
        "shared@gmail.test": None, "ghost@gmail.test": None, "nobody@gmail.test": None}
    assert all(r.match_method == "unmatched" and r.source_name != "pr_author_evidence" for r in rows)


def test_directory_email_still_wins_over_pr_evidence():
    roster, commit = _pr_evidence_case()
    [row] = resolve_git_identities([], roster, [commit(1, "a", "bo@umd.test", "ana")])
    assert (row.authentik_user_pk, row.source_name) == ("pk-bo", "peopleportal_authentik_onboarded_users")
