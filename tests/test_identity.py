from dataclasses import fields
from datetime import datetime, timezone

from pipeline.blame_parser import parse_blame_capture
from pipeline.checks import identity_coverage
from pipeline.identity import resolve_git_identities
from pipeline.ownership import EngineeringContribution
from pipeline.pull_requests import materialize_pr_linked_commit_messages
from pipeline.resources import (
    AuthentikRoster,
    AuthentikUser,
    PullRequestCommit,
    PushedCommit,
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


def _pushes(*rows):
    at = datetime(2026, 11, 15, tzinfo=timezone.utc)
    return [PushedCommit(f"{number:040x}", email, login, at)
            for number, (email, login) in enumerate((email, login) for email, login, count in rows for _ in range(count))]


def _linked(pushes, commits=()):
    """Commit email -> (pk, which fact linked it), for every author in the push records."""
    roster, _ = _pr_evidence_case()
    at = roster.retrieved_at
    history = [PullRequestCommit("org", "repo", 1, "f" * 40, "Nickname", row.author_email, at, "work") for row in pushes]
    rows = resolve_git_identities([], roster, [*history, *commits], pushed_commits=pushes)
    return {row.author_email: (row.authentik_user_pk, row.source_name) for row in rows}


def test_a_nickname_is_linked_to_the_account_that_pushed_its_commits():
    linked = _linked(_pushes(("Nick@gmail.test", "ANA", 36), ("teammate@gmail.test", "ana", 2)))
    assert linked["Nick@gmail.test"] == ("pk-ana", "gitea_push_records")
    # Ana pushed the teammate's only commits too, but they are not most of what Ana pushed.
    assert linked["teammate@gmail.test"][0] is None


def test_club_email_commits_do_not_count_for_or_against_an_account():
    # Bo pushed 20 of Ana's commits and 20 of their own, all with known authors, and 3 under a nickname.
    linked = _linked(_pushes(("ana@umd.test", "bo", 20), ("BO@umd.test", "bo", 20), ("nick@gmail.test", "bo", 3)))
    assert linked == {"ana@umd.test": ("pk-ana", "peopleportal_authentik_onboarded_users"),
                      "BO@umd.test": ("pk-bo", "peopleportal_authentik_onboarded_users"),
                      "nick@gmail.test": ("pk-bo", "gitea_push_records")}


def test_push_records_never_guess():
    for pushes in (
        [("nick@gmail.test", "ana", 2), ("nick@gmail.test", "bo", 2)],          # two accounts, no majority
        [("nick@gmail.test", "ana", 2), ("other@gmail.test", "ana", 2)],        # two authors, no majority
        [("nick@gmail.test", "not-on-roster", 5)],                              # unknown account
        [("noreply@anthropic.com", "ana", 5)], [("cursoragent@cursor.com", "ana", 5)],
        [("49699333+dependabot[bot]@users.noreply.github.com", "ana", 5)],      # not written by whoever pushed it
        [("198982749+Copilot@users.noreply.github.com", "ana", 5)],
    ):
        assert all(pk is None for pk, _ in _linked(_pushes(*pushes)).values()), pushes
    # A member's private GitHub address is theirs alone, so it does count.
    assert _linked(_pushes(("123+nick@users.noreply.github.com", "ana", 1)))["123+nick@users.noreply.github.com"][0] == "pk-ana"


def test_push_records_win_over_the_pull_request_author():
    # A commit inside a teammate's pull request belongs to whoever pushes that author's work.
    roster, commit = _pr_evidence_case()
    rows = resolve_git_identities([], roster, [commit(1, "a", "teammate@gmail.test", "ana")],
                                  pushed_commits=_pushes(("teammate@gmail.test", "bo", 2)))
    assert [(row.authentik_user_pk, row.source_name) for row in rows] == [("pk-bo", "gitea_push_records")]


def test_club_email_ignores_case_and_a_shared_one_stays_ambiguous():
    roster, commit = _pr_evidence_case()
    [row] = resolve_git_identities([], roster, [commit(1, "a", " Ana@UMD.test", None)])
    assert (row.authentik_user_pk, row.match_method) == ("pk-ana", "directory_email")
    at = roster.retrieved_at
    twins = AuthentikRoster([*roster.users, AuthentikUser("pk-2", "ana2", "ANA@umd.test", "Ana", True, at)], at)
    [row] = resolve_git_identities([], twins, [commit(1, "a", "ana@umd.test", "bo")])
    assert (row.authentik_user_pk, row.match_method, row.candidate_count) == (None, "ambiguous_email", 2)


def test_coverage_warns_when_nobody_is_credited_for_a_tenth_of_the_code():
    def row(pk, lines, name):
        values = {field.name: 0 for field in fields(EngineeringContribution)}
        return EngineeringContribution(**values | {"authentik_user_pk": pk, "eligible_source_lines": lines,
            "raw_author_identities_json": [{"author_name": name, "author_email": f"{name}@gmail.test"}]})

    def result(known, unlinked):
        return identity_coverage([row("pk-ana", known, "ana"), row(None, unlinked, "nick")])

    assert result(90, 10).passed and identity_coverage([]).passed
    warned = result(89, 11)
    assert not warned.passed and warned.metadata["largest_unlinked_authors"].value == {"nick": 11}
    assert "gmail" not in str(warned.metadata)  # emails stay out of check results
