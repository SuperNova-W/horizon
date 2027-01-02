"""Direct commits as SOW task evidence for teams that push without pull requests."""
from datetime import date, datetime, timezone
from types import SimpleNamespace

from matching_fakes import AS_OF, Client, Postgres, commit, install, pr, run, task
from pipeline.projects import commit_evidence
from pipeline.projects.assets import _commit_as_evidence
from pipeline.projects.sow_matching import derive_completion


def _rule(task, item):
    return "high" if task["task_key"].lower() in item["subject"].lower() else None


def test_commit_only_project_gets_links_and_a_cached_rerun_makes_no_call(monkeypatch):
    tasks = [task("p1", "login"), task("p1", "export")]
    commits = {"p1": [commit("a", "1" * 40, subject="Add login screen"), commit("a", "2" * 40, subject="Update README")]}
    install(monkeypatch, tasks, {}, commits)
    postgres, client = Postgres(), Client(commit_rule=_rule)
    first, meta = run(client, postgres)
    assert [(m["task_key"], m["commit_sha"]) for m in first["validated_commit_matches"]] == [("login", "1" * 40)]
    assert meta["per_project"]["p1"]["candidate_commits"] == 2 and len(client.calls) == 1
    # A linked direct commit counts like a merged PR: the high-confidence task is done.
    done = {p["task_id"]: p["completion"] for p in first["completion_proposals"]}
    assert done == {"p1-login": "done", "p1-export": "not_done"}

    again, meta = run(client, postgres)
    assert len(client.calls) == 1 and meta["model_calls"] == 0
    assert again["validated_commit_matches"] == first["validated_commit_matches"]


def test_pr_and_commit_evidence_are_judged_in_separate_calls_and_both_count(monkeypatch):
    tasks = [task("p1", "login"), task("p1", "export")]
    install(monkeypatch, tasks, {"p1": [pr("a", 7, merged=False)]},
            {"p1": [commit("a", "3" * 40, subject="export csv")]})
    client = Client(rule=lambda t, p: "medium" if t["task_key"] == "login" else None, commit_rule=_rule)
    result, meta = run(client, Postgres())
    assert meta["model_calls"] == 4  # pull requests, commits, the proof check and its second look
    completion = {p["task_id"]: p["completion"] for p in result["completion_proposals"]}
    assert completion == {"p1-login": "partial", "p1-export": "done"}


def test_commit_evidence_rows_and_owners():
    links = [{"task_id": "t", "organization": "o", "repository": "r", "commit_sha": "abc", "committed_at": AS_OF,
              "confidence": "medium", "reason": "fits"}]
    rows, lookup = _commit_as_evidence(links, [{**commit("r", "abc", author_pk="u1"), "organization": "o"}])
    assert rows[0]["pr_number"] == "commit:abc"
    evidence = lookup[("o", "r", "commit:abc")]
    assert evidence["merged"] and evidence["merged_at"] == AS_OF and evidence["author_pk"] == "u1"
    # Medium confidence advances the task but does not finish it, as for PRs.
    tasks = [{"task_id": "t", "task_key": "k", "title": "", "description": "", "acceptance_criteria": "", "due_date": None}]
    assert derive_completion(tasks, rows, lookup, as_of=AS_OF)[0]["completion"] == "partial"


def test_candidates_skip_merges_pr_commits_and_squashes_of_known_prs():
    executed = []

    class Connection:
        def execute(self, sql, params=None):
            executed.append(sql)
            if "gitea_pull_requests" in sql:
                return SimpleNamespace(fetchall=lambda: [(12,)])
            at = datetime(2026, 10, 1, tzinfo=timezone.utc)
            return SimpleNamespace(fetchall=lambda: [
                ("a" * 40, "Add upload page", "u1", at, 3, 40, 2),
                ("b" * 40, "Upload page (#12)", "u1", at, 3, 40, 2),      # squash of PR 12
                ("c" * 40, "Fix #99 typo", "u2", at, 1, 1, 1)])           # #99 is not a PR here
    found = commit_evidence.candidate_commits(Connection(), [("o", "r")], date(2026, 9, 1), date(2026, 12, 11),
                                              datetime(2026, 12, 14, tzinfo=timezone.utc))
    assert [c["sha"][0] for c in found] == ["a", "c"]
    sql = executed[1]
    assert "on_default_branch" in sql and "cardinality(g.parent_shas)=1" in sql and "pr_linked_commit_messages" in sql


def test_unusable_commit_answers_are_never_cached(monkeypatch):
    tasks = [task("p1", "login")]
    install(monkeypatch, tasks, {}, {"p1": [commit("a", "4" * 40, subject="login")]})
    postgres, client = Postgres(), Client(["malformed"], commit_rule=_rule)
    first, meta = run(client, postgres)
    assert meta["dropped_batches"] == 1 and first["validated_commit_matches"] == []
    second, _ = run(client, postgres)
    assert len(client.calls) == 2 and second["validated_commit_matches"][0]["commit_sha"] == "4" * 40
