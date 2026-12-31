"""T5.4 content-keyed judgment cache: unchanged inputs give identical links with no model call."""
from datetime import timedelta

import pytest

from matching_fakes import AS_OF, Client, Postgres, install, links, pr, run, task
from pipeline.projects import assets
from pipeline.projects.sow_matching import (COMPLETION_RATIONALES, build_status, derive_completion,
                                            pair_judgments, pr_evidence_key, task_sha256)


@pytest.fixture
def world(monkeypatch):
    tasks = [task("p1", "T1"), task("p1", "T2"), task("p2", "T1")]
    prs = {"p1": [pr("a", 1), pr("a", 2)], "p2": [pr("b", 3)]}
    install(monkeypatch, tasks, prs)
    return tasks, prs


def _only(task_key, number):
    """A model that links exactly one (task, PR) pair, at high confidence."""
    return lambda t, p: "high" if (t["task_key"], p["number"]) == (task_key, number) else None


def test_fully_cached_rerun_makes_no_call_and_returns_identical_links(world):
    postgres = Postgres()
    first, meta1 = run(Client(), postgres)
    assert meta1["model_calls"] == 4 and meta1["cached_pairs"] == 0 and meta1["judged_pairs"] == 5
    assert len(postgres.judgments) == 5  # 2 tasks x 2 PRs in p1, 1 x 1 in p2, linked or not
    # A different, contradicting model must not be consulted at all.
    contrary = Client(rule=lambda t, p: None)
    second, meta2 = run(contrary, postgres)
    assert contrary.calls == [] and meta2["model_calls"] == 0
    assert links(second) == links(first) and second["completion_proposals"] == first["completion_proposals"]
    assert meta2["cache_hit_rate"] == 1.0 and meta2["cached_pairs"] == 5 and meta2["judged_prs"] == 0
    assert meta2["per_project"]["p1"]["cache_hit_rate"] == 1.0


def test_one_new_pr_is_the_only_one_judged(world):
    tasks, prs = world
    postgres = Postgres()
    first, _ = run(Client(rule=_only("T1", 1)), postgres)
    prs["p1"].append(pr("a", 4))
    client = Client(rule=lambda t, p: "medium")  # would now link everything it is shown
    second, meta = run(client, postgres)
    assert len(client.calls) == 1 and client.judged() == (["T1", "T2"], [4])  # full task list, new PR only
    assert meta["judged_prs"] == 1 and meta["judged_pairs"] == 2 and meta["cached_pairs"] == 5
    old = [link for link in links(second) if link[3] != 4]
    assert old == links(first)  # unchanged PRs keep their links even though this model disagrees
    assert {(link[0], link[3]) for link in links(second) if link[3] == 4} == {("p1-T1", 4), ("p1-T2", 4)}


def test_an_edited_pr_is_rejudged_alone(world):
    _, prs = world
    postgres = Postgres()
    run(Client(rule=_only("T1", 1)), postgres)
    prs["p1"][1] = {**prs["p1"][1], "commit_messages": [{"author_pk": None, "committed_at": AS_OF, "message": "T2 work"}]}
    client = Client(rule=_only("T2", 2))
    second, _ = run(client, postgres)
    assert len(client.calls) == 1 and client.judged() == (["T1", "T2"], [2])
    assert {(link[0], link[3]) for link in links(second)} == {("p1-T1", 1), ("p1-T2", 2)}


def test_an_edited_task_rejudges_its_pairs_only(world):
    tasks, _ = world
    postgres = Postgres()
    first, _ = run(Client(), postgres)  # every pair linked
    tasks[0] = {**tasks[0], "acceptance_criteria": "a stricter criterion"}  # p1 T1 changes
    client = Client(rule=lambda t, p: "low" if t["task_key"] == "T1" else None)
    second, meta = run(client, postgres)
    # Every p1 PR is re-sent (each lacks a T1 judgment) with the full task list; p2 is untouched.
    assert len(client.calls) == 1 and client.judged() == (["T1", "T2"], [1, 2])
    assert meta["per_project"]["p1"]["judged_pairs"] == 2 and meta["per_project"]["p2"]["calls"] == 0
    by_pair = {(link[0], link[3]): link[4] for link in links(second)}
    assert by_pair[("p1-T1", 1)] == by_pair[("p1-T1", 2)] == "low"  # re-judged
    assert by_pair[("p1-T2", 1)] == by_pair[("p1-T2", 2)] == "high"  # cached, though this model dropped them
    assert by_pair[("p2-T1", 3)] == "high"
    assert len(links(second)) == len(links(first))


def test_a_new_task_judges_every_pr_against_it(world):
    tasks, _ = world
    postgres = Postgres()
    run(Client(rule=_only("T1", 1)), postgres)
    tasks.append(task("p1", "T3"))
    client = Client(rule=_only("T3", 2))
    second, meta = run(client, postgres)
    assert client.judged() == (["T1", "T2", "T3"], [1, 2]) and meta["judged_pairs"] == 2
    assert {(link[0], link[3]) for link in links(second)} == {("p1-T1", 1), ("p1-T3", 2)}


def test_open_pr_that_merges_turns_its_task_done_without_a_call(world):
    _, prs = world
    prs["p1"][0] = pr("a", 1, merged=False)
    postgres = Postgres()
    first, _ = run(Client(rule=_only("T1", 1)), postgres)
    completion = {p["task_id"]: p["completion"] for p in first["completion_proposals"]}
    assert completion == {"p1-T1": "partial", "p1-T2": "not_done", "p2-T1": "not_done"}
    prs["p1"][0] = pr("a", 1, merged=True)  # same content, now merged as of the next run
    client = Client(rule=lambda t, p: None)
    second, meta = run(client, postgres)
    assert client.calls == [] and meta["model_calls"] == 0 and links(second) == links(first)
    completion = {p["task_id"]: p["completion"] for p in second["completion_proposals"]}
    assert completion["p1-T1"] == "done"


def test_prompt_version_bump_and_prompt_edit_rejudge_everything(world, monkeypatch, tmp_path):
    postgres = Postgres()
    run(Client(), postgres)
    monkeypatch.setattr(assets, "MATCH_PROMPT_VERSION", "sow-match-next")
    client = Client()
    _, meta = run(client, postgres)
    assert len(client.calls) == 2 and meta["cached_pairs"] == 0 and meta["judged_pairs"] == 5
    edited = tmp_path / "prompt.md"
    edited.write_text(assets.MATCH_PROMPT_FILE.read_text() + "\nOne more rule.")
    monkeypatch.setattr(assets, "MATCH_PROMPT_FILE", edited)
    client = Client()
    _, meta = run(client, postgres)  # same version string, different prompt text
    assert len(client.calls) == 2 and meta["cached_pairs"] == 0
    assert len(postgres.judgments) == 15


def test_fallback_model_answers_are_cached_and_recorded(world):
    postgres = Postgres()
    run(Client(answered_model="gemini-3.5-flash-lite"), postgres)
    assert {j["answered_model"] for j in postgres.judgments.values()} == {"gemini-3.5-flash-lite"}
    assert {j["requested_model"] for j in postgres.judgments.values()} == {"m"}
    client = Client(answered_model="gemini-3.8-flash")
    _, meta = run(client, postgres)
    assert client.calls == [] and meta["cache_hit_rate"] == 1.0


def test_a_malformed_answer_is_never_cached_as_no_match(world):
    postgres = Postgres()
    _, meta = run(Client(["malformed"]), postgres)  # p1's only batch is unusable; p2 answers
    assert meta["dropped_batches"] == 1 and meta["per_project"]["p1"]["unjudged_pairs"] == 4
    assert len(postgres.judgments) == 1
    client = Client()
    second, meta = run(client, postgres)
    assert client.judged() == (["T1", "T2"], [1, 2]) and meta["unjudged_pairs"] == 0
    assert len(links(second)) == 5


def test_cached_links_reach_status_and_reconcile(world):
    postgres = Postgres()
    result, _ = run(Client(rule=_only("T1", 1)), postgres)
    pr_lookup = {(p["organization"], p["repository"], p["number"]): p
                 for prs in result["candidate_prs_by_project"].values() for p in prs}
    tasks = [task("p1", "T1")]
    status = build_status(tasks[0], result["validated_matches"], pr_lookup, result["completion_proposals"],
                          as_of=AS_OF, linked_owners={}, roster=set())
    assert status.completion == "done" and status.completed_at == AS_OF and status.evidence_state == "supported"
    assert result["provenance"]["judgment_version"][0] == assets.MATCH_PROMPT_VERSION


def test_derive_completion_rules():
    tasks = [task("p", key) for key in ("HIGH", "MEDIUM", "OPEN", "CLOSED", "NONE", "LATE")]
    prs = {("org", "a", 1): pr("a", 1), ("org", "a", 2): pr("a", 2, merged=False),
           ("org", "a", 3): {**pr("a", 3, merged=False), "state": "closed"},
           ("org", "a", 4): pr("a", 4, merged_at=AS_OF + timedelta(seconds=1))}

    def link(key, number, confidence):
        return {"task_id": f"p-{key}", "organization": "org", "repository": "a", "pr_number": number,
                "confidence": confidence, "reason": "r"}
    matches = [link("HIGH", 1, "high"), link("MEDIUM", 1, "medium"), link("OPEN", 2, "high"),
               link("CLOSED", 3, "high"), link("LATE", 4, "high")]
    result = {p["task_id"]: (p["completion"], p["rationale"]) for p in derive_completion(tasks, matches, prs, as_of=AS_OF)}
    assert result == {"p-HIGH": ("done", COMPLETION_RATIONALES["done"]),
                      "p-MEDIUM": ("partial", COMPLETION_RATIONALES["partial"]),
                      "p-OPEN": ("partial", COMPLETION_RATIONALES["partial"]),
                      "p-CLOSED": ("not_done", COMPLETION_RATIONALES["stale"]),
                      "p-NONE": ("not_done", COMPLETION_RATIONALES["none"]),
                      # merged after the run's as_of: not merged yet, and not open either
                      "p-LATE": ("not_done", COMPLETION_RATIONALES["stale"])}


def test_keys_ignore_state_and_cover_judged_content():
    base = pr("a", 1, merged=False)
    assert pr_evidence_key(base) == pr_evidence_key(pr("a", 1, merged=True))
    assert pr_evidence_key(base)[:2] == ("pull_request", "org/a#1")
    assert pr_evidence_key(base) != pr_evidence_key({**base, "title": "renamed"})
    assert pr_evidence_key({**base, "body": "x" * 1500 + "tail"}) == pr_evidence_key({**base, "body": "x" * 1500})
    one = task("p", "T1")
    assert task_sha256(one) == task_sha256({**one, "task_id": "other", "assignee_pks": ["u"]})
    assert task_sha256(one) != task_sha256({**one, "due_date": AS_OF.date()})
    judged = pair_judgments([], [one], [base])
    assert list(judged.values()) == [{"matched": False, "confidence": None, "reason": None}]
