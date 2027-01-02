"""The task-by-task check that decides which links are real proof."""
from matching_fakes import Client, Postgres, commit, install, links, pr, run, task
from pipeline.projects import proof

ITEM = {"kind": "pull_request", "repository": "a", "number": 1, "title": "Cap drawing corners",
        "description": "Preserve loaded\n**boundaries** when editing.", "commit_messages": ["Add parcel map API"]}


def _answer(verdict, *proofs):
    return lambda payload: {"verdicts": [{"task_key": t["task_key"], "verdict": verdict, "proofs": [
        {"item": item, "quote": quote, "reason": "Named work."} for item, quote in proofs]} for t in payload["tasks"]]}


def test_a_quote_must_really_be_in_the_evidence():
    assert proof.quoted("preserve loaded boundaries", ITEM) and proof.quoted("Add parcel map API", ITEM)
    for invented in ("based on usability testing", "Cap drawing corners after usability testing", "map", "", "..."):
        assert not proof.quoted(invented, ITEM), invented


def _run(monkeypatch, client, **evidence):
    install(monkeypatch, [task("p", "T1")], {"p": evidence.get("prs", [])}, {"p": evidence.get("commits", [])})
    postgres = Postgres()
    return run(client, postgres), postgres


def test_an_invented_quote_never_makes_a_task_done(monkeypatch):
    # Seen from Gemini on 2026-12-30: a drawing fix credited as user testing "based on usability testing".
    client = Client(proof=_answer("proven", ("E1", "based on usability testing")))
    (result, _), _ = _run(monkeypatch, client, prs=[pr("a", 1, title="Cap drawing corners")])
    assert [link[4] for link in links(result)] == ["medium"]
    assert result["completion_proposals"][0]["completion"] == "partial"


def test_a_task_with_no_evidence_loses_its_links_and_a_genuine_proof_adds_one(monkeypatch):
    (result, _), _ = _run(monkeypatch, Client(proof=_answer("none")), prs=[pr("a", 1)])
    assert links(result) == [] and result["completion_proposals"][0]["completion"] == "not_done"
    missed = Client(rule=lambda t, p: None, proof=_answer("proven", ("E1", "Cap drawing corners")))
    (result, _), _ = _run(monkeypatch, missed, prs=[pr("a", 1, title="Cap drawing corners")])
    assert [(link[4], link[5]) for link in links(result)] == [("high", "Named work.")]


def test_a_small_commit_is_not_proof_even_when_quoted(monkeypatch):
    client = Client(commit_rule=lambda t, c: "high", proof=_answer("proven", ("E1", "Add parcel map API")))
    (result, _), _ = _run(monkeypatch, client, commits=[{**commit("a", "s1", subject="Add parcel map API"), "lines_added": 3}])
    assert result["completion_proposals"][0]["completion"] == "partial"


def test_no_usable_answer_is_not_cached_and_a_cached_run_makes_no_call(monkeypatch):
    broken = Client(proof=lambda payload: {"verdicts": "nope"})
    (_, metadata), postgres = _run(monkeypatch, broken, prs=[pr("a", 1)])
    assert postgres.judgments == {} and any("no usable proof" in w for w in metadata["model_warnings"])
    good = Client()
    run(good, postgres)
    again = Client()
    run(again, postgres)
    assert len(good.proof_calls) == 1 and again.calls == [] and again.proof_calls == []


def test_a_pull_request_closed_without_merging_is_never_offered_as_proof(monkeypatch):
    client = Client()
    (result, _), _ = _run(monkeypatch, client, prs=[pr("a", 1, merged=False, state="closed"), pr("a", 2)])
    assert client.proof_calls[0]["tasks"][0]["leads"] == ["E1"]
    assert [[e["number"] for e in call["evidence"]] for call in client.proof_calls] == [[2]]
    assert [(link[3], link[4]) for link in links(result)] == [(1, "medium"), (2, "high")]


def test_a_merged_helper_does_not_finish_work_that_is_still_open(monkeypatch):
    # Amazon Leo, 2026-12-31: an open "WIP" slider was cited beside a merged data backfill.
    def answer(payload):
        ids = {e["title"]: e["item"] for e in payload["evidence"]}
        return _answer("proven", (ids["Timeline slider"], "Timeline slider"), (ids["History backfill"], "History backfill"))(payload)
    prs = [pr("a", 1, title="History backfill"), pr("a", 2, title="Timeline slider", merged=False)]
    (result, _), _ = _run(monkeypatch, Client(proof=answer), prs=prs)
    assert [(link[3], link[4]) for link in links(result)] == [(1, "medium"), (2, "high")]
    assert result["completion_proposals"][0]["completion"] == "partial"


def test_a_disagreement_gets_one_second_look():
    answers = iter(["none", "partly"])
    client = Client(proof=lambda payload: _answer(next(answers))(payload))
    verdicts, calls = proof.check(client, "m", [task("p", "T1"), task("p", "T2")], [ITEM], expected={"T2"})
    assert calls == 2 and [t["task_key"] for t in client.proof_calls[1]["tasks"]] == ["T2"]
    assert (verdicts["T1"]["verdict"], verdicts["T2"]["verdict"]) == ("none", "partly")


def test_every_unproven_task_gets_its_own_second_look_until_something_proves_it(monkeypatch):
    # Seen on 2027-01-01: a merged chat page was passed over because the first reading linked nothing to it.
    tasks = [task("p", "T1"), task("p", "T2")]
    install(monkeypatch, tasks, {"p": [pr("a", 1, title="Chat page")]}, {"p": []})
    postgres = Postgres()
    skimmed = Client(rule=lambda t, p: None, proof=lambda payload: _answer(
        *(("proven", ("E1", "Chat page")) if len(payload["tasks"]) == 1 else ("none",)))(payload))
    result, _ = run(skimmed, postgres)
    assert [[t["task_key"] for t in call["tasks"]] for call in skimmed.proof_calls] == [["T1", "T2"], ["T1"], ["T2"]]
    assert [p["completion"] for p in result["completion_proposals"]] == ["done", "done"]
    # Both are proven now, so a later unrelated pull request costs one proof call, not three.
    install(monkeypatch, tasks, {"p": [pr("a", 1, title="Chat page"), pr("a", 2, title="Bump packages")]}, {"p": []})
    later = Client(rule=lambda t, p: None, proof=_answer("none"))
    run(later, postgres)
    assert len(later.proof_calls) == 1


def test_missing_tasks_are_asked_again_in_smaller_groups():
    client = Client(proof=lambda payload: _answer("none")({"tasks": payload["tasks"][:1]}))
    verdicts, calls = proof.check(client, "m", [task("p", k) for k in ("T1", "T2", "T3")], [ITEM])
    assert set(verdicts) == {"T1", "T2", "T3"} and calls == 3
