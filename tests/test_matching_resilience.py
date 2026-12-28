"""T5.4 matching survives provider overloads and truncated answers without losing work."""
import pytest
from dagster import Failure

from matching_fakes import Client, Postgres, install, pr, run, task
from pipeline import llm
from pipeline.projects import assets


@pytest.fixture
def world(monkeypatch):
    tasks = [task("p1", "T1"), task("p2", "T1"), task("p3", "T1")]
    prs = {"p1": [pr("a", 1), pr("a", 2)], "p2": [pr("b", 3)], "p3": []}
    return install(monkeypatch, tasks, prs)


def test_projects_without_candidates_cost_no_call_and_truncation_splits_the_batch(world):
    client, postgres = Client(["truncate"]), Postgres()
    result, metadata = run(client, postgres)
    # p1: truncated once, then two halves of one PR each; p2: one call; p3: no candidates, no call.
    assert [len(c["pull_requests"]) for c in client.calls] == [2, 1, 1, 1]
    assert result["matches"] == 3 and world == []
    per_project = metadata["per_project"]
    assert per_project["p1"]["truncated_splits"] == 1 and per_project["p3"]["calls"] == 0


def test_an_overloaded_project_is_retried_after_the_others(world):
    busy = llm.OverloadedError("busy", status_code=503)
    client, postgres = Client([busy]), Postgres()
    result, _ = run(client, postgres)
    assert result["matches"] == 3
    assert world == [assets.MATCH_RETRY_PAUSE_SECONDS]
    # p1 refused, p2 answered, then p1 again on the second pass.
    assert [len(c["pull_requests"]) for c in client.calls] == [2, 1, 2]


def test_a_project_still_refused_after_the_second_pass_fails_closed_without_writing(world):
    busy = llm.OverloadedError("busy", status_code=503)
    client, postgres = Client([busy, "answer", busy]), Postgres()
    with pytest.raises(Failure, match="p1"):
        run(client, postgres)
    # Neither links nor p2's answered judgments are written: the run writes all or nothing.
    assert postgres.matches == [] and postgres.judgments == {}


def test_request_errors_are_not_retried(world):
    client, postgres = Client([llm.APIStatusError("bad schema", status_code=400)]), Postgres()
    with pytest.raises(llm.APIStatusError):
        run(client, postgres)
    assert len(client.calls) == 1 and world == []
