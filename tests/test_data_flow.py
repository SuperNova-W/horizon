"""The data flow page names every step, draws a map without loops and reports real runs."""

import time

import pytest
from dagster import (AssetCheckResult, AssetCheckSeverity, DagsterInstance, Definitions, MaterializeResult, asset,
                     asset_check, define_asset_job)
from starlette.testclient import TestClient

from pipeline.data_flow.app import create_app
from pipeline.data_flow.data import RunHistory, build_graph, delete_old_runs, essential_links, step_names
from pipeline.data_flow.stages import HANDOFFS, OUTPUTS, PHASES, SOURCES, STAGES, STEPS
from pipeline.definitions import defs


@pytest.fixture(scope="module")
def graph():
    return build_graph(defs)


def test_every_stage_and_step_has_a_plain_name(graph):
    assets = defs.get_repository_def().assets_defs_by_key
    assert {key.path[-1] for key in assets} == set(STEPS)
    assert {definition.get_asset_spec(key).group_name for key, definition in assets.items()} == set(STAGES)
    assert list(STAGES) == sorted(STAGES)
    assert {phase for phase, *_ in STAGES.values()} == set(PHASES)
    assert len({title for title, _ in STEPS.values()}) == len(STEPS)
    for _, _, steps in SOURCES + OUTPUTS:
        assert set(steps) <= set(STEPS)
    for _, _, _, step, number, label in STAGES.values():
        assert (step in STEPS and number and label) or (step is None and number is None)


def test_the_map_runs_forward_only(graph):
    assert all(source < target for source, target in graph["links"]), "a stage may only read from earlier stages"
    assert set(HANDOFFS) <= {tuple(link) for link in graph["links"]}
    reached = {"00_prepare_database"}
    for source, target in graph["shown"]:
        reached.add(target)
    assert reached == set(STAGES)


def test_essential_links_hide_what_a_longer_way_shows():
    assert essential_links({("a", "b"), ("b", "c"), ("a", "c"), ("c", "d"), ("a", "d")}) == {("a", "b"), ("b", "c"), ("c", "d")}


def _small_pipeline():
    """Assets with real step names, so the page can describe them."""
    @asset
    def peopleportal_projects():
        return MaterializeResult(metadata={"projects": 3, "secret_name": "Ada", "complete": True})

    @asset
    def gitea_repository():
        return MaterializeResult(metadata={"files": 5})

    @asset(deps=[gitea_repository])
    def blame_capture(context):
        if context.run.tags["horizon/repository"] == "org/bad":
            raise ValueError("clone refused")

    @asset_check(asset=gitea_repository)
    def has_files(context):
        return AssetCheckResult(passed=context.run.tags["horizon/repository"] != "org/two", severity=AssetCheckSeverity.WARN,
                                metadata={"files": 5})

    @asset
    def publish_ranking():
        pass

    return Definitions(
        assets=[peopleportal_projects, gitea_repository, blame_capture, publish_ranking], asset_checks=[has_files],
        jobs=[define_asset_job("weekly_sources", [peopleportal_projects]),
              define_asset_job("blame_ownership", [gitea_repository, blame_capture]),
              define_asset_job("weekly_ranking", [publish_ranking])])


def _run(small, instance, job, **tags):
    return small.resolve_job_def(job).execute_in_process(
        instance=instance, raise_on_error=False, tags={f"horizon/{key}": value for key, value in tags.items()})


def test_runs_of_one_pipeline_are_shown_together():
    small = _small_pipeline()
    with DagsterInstance.ephemeral() as instance:
        source = _run(small, instance, "weekly_sources").run_id
        for repository in ("org/one", "org/two"):
            _run(small, instance, "blame_ownership", source_run_id=source, repository=repository)
        assert RunHistory(instance, step_names(small)).list()[0]["status"] == "running", "the next part is about to start"
        assert RunHistory(instance, step_names(small), now=lambda: time.time() + 600).list()[0]["status"] == "partial"
        _run(small, instance, "weekly_ranking", source_run_id=source)

        history = RunHistory(instance, step_names(small))
        [cycle] = history.list()
        assert (cycle["id"], cycle["status"]) == (source, "ok")
        run = history.get(source)
        assert run["steps"]["gitea_repository"]["numbers"] == {"files": 10}
        assert run["steps"]["gitea_repository"]["status"] == "warning"
        assert run["steps"]["gitea_repository"]["checks"]["has_files"]["passed"] == 1
        assert [miss["repository"] for miss in run["steps"]["gitea_repository"]["checks"]["has_files"]["missed"]] == ["org/two"]
        assert run["steps"]["peopleportal_projects"]["numbers"] == {"projects": 3}, "only whole numbers, never text"
        assert run["phases"]["repository"]["runs"] == 2
        assert {row["name"] for row in run["repositories"]} == {"org/one", "org/two"}
        assert history.get("unknown") is None


def test_a_failure_names_the_repository_and_a_good_retry_replaces_it():
    small = _small_pipeline()
    with DagsterInstance.ephemeral() as instance:
        source = _run(small, instance, "weekly_sources").run_id
        _run(small, instance, "blame_ownership", source_run_id=source, repository="org/bad")
        run = RunHistory(instance, step_names(small)).get(source)
        assert run["status"] == run["steps"]["blame_capture"]["status"] == "failed"
        assert run["steps"]["blame_capture"]["errors"][0]["repository"] == "org/bad"
        assert "clone refused" in run["steps"]["blame_capture"]["errors"][0]["message"]
        assert "clone refused" in run["repositories"][0]["error"]

        _run(small, instance, "weekly_ranking", source_run_id=source)
        _run(small, instance, "weekly_ranking", source_run_id=source)
        assert RunHistory(instance, step_names(small)).get(source)["phases"]["ranking"]["runs"] == 1


def test_old_runs_are_deleted():
    small = _small_pipeline()
    with DagsterInstance.ephemeral() as instance:
        _run(small, instance, "weekly_sources")
        assert delete_old_runs(instance, days=90) == 0
        assert delete_old_runs(instance, days=90, now=lambda: time.time() + 91 * 86400) == 1
        assert RunHistory(instance).list() == []


def test_the_page_and_its_data_are_served():
    with DagsterInstance.ephemeral() as instance:
        client = TestClient(create_app(defs, instance, "https://dagster.example/"))
        page = client.get("/")
        assert page.status_code == 200 and "Horizon data flow" in page.text
        assert "http://" not in page.text.replace("http://www.w3.org/2000/svg", ""), "the page loads nothing from outside"
        assert "default-src 'none'" in page.headers["content-security-policy"]
        data = client.get("/api/graph").json()
        assert data["dagster_url"] == "https://dagster.example" and len(data["steps"]) == len(STEPS)
        assert client.get("/api/runs").json() == []
        assert client.get("/api/runs/none").status_code == 404
        assert client.post("/api/runs").status_code == 405
        assert TestClient(create_app(defs, instance, "/dagster")).get("/api/graph").json()["dagster_url"] == "/dagster"
