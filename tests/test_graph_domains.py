"""Shared wiring must preserve the real project, ranking and serving domains."""

import pytest
from dagster import AssetCheckResult, AssetIn, AssetKey, Definitions, asset, asset_check

from pipeline.graph_layout import normalize_assets, normalize_checks


def test_cross_schema_dependencies_checks_and_execution_are_preserved():
    @asset
    def feature_store_schema():
        return "source"

    @asset(key_prefix=["horizon_projects"], group_name="10_projects",
           owners=["team:horizon_projects"], tags={"spec": "T5.3"}, kinds={"postgres"},
           description="Start the project fixture from the real declared source dependency.",
           ins={"source": AssetIn(key=AssetKey("feature_store_schema"))})
    def project_run(source):
        return source + ":projects"

    @asset(key_prefix=["horizon_ranking"], group_name="20_ranking_setup",
           owners=["team:horizon_ranking"], tags={"spec": "T4.1"}, kinds={"postgres"},
           description="T4.1: Start the ranking fixture after projects.",
           ins={"project": AssetIn(key=project_run.key)})
    def ranking_run(project):
        return project + ":ranking"

    @asset(key_prefix=["horizon_api"], group_name="24_ranking_publish",
           owners=["team:horizon_ranking"], tags={"spec": "T4.5"}, kinds={"postgres"},
           description="Publish the ranking fixture after its calculation.",
           ins={"ranking": AssetIn(key=ranking_run.key)})
    def publish_ranking(ranking):
        return ranking + ":published"

    @asset_check(asset=ranking_run)
    def fixture_ranking_ready(ranking_run):
        return AssetCheckResult(passed=ranking_run == "source:projects:ranking")

    original = [feature_store_schema, project_run, ranking_run, publish_ranking]
    assets = normalize_assets(original)
    checks = normalize_checks([fixture_ranking_ready], original)
    keys = {key for definition in assets for key in definition.keys}
    assert keys == {
        AssetKey(["horizon_gt_features", "feature_store_schema"]),
        project_run.key, ranking_run.key, publish_ranking.key,
    }
    project_spec = assets[1].get_asset_spec(project_run.key)
    assert project_spec.deps[0].asset_key == AssetKey(["horizon_gt_features", "feature_store_schema"])
    assert project_spec.owners == ["team:horizon_projects"]
    assert project_spec.metadata["schema"] == "horizon_projects"
    assert project_spec.description.startswith("T5.3: ")
    assert assets[2].get_asset_spec(ranking_run.key).deps[0].asset_key == project_run.key
    assert assets[3].get_asset_spec(publish_ranking.key).deps[0].asset_key == ranking_run.key
    fixture_defs = Definitions(assets=assets, asset_checks=checks)
    result = fixture_defs.resolve_implicit_global_asset_job_def().execute_in_process()
    assert result.success
    assert {event.asset_key for event in result.get_asset_materialization_events()} == keys
    assert result.get_asset_check_evaluations()[0].passed
    assert {key for definition in normalize_assets(assets) for key in definition.keys} == keys


def test_unprefixed_new_assets_and_incomplete_domain_labels_fail_closed():
    @asset
    def new_unprefixed_fixture():
        return "fixture"

    with pytest.raises(ValueError, match="explicit supported schema prefix"):
        normalize_assets([new_unprefixed_fixture])

    @asset(key_prefix=["horizon_projects"])
    def incomplete_project_fixture():
        return "fixture"

    with pytest.raises(ValueError, match="spec, description, owners, kinds"):
        normalize_assets([incomplete_project_fixture])
