from dagster import AssetKey, Definitions

from pipeline.assets.parse import _PARSED_ATTRIBUTES
from pipeline.config import PipelineSettings
from pipeline.definitions import defs, REPOSITORY_ASSETS
from pipeline.resources import (
    AuthentikClient,
    GiteaClient,
    GitWorkspace,
    PostgresResource,
    build_resources,
)
from pipeline.projects.assets import SowBreakdownClient


ASSET_KEYS = {
    AssetKey(["horizon_gt_features", "gitea_repository"]),
    AssetKey(["horizon_gt_features", "authentik_users"]),
    AssetKey(["horizon_gt_features", "gitea_pull_request_reviews"]),
    AssetKey(["horizon_gt_features", "gitea_pull_request_commits"]),
    AssetKey(["horizon_gt_features", "gitea_pushed_commits"]),
    AssetKey(["horizon_gt_features", "blame_capture"]),
    AssetKey(["horizon_gt_features", "git_commit_history"]),
    AssetKey(["horizon_gt_features", "persist_git_commit_history"]),
    AssetKey(["horizon_gt_features", "blame_records"]),
    AssetKey(["horizon_gt_features", "file_ownership"]),
    AssetKey(["horizon_gt_features", "member_repository_ownership"]),
    AssetKey(["horizon_gt_features", "member_ownership"]),
    AssetKey(["horizon_gt_features", "identity_clusters"]),
    AssetKey(["horizon_gt_features", "eligible_file_ownership"]),
    AssetKey(["horizon_gt_features", "engineering_contribution"]),
    AssetKey(["horizon_gt_features", "member_pr_review_counts"]),
    AssetKey(["horizon_gt_features", "pr_linked_commit_messages"]),
    AssetKey(["horizon_gt_features", "feature_store_schema"]),
    AssetKey(["horizon_gt_features", "pipeline_run_started"]),
    AssetKey(["horizon_gt_features", "pipeline_run_completed"]),
    AssetKey(["horizon_gt_features", "persist_blame_records"]),
    AssetKey(["horizon_gt_features", "persist_blame_commit_summary"]),
    AssetKey(["horizon_gt_features", "prune_blame_lines"]),
    AssetKey(["horizon_gt_features", "persist_authentik_roster_snapshot"]),
    AssetKey(["horizon_gt_features", "persist_git_identity_mapping"]),
    AssetKey(["horizon_gt_features", "persist_file_ownership"]),
    AssetKey(["horizon_gt_features", "persist_member_repository_ownership"]),
    AssetKey(["horizon_gt_features", "persist_member_ownership"]),
    AssetKey(["horizon_gt_features", "persist_eligible_file_ownership"]),
    AssetKey(["horizon_gt_features", "persist_engineering_contribution"]),
    AssetKey(["horizon_gt_features", "persist_member_pr_review_counts"]),
    AssetKey(["horizon_gt_features", "persist_pr_linked_commit_messages"]),
    AssetKey(["horizon_gt_features", "peopleportal_projects"]),
    AssetKey(["horizon_gt_features", "project_repositories"]),
    AssetKey(["horizon_gt_features", "gitea_pull_requests"]),
    AssetKey(["horizon_gt_features", "persist_project_sources"]),
    AssetKey(["horizon_gt_features", "survey_responses"]),
    AssetKey(["horizon_gt_features", "persist_survey_responses"]),
    AssetKey(["horizon_ranking", "ranking_run"]),
    AssetKey(["horizon_ranking", "ranked_members"]),
    AssetKey(["horizon_ranking", "code_and_tenure_metrics"]),
    AssetKey(["horizon_ranking", "delivery_metrics"]),
    AssetKey(["horizon_ranking", "review_and_rating_metrics"]),
    AssetKey(["horizon_ranking", "member_scores"]),
    AssetKey(["horizon_ranking", "member_explanations"]),
    AssetKey(["horizon_api", "publish_ranking"]),
    AssetKey(["horizon_projects", "sow_documents"]),
    AssetKey(["horizon_projects", "project_run"]),
    AssetKey(["horizon_projects", "sow_tasks"]),
    AssetKey(["horizon_projects", "sow_task_matches"]),
    AssetKey(["horizon_projects", "sow_task_status"]),
    AssetKey(["horizon_projects", "project_flow_metrics"]),
    AssetKey(["horizon_projects", "project_review_metrics"]),
    AssetKey(["horizon_projects", "project_ownership_metrics"]),
    AssetKey(["horizon_projects", "sow_findings"]),
    AssetKey(["horizon_projects", "project_risk_flags"]),
    AssetKey(["horizon_projects", "project_health"]),
    AssetKey(["horizon_projects", "project_weekly_changes"]),
    AssetKey(["horizon_projects", "publish_projects"]),
}
SOURCE_ASSET_KEYS = set()


def test_definitions_expose_the_blame_assets():
    assert isinstance(defs, Definitions)
    assert set(defs.resolve_all_asset_keys()) == ASSET_KEYS | SOURCE_ASSET_KEYS


def test_definitions_resolve_into_a_repository():
    """This is what `dagster dev` does on boot, so it catches bad wiring here."""
    assert set(defs.get_repository_def().assets_defs_by_key) == ASSET_KEYS


def test_the_layers_depend_on_each_other_in_order():
    """The graph, not the import order, is what makes each layer follow the last."""
    assets_by_key = defs.get_repository_def().assets_defs_by_key

    def deps_of(name):
        key = AssetKey(["horizon_gt_features", name])
        return assets_by_key[key].asset_deps[key]

    assert AssetKey(["horizon_gt_features", "gitea_repository"]) in deps_of("blame_capture")
    assert AssetKey(["horizon_gt_features", "blame_capture"]) in deps_of("blame_records")
    assert AssetKey(["horizon_gt_features", "blame_records"]) in deps_of("file_ownership")
    assert AssetKey(["horizon_gt_features", "file_ownership"]) in deps_of("member_repository_ownership")
    assert AssetKey(["horizon_gt_features", "member_repository_ownership"]) in deps_of("member_ownership")
    assert AssetKey(["horizon_gt_features", "blame_records"]) in deps_of("member_ownership")
    assert AssetKey(["horizon_gt_features", "gitea_pull_request_commits"]) in deps_of("identity_clusters")
    assert AssetKey(["horizon_gt_features", "gitea_pushed_commits"]) in deps_of("identity_clusters")
    assert AssetKey(["horizon_gt_features", "identity_clusters"]) in deps_of("pr_linked_commit_messages")
    ranking_deps = assets_by_key[AssetKey(["horizon_ranking", "ranking_run"])].asset_deps[
        AssetKey(["horizon_ranking", "ranking_run"])
    ]
    assert AssetKey(["horizon_gt_features", "persist_project_sources"]) in ranking_deps
    assert AssetKey(["horizon_gt_features", "pipeline_run_completed"]) in ranking_deps


def test_t45_t46_assets_follow_scores_and_stay_out_of_blame_only_job():
    repository = defs.get_repository_def()
    assets = repository.assets_defs_by_key
    scores = AssetKey(["horizon_ranking", "member_scores"])
    explanations = AssetKey(["horizon_ranking", "member_explanations"])
    publisher = AssetKey(["horizon_api", "publish_ranking"])
    score_deps = assets[scores].asset_deps[scores]
    explanation_deps = assets[explanations].asset_deps[explanations]
    publish_deps = assets[publisher].asset_deps[publisher]
    # Michael's T4.5 reads the member snapshot through ranking_run and the metric assets.
    assert AssetKey(["horizon_ranking", "ranking_run"]) in score_deps
    assert AssetKey(["horizon_ranking", "code_and_tenure_metrics"]) in score_deps
    assert AssetKey(["horizon_ranking", "review_and_rating_metrics"]) in score_deps
    assert scores in explanation_deps
    assert scores in publish_deps
    assert explanations in publish_deps
    blame_keys = set(repository.get_job("blame_ownership").asset_layer.selected_asset_keys)
    assert scores not in blame_keys and explanations not in blame_keys and publisher not in blame_keys
    ranking_keys = set(repository.get_job("weekly_ranking").asset_layer.selected_asset_keys)
    assert scores in ranking_keys and explanations in ranking_keys and publisher in ranking_keys


def test_t43_asset_consumes_real_pinned_sources_and_follows_member_snapshot():
    assets = defs.get_repository_def().assets_defs_by_key
    key = AssetKey(["horizon_ranking", "review_and_rating_metrics"])
    deps = assets[key].asset_deps[key]
    assert {
        AssetKey(["horizon_ranking", "ranked_members"]),
        AssetKey(["horizon_gt_features", "persist_survey_responses"]),
        AssetKey(["horizon_gt_features", "persist_project_sources"]),
        AssetKey(["horizon_gt_features", "persist_pr_linked_commit_messages"]),
        AssetKey(["horizon_gt_features", "persist_authentik_roster_snapshot"]),
    } <= deps


def test_t57_asset_consumes_the_project_run_and_actual_ownership_sources():
    assets = defs.get_repository_def().assets_defs_by_key
    key = AssetKey(["horizon_projects", "project_ownership_metrics"])
    deps = assets[key].asset_deps[key]
    assert {
        AssetKey(["horizon_projects", "project_run"]),
        AssetKey(["horizon_gt_features", "persist_project_sources"]),
        AssetKey(["horizon_gt_features", "pipeline_run_completed"]),
        AssetKey(["horizon_gt_features", "persist_blame_commit_summary"]),
        AssetKey(["horizon_gt_features", "persist_git_commit_history"]),
        AssetKey(["horizon_gt_features", "persist_pr_linked_commit_messages"]),
    } <= deps


def test_project_run_freezes_after_current_sow_source_retrieval():
    assets = defs.get_repository_def().assets_defs_by_key
    key = AssetKey(["horizon_projects", "project_run"])
    assert AssetKey(["horizon_projects", "sow_documents"]) in assets[key].asset_deps[key]


def test_t58_risk_health_publication_feed_actual_t59_findings():
    repository = defs.get_repository_def()
    assets = repository.assets_defs_by_key
    key = AssetKey(["horizon_projects", "sow_findings"])
    deps = assets[key].asset_deps[key]
    assert {
        AssetKey(["horizon_projects", "project_run"]),
        AssetKey(["horizon_projects", "sow_tasks"]),
        AssetKey(["horizon_projects", "sow_task_matches"]),
        AssetKey(["horizon_projects", "sow_task_status"]),
        AssetKey(["horizon_projects", "project_risk_flags"]),
    } <= deps
    risk_key = AssetKey(["horizon_projects", "project_risk_flags"])
    health_key = AssetKey(["horizon_projects", "project_health"])
    publisher_key = AssetKey(["horizon_projects", "publish_projects"])
    assert risk_key in assets
    assert risk_key not in repository.source_assets_by_key
    assert {AssetKey(["horizon_projects", "project_flow_metrics"]),
            AssetKey(["horizon_projects", "project_review_metrics"]),
            AssetKey(["horizon_projects", "project_ownership_metrics"])} <= assets[risk_key].asset_deps[risk_key]
    assert {risk_key, key} <= assets[health_key].asset_deps[health_key]
    assert {risk_key, key, health_key} <= assets[publisher_key].asset_deps[publisher_key]
    changes_key = AssetKey(["horizon_projects", "project_weekly_changes"])
    assert health_key in assets[changes_key].asset_deps[changes_key]
    assert changes_key in assets[publisher_key].asset_deps[publisher_key]
    assert assets[risk_key].get_asset_spec(risk_key).group_name == "13_project_risk"
    assert assets[key].get_asset_spec(key).group_name == "13_sow_findings"
    assert assets[health_key].get_asset_spec(health_key).group_name == "14_project_health"
    assert assets[publisher_key].get_asset_spec(publisher_key).group_name == "15_project_publication"


def test_each_layer_has_readable_schema_and_stage_metadata():
    from collections import Counter

    repository = defs.get_repository_def()
    assets = repository.assets_defs_by_key
    counts = Counter()
    groups = {}
    for key, definition in assets.items():
        spec = definition.get_asset_spec(key)
        assert key.path[0] in {"horizon_gt_features", "horizon_ranking", "horizon_projects", "horizon_api"} and len(key.path) == 2
        expected_owner = ("team:MichaelHiddenMB" if key.path[0] in {"horizon_ranking", "horizon_api"}
                          else "team:innovateshah" if key.path[0] == "horizon_projects"
                          else "yash.ponnaganti@gmail.com")
        assert spec.owners == [expected_owner]
        assert spec.tags["spec"].startswith("T")
        assert spec.description.startswith(spec.tags["spec"] + ": ")
        assert spec.kinds and "python" in spec.kinds
        groups[key.path[-1]] = spec.group_name
        counts[spec.group_name] += 1
    assert max(counts.values()) <= 12
    assert groups["identity_clusters"] < groups["engineering_contribution"]
    assert groups["feature_store_schema"] < groups["peopleportal_projects"]
    assert groups["ranking_run"] == groups["ranked_members"] == "20_ranking_setup"
    assert groups["project_flow_metrics"] == "12_project_metrics"
    assert groups["project_review_metrics"] == "12_project_metrics"
    assert groups["project_ownership_metrics"] == "12_project_metrics"
    assert groups["sow_findings"] == "13_sow_findings"
    assert groups["project_risk_flags"] == "13_project_risk"
    assert groups["project_health"] == "14_project_health"
    assert groups["project_weekly_changes"] == "14_project_health"
    assert groups["publish_projects"] == "15_project_publication"
    assert groups["code_and_tenure_metrics"] == "21_ranking_metrics"
    assert groups["review_and_rating_metrics"] == "21_ranking_metrics"
    assert groups["member_scores"] == "22_ranking_scoring"
    assert groups["member_explanations"] == "23_ranking_explanations"
    assert groups["publish_ranking"] == "24_ranking_publish"
    assert groups["sow_documents"] == "02_optional_sources"
    assert groups["project_run"] == groups["sow_tasks"] == "10_project_calculation"
    assert groups["sow_task_matches"] == groups["sow_task_status"] == "11_project_matching"
    weekly = repository.get_job("horizon_weekly")
    assert set(weekly.asset_layer.selected_asset_keys) == set(assets)
    assert assets[AssetKey(["horizon_gt_features", "gitea_repository"])].node_def.name == "gitea_repository"


def test_every_check_is_registered_against_its_asset():
    checks = defs.get_repository_def().asset_checks_defs_by_key

    assert {(key.asset_key, key.name) for key in checks} == {
        (AssetKey(["horizon_gt_features", "blame_capture"]), "capture_is_non_empty"),
        (AssetKey(["horizon_gt_features", "blame_capture"]), "capture_accounts_for_every_tracked_file"),
        (AssetKey(["horizon_gt_features", "git_commit_history"]), "commit_log_parses_completely"),
        (AssetKey(["horizon_gt_features", "git_commit_history"]), "blame_summary_commits_in_history"),
        (AssetKey(["horizon_gt_features", "blame_records"]), "records_carry_every_field"),
        (AssetKey(["horizon_gt_features", "blame_records"]), "records_parse_completely"),
        (AssetKey(["horizon_gt_features", "persist_blame_commit_summary"]), "summary_matches_blame"),
        (AssetKey(["horizon_gt_features", "authentik_users"]), "roster_is_non_empty"),
        (AssetKey(["horizon_gt_features", "engineering_contribution"]), "identity_coverage"),
        (AssetKey(["horizon_gt_features", "member_pr_review_counts"]), "pr_reviewers_resolve_or_need_review"),
        (AssetKey(["horizon_gt_features", "peopleportal_projects"]), "projects_are_non_empty"),
        (AssetKey(["horizon_gt_features", "project_repositories"]), "project_orgs_have_repositories"),
        (AssetKey(["horizon_gt_features", "gitea_pull_requests"]), "pull_request_pages_are_complete"),
        (AssetKey(["horizon_gt_features", "peopleportal_projects"]), "project_source_freshness"),
        (AssetKey(["horizon_gt_features", "gitea_pull_requests"]), "pull_request_source_freshness"),
        (AssetKey(["horizon_gt_features", "persist_project_sources"]), "expected_repository_pipeline_freshness"),
        (AssetKey(["horizon_ranking", "member_scores"]), "member_scores_integrity"),
        (AssetKey(["horizon_api", "publish_ranking"]), "publish_ranking_integrity"),
        (AssetKey(["horizon_gt_features", "persist_survey_responses"]), "survey_source_contract_freshness"),
        (AssetKey(["horizon_gt_features", "persist_project_sources"]), "sow_source_contract_freshness"),
        (AssetKey(["horizon_projects", "sow_documents"]), "sow_fetch_integrity"),
        (AssetKey(["horizon_projects", "sow_tasks"]), "sow_task_integrity"),
        (AssetKey(["horizon_projects", "sow_task_matches"]), "sow_matches_integrity"),
        (AssetKey(["horizon_projects", "sow_task_status"]), "sow_status_integrity"),
        (AssetKey(["horizon_projects", "project_flow_metrics"]), "project_flow_metric_integrity"),
        (AssetKey(["horizon_projects", "project_review_metrics"]), "project_review_metric_integrity"),
        (AssetKey(["horizon_projects", "project_ownership_metrics"]), "project_ownership_metric_integrity"),
        (AssetKey(["horizon_projects", "sow_findings"]), "sow_findings_integrity"),
        (AssetKey(["horizon_projects", "project_risk_flags"]), "project_risk_flags_integrity"),
        (AssetKey(["horizon_projects", "project_health"]), "project_health_integrity"),
        (AssetKey(["horizon_projects", "publish_projects"]), "project_publication_integrity"),
        (AssetKey(["horizon_projects", "project_weekly_changes"]), "project_weekly_changes_cover_every_project"),
    }
    source_check_names = {
        "projects_are_non_empty",
        "project_orgs_have_repositories",
        "pull_request_pages_are_complete",
    }
    assert all(
        spec.blocking
        for check in checks.values()
        for spec in check.check_specs
        if spec.name in source_check_names
    )


def test_persistence_assets_depend_on_schema_setup_and_computed_rows():
    assets_by_key = defs.get_repository_def().assets_defs_by_key

    def deps_of(name):
        key = AssetKey(["horizon_gt_features", name])
        return assets_by_key[key].asset_deps[key]

    persistence_assets = {
        "persist_blame_records": "blame_records",
        "persist_authentik_roster_snapshot": "authentik_users",
        "persist_git_identity_mapping": "identity_clusters",
        "persist_file_ownership": "file_ownership",
        "persist_member_repository_ownership": "member_repository_ownership",
        "persist_member_ownership": "member_ownership",
        "persist_eligible_file_ownership": "eligible_file_ownership",
        "persist_engineering_contribution": "engineering_contribution",
        "persist_member_pr_review_counts": "member_pr_review_counts",
        "persist_pr_linked_commit_messages": "pr_linked_commit_messages",
    }
    for persistence_asset, data_asset in persistence_assets.items():
        assert AssetKey(["horizon_gt_features", "feature_store_schema"]) in deps_of(persistence_asset)
        assert AssetKey(["horizon_gt_features", data_asset]) in deps_of(persistence_asset)
        assert AssetKey(["horizon_gt_features", "pipeline_run_started"]) in deps_of(persistence_asset)
    history_key = AssetKey(["horizon_gt_features", "persist_git_commit_history"])
    assert AssetKey(["horizon_gt_features", "feature_store_schema"]) in defs.get_repository_def().assets_defs_by_key[history_key].asset_deps[history_key]
    assert AssetKey(["horizon_gt_features", "git_commit_history"]) in defs.get_repository_def().assets_defs_by_key[history_key].asset_deps[history_key]
    assert AssetKey(["horizon_gt_features", "pipeline_run_started"]) in defs.get_repository_def().assets_defs_by_key[history_key].asset_deps[history_key]
    assert AssetKey(["horizon_gt_features", "feature_store_schema"]) in deps_of("pipeline_run_started")
    assert AssetKey(["horizon_gt_features", "blame_capture"]) in deps_of("pipeline_run_started")
    assert AssetKey(["horizon_gt_features", "authentik_users"]) in deps_of("pipeline_run_started")
    assert AssetKey(["horizon_gt_features", "pipeline_run_started"]) in deps_of("pipeline_run_completed")
    assert AssetKey(["horizon_gt_features", "persist_git_commit_history"]) in deps_of("pipeline_run_completed")
    assert all(
        AssetKey(["horizon_gt_features", name]) in deps_of("pipeline_run_completed")
        for name in persistence_assets
    )


def test_blame_records_publishes_its_parsed_attributes():
    definition = defs.get_repository_def().assets_defs_by_key[AssetKey(["horizon_gt_features", "blame_records"])]
    metadata = definition.metadata_by_key[AssetKey(["horizon_gt_features", "blame_records"])]

    attributes = metadata["parsed_attributes"].value
    schema_names = [column.name for column in metadata["dagster/column_schema"].columns]

    assert [attribute["name"] for attribute in attributes] == schema_names
    assert all(attribute["source"] for attribute in attributes)
    assert all(attribute["description"] for attribute in attributes)

    preview = metadata["attribute_preview"].value
    assert len(preview.records) == len(attributes)
    assert [column.name for column in preview.schema.columns] == [
        "attribute",
        "type",
        "source",
        "description",
    ]


def test_ownership_assets_publish_table_schemas_for_dagster():
    assets_by_key = defs.get_repository_def().assets_defs_by_key
    expected = {
        "file_ownership": [
            "organization",
            "repository",
            "file_path",
            "author_name",
            "author_email",
            "surviving_lines",
            "file_lines",
            "ownership_share",
        ],
        "member_repository_ownership": [
            "organization",
            "repository",
            "author_name",
            "author_email",
            "surviving_lines",
            "repository_lines",
            "ownership_share",
            "files_owned",
            "majority_owned_files",
            "rank",
        ],
        "member_ownership": [
            "organization",
            "author_name",
            "author_email",
            "surviving_lines",
            "surviving_commits",
            "files_owned",
            "repositories",
            "majority_owned_files",
            "average_file_share",
        ],
    }

    for name, columns in expected.items():
        metadata = assets_by_key[AssetKey(["horizon_gt_features", name])].metadata_by_key[AssetKey(["horizon_gt_features", name])]
        assert [column.name for column in metadata["dagster/column_schema"].columns] == columns
        assert metadata["table"] == name


def test_definitions_expose_shared_resources():
    assert set(defs.resources) == {
        "gitea",
        "authentik",
        "peopleportal",
        "breakdown_client",
        "workspace",
        "postgres",
    }


def test_project_source_job_and_blame_job_are_separate():
    repository = defs.get_repository_def()
    ingest = repository.get_job("ingest_project_sources")
    blame = repository.get_job("blame_ownership")
    ingest_keys = {key.to_user_string() for key in ingest.asset_layer.selected_asset_keys}
    blame_keys = {key.to_user_string() for key in blame.asset_layer.selected_asset_keys}
    assert ingest_keys == {
        "horizon_gt_features/feature_store_schema",
        "horizon_gt_features/peopleportal_projects",
        "horizon_gt_features/project_repositories",
        "horizon_gt_features/gitea_pull_requests",
        "horizon_gt_features/persist_project_sources",
        "horizon_projects/sow_documents",
    }
    assert "horizon_gt_features/gitea_repository" in blame_keys and "horizon_gt_features/pipeline_run_completed" in blame_keys
    assert not blame_keys & (ingest_keys - {"horizon_gt_features/feature_store_schema"})


def test_repository_job_uses_only_the_explicit_repository_allowlist():
    repository = defs.get_repository_def()
    actual = set(repository.get_job("blame_ownership").asset_layer.selected_asset_keys)
    allowlist = {key for asset in REPOSITORY_ASSETS for key in asset.keys}
    assert actual == allowlist
    assert not any(key.path[0] in {"horizon_projects", "horizon_ranking", "horizon_api"}
                   for key in actual)
    assert AssetKey(["horizon_gt_features", "feature_store_schema"]) in actual


def test_persist_project_sources_depends_on_all_three_sources():
    assets_by_key = defs.get_repository_def().assets_defs_by_key
    key = AssetKey(["horizon_gt_features", "persist_project_sources"])
    deps = assets_by_key[key].asset_deps[key]
    assert {
        AssetKey(["horizon_gt_features", "feature_store_schema"]),
        AssetKey(["horizon_gt_features", "peopleportal_projects"]),
        AssetKey(["horizon_gt_features", "project_repositories"]),
        AssetKey(["horizon_gt_features", "gitea_pull_requests"]),
    } <= deps


def test_resources_are_built_from_settings():
    settings = PipelineSettings(
        HORIZON_GITEA_URL="https://git.example.com",
        HORIZON_GITEA_API_TOKEN="token-value",
        HORIZON_AUTHENTIK_URL="https://auth.example.com",
        HORIZON_AUTHENTIK_API_TOKEN="auth-token-value",
        HORIZON_DATABASE_URL="postgresql://u@127.0.0.1:5433/db",
        HORIZON_PEOPLEPORTAL_BASE_URL="https://pp.example.com",
        HORIZON_PEOPLEPORTAL_SERVICE_TOKEN="pp-token",
        HORIZON_SEASON_TYPE="FALL",
        HORIZON_SEASON_YEAR="2026",
    )

    resources = build_resources(settings)

    assert isinstance(resources["gitea"], GiteaClient)
    assert isinstance(resources["authentik"], AuthentikClient)
    assert isinstance(resources["workspace"], GitWorkspace)
    assert isinstance(resources["postgres"], PostgresResource)
    assert isinstance(resources["breakdown_client"], SowBreakdownClient)
    assert resources["gitea"].base_url == "https://git.example.com"
    assert resources["gitea"].api_token == "token-value"
    assert resources["authentik"].base_url == "https://auth.example.com"
    assert resources["authentik"].api_token == "auth-token-value"
    assert resources["postgres"].database_url == "postgresql://u@127.0.0.1:5433/db"
    assert resources["peopleportal"].base_url == "https://pp.example.com"
    assert resources["peopleportal"].service_token == "pp-token"
    assert (settings.season_type, settings.season_year) == ("FALL", 2026)


def test_resources_build_even_when_nothing_is_configured():
    """A missing database URL must not stop the UI from booting."""
    resources = build_resources(PipelineSettings())

    assert resources["gitea"].base_url is None
    assert resources["authentik"].base_url is None
    assert resources["authentik"].api_token is None
    assert resources["postgres"].database_url is None
