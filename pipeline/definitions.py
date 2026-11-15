"""The Dagster entrypoint: ``dagster dev -m pipeline.definitions``."""

from __future__ import annotations

from dagster import AssetSelection, Definitions, define_asset_job, schedule, RunRequest
from zoneinfo import ZoneInfo

from .config import get_pipeline_settings
from .assets import (
    authentik_users,
    blame_capture,
    git_commit_history,
    persist_git_commit_history,
    commit_log_parses_completely,
    blame_summary_commits_in_history,
    blame_records,
    eligible_file_ownership,
    engineering_contribution,
    file_ownership,
    gitea_pull_request_commits,
    gitea_pull_request_reviews,
    gitea_repository,
    identity_clusters,
    member_ownership,
    member_pr_review_counts,
    member_repository_ownership,
    pr_linked_commit_messages,
    feature_store_schema,
    pipeline_run_completed,
    pipeline_run_started,
    persist_blame_records,
    persist_blame_commit_summary,
    prune_blame_lines,
    persist_authentik_roster_snapshot,
    persist_engineering_contribution,
    persist_eligible_file_ownership,
    persist_file_ownership,
    persist_git_identity_mapping,
    persist_member_ownership,
    persist_member_pr_review_counts,
    persist_member_repository_ownership,
    persist_pr_linked_commit_messages,
    code_and_tenure_metrics,
    code_tenure_metric_integrity,
    review_and_rating_metrics,
    review_rating_metric_integrity,
    member_scores,
    member_score_integrity,
    publish_ranking,
    ranking_publication_integrity,
    project_run,
    sow_documents,
    sow_tasks,
    sow_task_matches,
    sow_task_status,
    project_flow_metrics,
    project_flow_metric_integrity,
    gitea_pull_requests,
    peopleportal_projects,
    persist_project_sources,
    project_repositories,
    ranking_run,
    ranked_members,
    survey_responses,
    persist_survey_responses,
)
from .checks import (
    capture_is_non_empty,
    capture_accounts_for_every_tracked_file,
    git_identity_mappings_need_review,
    roster_is_non_empty,
    records_carry_every_field,
    records_parse_completely,
    pr_reviewers_resolve_or_need_review,
    project_orgs_have_repositories,
    projects_are_non_empty,
    pull_request_pages_are_complete,
    summary_matches_blame,
    project_source_freshness,
    pull_request_source_freshness,
    expected_repository_pipeline_freshness,
    survey_source_contract_freshness,
    sow_source_contract_freshness,
    sow_fetch_integrity,
    sow_task_integrity,
    sow_matches_integrity,
    sow_status_integrity,
    ranking_source_provenance,
    ranked_member_snapshot_integrity,
)
from .resources import build_resources
from .backfill import backfill_blame_commit_summary
from .sensors import horizon_run_failure_sensor, horizon_logical_failure_sensor
from .sensors import (
    weekly_repository_fanout_sensor,
    make_weekly_ranking_sensor, make_weekly_projects_sensor,
)

from .graph_layout import normalize_assets, normalize_checks

_ORIGINAL_ASSETS = [
        peopleportal_projects,
        project_repositories,
        gitea_pull_requests,
        persist_project_sources,
        gitea_repository,
        authentik_users,
        blame_capture,
        git_commit_history,
        persist_git_commit_history,
        blame_records,
        file_ownership,
        member_repository_ownership,
        member_ownership,
        identity_clusters,
        eligible_file_ownership,
        engineering_contribution,
        gitea_pull_request_reviews,
        member_pr_review_counts,
        gitea_pull_request_commits,
        pr_linked_commit_messages,
        feature_store_schema,
        pipeline_run_started,
        persist_blame_records,
        persist_blame_commit_summary,
        persist_authentik_roster_snapshot,
        persist_git_identity_mapping,
        persist_file_ownership,
        persist_member_repository_ownership,
        persist_member_ownership,
        persist_eligible_file_ownership,
        persist_engineering_contribution,
        persist_member_pr_review_counts,
        persist_pr_linked_commit_messages,
        pipeline_run_completed,
        prune_blame_lines,
        ranking_run,
        ranked_members,
        code_and_tenure_metrics,
        review_and_rating_metrics,
        member_scores,
        publish_ranking,
        sow_documents,
        project_run,
        sow_tasks,
        survey_responses,
        persist_survey_responses,
        sow_task_matches,
        sow_task_status,
        project_flow_metrics,
    ]
(
    peopleportal_projects,
    project_repositories,
    gitea_pull_requests,
    persist_project_sources,
    gitea_repository,
    authentik_users,
    blame_capture,
    git_commit_history,
    persist_git_commit_history,
    blame_records,
    file_ownership,
    member_repository_ownership,
    member_ownership,
    identity_clusters,
    eligible_file_ownership,
    engineering_contribution,
    gitea_pull_request_reviews,
    member_pr_review_counts,
    gitea_pull_request_commits,
    pr_linked_commit_messages,
    feature_store_schema,
    pipeline_run_started,
    persist_blame_records,
    persist_blame_commit_summary,
    persist_authentik_roster_snapshot,
    persist_git_identity_mapping,
    persist_file_ownership,
    persist_member_repository_ownership,
    persist_member_ownership,
    persist_eligible_file_ownership,
    persist_engineering_contribution,
    persist_member_pr_review_counts,
    persist_pr_linked_commit_messages,
    pipeline_run_completed,
    prune_blame_lines,
    ranking_run,
    ranked_members,
    code_and_tenure_metrics,
    review_and_rating_metrics,
    member_scores,
    publish_ranking,
    sow_documents,
    project_run,
    sow_tasks,
    survey_responses,
    persist_survey_responses,
    sow_task_matches,
    sow_task_status,
    project_flow_metrics,
) = normalize_assets(_ORIGINAL_ASSETS)
ALL_ASSETS = [
    peopleportal_projects,
    project_repositories,
    gitea_pull_requests,
    persist_project_sources,
    gitea_repository,
    authentik_users,
    blame_capture,
    git_commit_history,
    persist_git_commit_history,
    blame_records,
    file_ownership,
    member_repository_ownership,
    member_ownership,
    identity_clusters,
    eligible_file_ownership,
    engineering_contribution,
    gitea_pull_request_reviews,
    member_pr_review_counts,
    gitea_pull_request_commits,
    pr_linked_commit_messages,
    feature_store_schema,
    pipeline_run_started,
    persist_blame_records,
    persist_blame_commit_summary,
    persist_authentik_roster_snapshot,
    persist_git_identity_mapping,
    persist_file_ownership,
    persist_member_repository_ownership,
    persist_member_ownership,
    persist_eligible_file_ownership,
    persist_engineering_contribution,
    persist_member_pr_review_counts,
    persist_pr_linked_commit_messages,
    pipeline_run_completed,
    prune_blame_lines,
    ranking_run,
    ranked_members,
    code_and_tenure_metrics,
    review_and_rating_metrics,
    member_scores,
    publish_ranking,
    sow_documents,
    project_run,
    sow_tasks,
    survey_responses,
    persist_survey_responses,
    sow_task_matches,
    sow_task_status,
    project_flow_metrics,
]
ALL_CHECKS = normalize_checks([
        capture_is_non_empty,
        capture_accounts_for_every_tracked_file,
        roster_is_non_empty,
        records_carry_every_field,
        records_parse_completely,
        commit_log_parses_completely,
        blame_summary_commits_in_history,
        git_identity_mappings_need_review,
        pr_reviewers_resolve_or_need_review,
        projects_are_non_empty,
        project_orgs_have_repositories,
        pull_request_pages_are_complete,
        summary_matches_blame,
        project_source_freshness,
        pull_request_source_freshness,
        expected_repository_pipeline_freshness,
        survey_source_contract_freshness,
        sow_source_contract_freshness,
        sow_fetch_integrity,
        sow_task_integrity,
        sow_matches_integrity,
        sow_status_integrity,
        project_flow_metric_integrity,
        ranking_source_provenance,
        ranked_member_snapshot_integrity,
        code_tenure_metric_integrity,
    review_rating_metric_integrity,
        member_score_integrity,
        ranking_publication_integrity,
    ], _ORIGINAL_ASSETS)

PROJECT_SOURCE_ASSETS = [
    peopleportal_projects,
    project_repositories,
    gitea_pull_requests,
    persist_project_sources,
    sow_documents,
]
SURVEY_SOURCE_ASSETS = [survey_responses, persist_survey_responses]

PROJECT_CALCULATION_ASSETS = [project_run, sow_tasks, sow_task_matches, sow_task_status, project_flow_metrics]

# T1.1: season-wide project roster and PR source tables.
ingest_project_sources = define_asset_job(
    "ingest_project_sources",
    selection=AssetSelection.assets(feature_store_schema, *PROJECT_SOURCE_ASSETS),
    description="Projects, members, repositories and every PR/review/review request (T1.1).",
)

weekly_ranking = define_asset_job(
    "weekly_ranking",
    selection=AssetSelection.assets(feature_store_schema, ranking_run, ranked_members, code_and_tenure_metrics, review_and_rating_metrics, member_scores, publish_ranking),
    description="T4.1–T4.5: Open a ranking run, snapshot the roster, score available metrics and publish atomically.",
)
weekly_ranking_sensor = make_weekly_ranking_sensor(target_job=weekly_ranking)

weekly_projects = define_asset_job(
    "weekly_projects",
    selection=AssetSelection.assets(feature_store_schema, project_run, sow_tasks, sow_task_matches, sow_task_status, project_flow_metrics),
    description="T5.3–T5.5: open a project run, calculate SOW/task status and persist weekly project flow metrics.",
)
weekly_projects_sensor = make_weekly_projects_sensor(target_job=weekly_projects)

# Scheduled source graph and explicit manually reviewable shared graph.  The
# latter contains only registered implementations; project/ranking publishers
# are intentionally absent until their owning tracks land.
weekly_sources = define_asset_job(
    "weekly_sources",
    selection=AssetSelection.assets(feature_store_schema, *PROJECT_SOURCE_ASSETS, *SURVEY_SOURCE_ASSETS),
    description="T7.3: Weekly project, PR, SOW and private survey source ingestion.",
)
horizon_weekly = define_asset_job(
    "horizon_weekly",
    selection=AssetSelection.all(),
    description=("T7.3: Available source, repository and T4.1–T4.2 ranking graph for one configured org/repo; "
                 "all-club execution uses weekly_sources and repository fan-out. Project scoring and publication "
                 "remain unavailable until their owning features land."),
)
@schedule(job=weekly_sources, cron_schedule="59 23 * * 0",
          execution_timezone="America/New_York", name="weekly_sources_schedule")
def weekly_sources_schedule(context):
    """Tag source execution with its New York ISO week and configured season."""
    when = context.scheduled_execution_time.astimezone(ZoneInfo("America/New_York"))
    iso = when.isocalendar()
    season_type = (get_pipeline_settings().season_type or "FALL").upper()
    season_year = int(get_pipeline_settings().season_year or 2026)
    return RunRequest(tags={"horizon/week": f"{iso.year}-W{iso.week:02d}",
                            "horizon/season": f"{season_type}-{season_year}",
                            "horizon/phase": "sources"})

# The per-repository blame/ownership graph; blame_run_requests() targets it.
blame_ownership = define_asset_job(
    "blame_ownership",
    selection=AssetSelection.assets(*ALL_ASSETS)
    - AssetSelection.assets(*PROJECT_SOURCE_ASSETS, *SURVEY_SOURCE_ASSETS, *PROJECT_CALCULATION_ASSETS,
                            ranking_run, ranked_members, code_and_tenure_metrics, review_and_rating_metrics,
                            member_scores, publish_ranking),
    description="Blame, identity, ownership and PR metrics for one repository (config: org, repo).",
)

defs = Definitions(
jobs=[ingest_project_sources, weekly_ranking, weekly_projects, blame_ownership, backfill_blame_commit_summary, weekly_sources, horizon_weekly],
    assets=ALL_ASSETS,
    asset_checks=ALL_CHECKS,
    resources=build_resources(),
    sensors=[horizon_run_failure_sensor, horizon_logical_failure_sensor, weekly_repository_fanout_sensor, weekly_projects_sensor, weekly_ranking_sensor],
    schedules=[weekly_sources_schedule],
)
