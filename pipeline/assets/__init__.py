"""Asset definitions, one module per layer of the graph.

Layers, not families of convenience: the source layer talks to Gitea, the
capture layer is the only one touching the network and the filesystem, and the
parse layer is pure. Keeping them in separate modules is what lets the pure one
be tested exhaustively without a repo anywhere in sight.

Dagster groups use ordered, plain-language stage names so the UI reads in the
order data moves through it: sources, capture, parse, identity, ownership
metrics, PR metrics, and database. Identity resolution has its own group because
it joins blame records and PR commits to the member roster. Ownership and PR
metrics stay separate because they are distinct branches with different inputs.
"""

from .capture import BlameCapture, blame_capture
from .commit_history import (
    blame_summary_commits_in_history, commit_log_parses_completely,
    git_commit_history, persist_git_commit_history,
)
from .features import (
    eligible_file_ownership,
    engineering_contribution,
    file_ownership,
    member_ownership,
    member_repository_ownership,
)
from .identity import identity_clusters
from .parse import blame_records
from .pull_requests import (
    gitea_pull_request_commits,
    gitea_pull_request_reviews,
    member_pr_review_counts,
    pr_linked_commit_messages,
)
from .persistence import (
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
)
from .ranking_metrics import code_and_tenure_metrics, code_tenure_metric_integrity
from .ranking_delivery import delivery_metrics, delivery_metric_integrity
from .ranking_review_metrics import review_and_rating_metrics, review_rating_metric_integrity
from .ranking_scores import (
    member_score_integrity,
    member_scores,
    publish_ranking,
    ranking_publication_integrity,
)
from .ranking_explanations import member_explanation_integrity, member_explanations
from .project_sources import (
    ProjectSourcesConfig,
    blame_run_requests,
    gitea_pull_requests,
    peopleportal_projects,
    persist_project_sources,
    project_repositories,
)
from .source import RepositoryConfig, authentik_users, gitea_repository
from .ranking import RankingRun, RankingRunConfig, ranked_members, ranking_run
from ..projects.assets import (ProjectRun, ProjectRunConfig, SowRunConfig, project_run,
                               sow_documents, sow_tasks, sow_task_matches, sow_task_status)
from ..projects.metrics_flow_asset import project_flow_metrics, project_flow_metric_integrity
from ..projects.metrics_review_asset import project_review_metrics, project_review_metric_integrity
from ..projects.metrics_ownership_asset import project_ownership_metrics, project_ownership_metric_integrity
from ..projects.sow_findings_asset import sow_findings, sow_findings_integrity
from ..projects.project_risk_asset import project_risk_flags, project_risk_flags_integrity
from ..projects.project_health_asset import project_health, project_health_integrity
from ..projects.publish_projects_asset import publish_projects, project_publication_integrity
from .survey import persist_survey_responses, survey_responses

__all__ = [
    "BlameCapture",
    "ProjectSourcesConfig",
    "blame_run_requests",
    "gitea_pull_requests",
    "peopleportal_projects",
    "persist_project_sources",
    "project_repositories",
    "RepositoryConfig",
    "authentik_users",
    "blame_capture",
    "git_commit_history",
    "persist_git_commit_history",
    "commit_log_parses_completely",
    "blame_summary_commits_in_history",
    "blame_records",
    "eligible_file_ownership",
    "engineering_contribution",
    "feature_store_schema",
    "code_and_tenure_metrics",
    "delivery_metrics",
    "delivery_metric_integrity",
    "code_tenure_metric_integrity",
    "review_and_rating_metrics",
    "review_rating_metric_integrity",
    "member_scores",
    "member_explanations",
    "member_explanation_integrity",
    "member_score_integrity",
    "publish_ranking",
    "ranking_publication_integrity",
    "pipeline_run_completed",
    "pipeline_run_started",
    "persist_blame_records",
    "persist_blame_commit_summary",
    "prune_blame_lines",
    "file_ownership",
    "gitea_pull_request_commits",
    "gitea_pull_request_reviews",
    "gitea_repository",
    "identity_clusters",
    "member_ownership",
    "member_pr_review_counts",
    "member_repository_ownership",
    "persist_authentik_roster_snapshot",
    "persist_engineering_contribution",
    "persist_eligible_file_ownership",
    "persist_file_ownership",
    "persist_git_identity_mapping",
    "persist_member_ownership",
    "persist_member_pr_review_counts",
    "persist_member_repository_ownership",
    "persist_pr_linked_commit_messages",
    "pr_linked_commit_messages",
    "RankingRun",
    "RankingRunConfig",
    "ranking_run",
    "ranked_members",
    "ProjectRun",
    "ProjectRunConfig",
    "SowRunConfig",
    "project_run",
    "sow_documents",
    "sow_tasks",
    "survey_responses",
    "persist_survey_responses",
    "sow_task_matches",
    "sow_task_status",
    "project_flow_metrics",
    "project_flow_metric_integrity",
    "project_review_metrics",
    "project_review_metric_integrity",
    "project_ownership_metrics",
    "project_ownership_metric_integrity",
    "project_risk_flags",
    "project_risk_flags_integrity",
    "project_health",
    "project_health_integrity",
    "publish_projects",
    "project_publication_integrity",
    "sow_findings",
    "sow_findings_integrity",
]
