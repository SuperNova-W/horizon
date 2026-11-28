"""Asset definitions, one module per layer of the graph.

Layers, not families of convenience: the source layer talks to Gitea, the
capture layer is the only one touching the network and the filesystem, and the
parse layer is pure. Keeping them in separate modules is what lets the pure one
be tested exhaustively without a repo anywhere in sight.

Dagster groups use ordered, plain-language stage names so the UI reads in the
order data moves through it: sources, capture, parse, identity, ownership
metrics, PR metrics, database, and ranking. Identity resolution has its own group because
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
    persist_project_flow_metrics,
    persist_project_review_metrics,
)
from .ranking import (
    RankingRun,
    RankingRunConfig,
    code_and_tenure_metrics,
    delivery_metrics,
    ranked_members,
    ranking_run,
    review_and_rating_metrics,
)
from .ranking_explanations import member_explanations
from .ranking_publish import publish_ranking, publish_ranking_integrity
from .ranking_scores import member_scores, member_scores_integrity
from .project_sources import (
    ProjectSourcesConfig,
    blame_run_requests,
    gitea_pull_requests,
    peopleportal_projects,
    persist_project_sources,
    project_repositories,
)
from .projects import ProjectMetricRow, project_flow_metrics, project_review_metrics
from .source import RepositoryConfig, authentik_users, gitea_repository

__all__ = [
    "BlameCapture",
    "RankingRun",
    "RankingRunConfig",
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
    "ranked_members",
    "ranking_run",
    "code_and_tenure_metrics",
    "review_and_rating_metrics",
    "delivery_metrics",
    "member_scores",
    "member_scores_integrity",
    "member_explanations",
    "publish_ranking",
    "publish_ranking_integrity",
    "ProjectMetricRow",
    "persist_project_flow_metrics",
    "project_flow_metrics",
    "persist_project_review_metrics",
    "project_review_metrics",
]
