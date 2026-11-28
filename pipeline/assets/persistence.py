"""Database persistence: one Dagster boundary for all Postgres writes.

Every computation asset returns rows in memory and remains independent of the
database. This layer creates the feature schema once, then persists each asset
output in a separately visible Dagster step so connection and SQL failures are
easy to locate and retry.
"""

from dagster import AssetExecutionContext, AssetIn, Failure, MetadataValue, asset

from ..identity import IdentityCluster
from ..ownership import (
    EligibleFileOwnership,
    EngineeringContribution,
    FileOwnership,
    MemberOwnership,
    MemberRepositoryOwnership,
)
from ..pull_requests import (
    PRLinkedCommitMessage,
    PullRequestReviewCounts,
)
from ..blame_parser import BlameRecord
from ..blame_summary import BlameCommitSummary, summarize_blame
from .capture import BlameCapture
from ..resources import AuthentikRoster, Repository
from ..storage import PostgresResource
from .projects import ProjectMetricRow
from ..projects.metrics_flow import FLOW_METRIC_KEYS
from ..projects.metrics_review import REVIEW_METRIC_KEYS

_SCHEMA_NAME = "horizon_gt_features"


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description=(
        "Creates the Horizon feature tables and indexes once before any data is "
        "written. A schema failure is isolated from source and calculation steps."
    ),
    metadata={"schema": _SCHEMA_NAME, "ddl_source": "pipeline/schema.sql"},
)
def feature_store_schema(
    context: AssetExecutionContext,
    postgres: PostgresResource,
) -> str:
    postgres.ensure_schema()
    context.add_output_metadata({"schema": MetadataValue.text(_SCHEMA_NAME)})
    return _SCHEMA_NAME


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description=(
        "Opens a run manifest with the exact repository commit, capture totals, "
        "and roster source timestamp. A run remains non-consumable until the "
        "completion asset marks every write successful."
    ),
    metadata={"table": f"{_SCHEMA_NAME}.pipeline_runs"},
)
def pipeline_run_started(
    context: AssetExecutionContext,
    feature_store_schema: str,
    blame_capture: BlameCapture,
    authentik_users: AuthentikRoster,
    postgres: PostgresResource,
) -> str:
    _check_schema(feature_store_schema)
    run_id = context.run.run_id
    postgres.start_pipeline_run(run_id, blame_capture, authentik_users)
    context.add_output_metadata(
        {
            "table": MetadataValue.text(f"{_SCHEMA_NAME}.pipeline_runs"),
            "run_id": MetadataValue.text(run_id),
            "source_commit_sha": MetadataValue.text(blame_capture.source_commit_sha),
            "source_retrieved_at": MetadataValue.text(
                blame_capture.retrieved_at.isoformat()
            ),
            "roster_retrieved_at": MetadataValue.text(
                authentik_users.retrieved_at.isoformat()
            ),
            "status": MetadataValue.text("incomplete"),
        }
    )
    return run_id


def _check_schema(schema_name: str) -> None:
    if schema_name != _SCHEMA_NAME:
        raise Failure(
            description=(
                f"Expected the {_SCHEMA_NAME} schema setup step before persistence; "
                f"received {schema_name!r}."
            )
        )


def _check_run(context: AssetExecutionContext, run_id: str) -> None:
    if run_id != context.run.run_id:
        raise Failure(
            description=(
                f"Persistence run ID {run_id!r} does not match Dagster run "
                f"{context.run.run_id!r}."
            )
        )


def _finish(
    context: AssetExecutionContext,
    table: str,
    rows: int,
    *,
    metadata: dict[str, MetadataValue] | None = None,
    persisted_rows: bool = True,
) -> int:
    output_metadata = {"table": MetadataValue.text(f"{_SCHEMA_NAME}.{table}")}
    if persisted_rows:
        output_metadata["persisted_rows"] = MetadataValue.int(rows)
    if metadata:
        output_metadata.update(metadata)
    context.add_output_metadata(output_metadata)
    return rows


def _summary_count_metadata(rows: list[BlameCommitSummary]) -> dict[str, int]:
    unresolved = [row for row in rows if row.authentik_user_pk is None]
    return {
        "summary_rows": len(rows),
        "summarized_lines": sum(row.line_count for row in rows),
        "unresolved_identity_rows": len(unresolved),
        "unresolved_identity_lines": sum(row.line_count for row in unresolved),
    }


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores the complete Authentik roster snapshot used by this run.",
    metadata={"table": f"{_SCHEMA_NAME}.member_roster_snapshot"},
)
def persist_authentik_roster_snapshot(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    authentik_users: AuthentikRoster,
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_authentik_roster_snapshot(context.run.run_id, authentik_users)
    return _finish(context, "member_roster_snapshot", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description=(
        "Bulk-loads one row per parsed blamed source line with its resolved "
        "Authentik PK or explicit unmatched/ambiguous status."
    ),
    metadata={"table": f"{_SCHEMA_NAME}.blame_records", "write_method": "Postgres COPY"},
)
def persist_blame_records(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    blame_records: list[BlameRecord],
    identity_clusters: list[IdentityCluster],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_blame_records(
        pipeline_run_started,
        blame_records,
        identity_clusters,
    )
    return _finish(context, "blame_records", rows)


@asset(
    group_name="07_database", kinds={"postgres"},
    owners=["yash.ponnaganti@gmail.com"], tags={"spec": "T2.5"},
    description="Persists per-file, per-commit surviving-line summaries for T2.5.",
    metadata={"table": f"{_SCHEMA_NAME}.blame_commit_summary", "schema": _SCHEMA_NAME, "spec": "T2.5", "grain": "one row per run, repository, file and commit", "run_column": "run_id", "null_semantics": "authentik_user_pk is NULL for ambiguous or unmatched identities"},
)
def persist_blame_commit_summary(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    blame_records: list[BlameRecord],
    identity_clusters: list[IdentityCluster],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = summarize_blame(blame_records, identity_clusters)
    persisted = postgres.write_blame_commit_summary(pipeline_run_started, rows)
    counts = _summary_count_metadata(rows)
    counts["summary_rows"] = persisted
    return _finish(
        context,
        "blame_commit_summary",
        persisted,
        metadata={
            "run_id": MetadataValue.text(pipeline_run_started),
            **{key: MetadataValue.int(value) for key, value in counts.items()},
        },
    )


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores exact Git author email to Authentik PK resolutions and review cases.",
    metadata={"table": f"{_SCHEMA_NAME}.git_identity_mapping"},
)
def persist_git_identity_mapping(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    identity_clusters: list[IdentityCluster],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_identity_clusters(context.run.run_id, identity_clusters)
    return _finish(context, "git_identity_mapping", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores file-level surviving-line ownership metrics.",
    metadata={"table": f"{_SCHEMA_NAME}.file_ownership"},
)
def persist_file_ownership(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    file_ownership: list[FileOwnership],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_file_ownership(context.run.run_id, file_ownership)
    return _finish(context, "file_ownership", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores repository-level surviving-line ownership metrics.",
    metadata={"table": f"{_SCHEMA_NAME}.member_repository_ownership"},
)
def persist_member_repository_ownership(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    member_repository_ownership: list[MemberRepositoryOwnership],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_member_repository_ownership(
        context.run.run_id,
        member_repository_ownership,
    )
    return _finish(context, "member_repository_ownership", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores cross-repository ownership totals for the run.",
    metadata={"table": f"{_SCHEMA_NAME}.member_ownership"},
)
def persist_member_ownership(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    member_ownership: list[MemberOwnership],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_member_ownership(context.run.run_id, member_ownership)
    return _finish(context, "member_ownership", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores eligible-code file ownership and member identity audit rows.",
    metadata={"table": f"{_SCHEMA_NAME}.eligible_file_ownership"},
)
def persist_eligible_file_ownership(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    eligible_file_ownership: list[EligibleFileOwnership],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_eligible_file_ownership(
        context.run.run_id,
        eligible_file_ownership,
    )
    return _finish(context, "eligible_file_ownership", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores repository-scoped engineering contribution inputs for scoring.",
    metadata={"table": f"{_SCHEMA_NAME}.engineering_contribution"},
)
def persist_engineering_contribution(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    engineering_contribution: list[EngineeringContribution],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_engineering_contribution(
        context.run.run_id,
        engineering_contribution,
    )
    return _finish(context, "engineering_contribution", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores a per-run review-count snapshot keyed by Authentik PK.",
    metadata={"table": f"{_SCHEMA_NAME}.member_pr_review_counts"},
)
def persist_member_pr_review_counts(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    member_pr_review_counts: PullRequestReviewCounts,
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_member_pr_review_counts(
        context.run.run_id,
        member_pr_review_counts.rows,
    )
    return _finish(context, "member_pr_review_counts", rows)


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores PR-linked commit messages with run provenance.",
    metadata={"table": f"{_SCHEMA_NAME}.pr_linked_commit_messages"},
)
def persist_pr_linked_commit_messages(
    context: AssetExecutionContext,
    feature_store_schema: str,
    pipeline_run_started: str,
    gitea_repository: Repository,
    pr_linked_commit_messages: list[PRLinkedCommitMessage],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    _check_run(context, pipeline_run_started)
    rows = postgres.write_pr_linked_commit_messages(
        context.run.run_id,
        gitea_repository.org,
        gitea_repository.name,
        pr_linked_commit_messages,
    )
    return _finish(context, "pr_linked_commit_messages", rows)


@asset(
    ins={"persist_blame_commit_summary": AssetIn("persist_blame_commit_summary"),
         "persist_git_commit_history": AssetIn("persist_git_commit_history")},
    group_name="07_database",
    kinds={"postgres"},
    description=(
        "Marks the manifest complete only after every source, feature, and "
        "persistence asset has succeeded. Consumers can safely filter complete runs."
    ),
    metadata={"table": f"{_SCHEMA_NAME}.pipeline_runs"},
)
def pipeline_run_completed(
    context: AssetExecutionContext,
    pipeline_run_started: str,
    persist_blame_records: int,
    persist_blame_commit_summary: int,
    persist_authentik_roster_snapshot: int,
    persist_git_identity_mapping: int,
    persist_file_ownership: int,
    persist_member_repository_ownership: int,
    persist_member_ownership: int,
    persist_eligible_file_ownership: int,
    persist_engineering_contribution: int,
    persist_member_pr_review_counts: int,
    persist_pr_linked_commit_messages: int,
    persist_git_commit_history: dict[str, int],
    postgres: PostgresResource,
) -> str:
    counts = {
        "blame_records": persist_blame_records,
        "blame_commit_summary": persist_blame_commit_summary,
        "member_roster_snapshot": persist_authentik_roster_snapshot,
        "git_identity_mapping": persist_git_identity_mapping,
        "file_ownership": persist_file_ownership,
        "member_repository_ownership": persist_member_repository_ownership,
        "member_ownership": persist_member_ownership,
        "eligible_file_ownership": persist_eligible_file_ownership,
        "engineering_contribution": persist_engineering_contribution,
        "member_pr_review_counts": persist_member_pr_review_counts,
        "pr_linked_commit_messages": persist_pr_linked_commit_messages,
        "git_commits": persist_git_commit_history["git_commits"],
        "git_commit_coauthors": persist_git_commit_history["git_commit_coauthors"],
    }
    postgres.complete_pipeline_run(pipeline_run_started, counts)
    context.add_output_metadata(
        {
            "table": MetadataValue.text(f"{_SCHEMA_NAME}.pipeline_runs"),
            "run_id": MetadataValue.text(pipeline_run_started),
            "status": MetadataValue.text("complete"),
            "persisted_counts": MetadataValue.json(counts),
        }
    )
    return pipeline_run_started


@asset(
    group_name="07_database", kinds={"postgres"},
    owners=["yash.ponnaganti@gmail.com"], tags={"spec": "T2.5"},
    description="Prunes only older, complete, summarized blame line snapshots after manifest completion (T2.5).",
    metadata={"table": f"{_SCHEMA_NAME}.blame_records", "schema": _SCHEMA_NAME, "spec": "T2.5", "retention_setting": "HORIZON_BLAME_LINE_RETENTION_RUNS", "run_column": "run_id", "null_semantics": "only complete runs with a nonempty summary are pruning candidates"},
)
def prune_blame_lines(
    context: AssetExecutionContext,
    pipeline_run_completed: str,
    postgres: PostgresResource,
) -> int:
    deleted = postgres.prune_blame_lines(pipeline_run_completed, postgres.blame_line_retention_runs)
    context.log.info("Pruned %d old blame line rows", deleted)
    return _finish(
        context,
        "blame_records",
        deleted,
        metadata={
            "run_id": MetadataValue.text(pipeline_run_completed),
            "deleted_rows": MetadataValue.int(deleted),
        },
        persisted_rows=False,
    )


__all__ = [
    "feature_store_schema",
    "pipeline_run_started",
    "pipeline_run_completed",
    "persist_blame_records",
    "persist_blame_commit_summary",
    "prune_blame_lines",
    "persist_authentik_roster_snapshot",
    "persist_engineering_contribution",
    "persist_eligible_file_ownership",
    "persist_file_ownership",
    "persist_git_identity_mapping",
    "persist_member_ownership",
    "persist_member_pr_review_counts",
    "persist_member_repository_ownership",
    "persist_pr_linked_commit_messages",
]


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores T5.5 weekly flow metrics with the Dagster run id.",
    metadata={"table": "horizon_projects.project_metrics"},
)
def persist_project_flow_metrics(
    context: AssetExecutionContext,
    feature_store_schema: str,
    project_flow_metrics: list[ProjectMetricRow],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    rows = postgres.write_project_metrics(
        context.run.run_id, project_flow_metrics, FLOW_METRIC_KEYS
    )
    context.add_output_metadata({"rows": MetadataValue.int(rows)})
    return rows


@asset(
    group_name="07_database",
    kinds={"postgres"},
    description="Stores T5.6 weekly review-quality metrics with the Dagster run id.",
    metadata={"table": "horizon_projects.project_metrics"},
)
def persist_project_review_metrics(
    context: AssetExecutionContext,
    feature_store_schema: str,
    project_review_metrics: list[ProjectMetricRow],
    postgres: PostgresResource,
) -> int:
    _check_schema(feature_store_schema)
    rows = postgres.write_project_metrics(
        context.run.run_id, project_review_metrics, REVIEW_METRIC_KEYS
    )
    context.add_output_metadata({"rows": MetadataValue.int(rows)})
    return rows
