"""Reusable, network-free full database-branch Dagster runner for T2.5 checks."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
from uuid import uuid4

from dagster import AssetSelection, DagsterInstance, Definitions, asset, define_asset_job

from pipeline.assets.capture import BlameCapture
from pipeline.assets.persistence import (
    feature_store_schema,
    pipeline_run_completed,
    pipeline_run_started,
    persist_authentik_roster_snapshot,
    persist_blame_commit_summary,
    persist_blame_records,
    persist_eligible_file_ownership,
    persist_engineering_contribution,
    persist_file_ownership,
    persist_git_identity_mapping,
    persist_member_ownership,
    persist_member_pr_review_counts,
    persist_member_repository_ownership,
    persist_pr_linked_commit_messages,
    prune_blame_lines,
)
from pipeline.assets.commit_history import persist_git_commit_history
from pipeline.blame_parser import BlameRecord
from pipeline.checks import summary_matches_blame
from pipeline.identity import IdentityCluster
from pipeline.ownership import (
    calculate_eligible_file_ownership,
    calculate_engineering_contribution,
    calculate_file_ownership,
    calculate_member_ownership,
    calculate_member_repository_ownership,
)
from pipeline.pull_requests import PullRequestReviewCounts
from pipeline.resources import AuthentikRoster, AuthentikUser, Repository
from pipeline.storage import PostgresResource


def _record(org, repo):
    return BlameRecord(org, repo, "src/app.py", 1, "a" * 40, "fixture", None, 1,
        "Fixture Author", "author@example.test", 1_700_000_000, "+0000", "Fixture Author",
        "author@example.test", 1_700_000_000, "+0000", "src/app.py", None, None, False)


def _identity():
    return IdentityCluster("Fixture Author", "author@example.test", "fixture-pk", "directory_email", 1,
        ("git_blame",), 1, 0, "fixture", datetime(2026, 1, 1, tzinfo=timezone.utc))


def run_t25_fixture(database_url: str, *, corrupt_summary: bool = False):
    """Run the complete database branch of blame_ownership with synthetic inputs."""
    org, repo = f"fixture-{uuid4().hex[:8]}", "full-pipeline"
    at = datetime(2026, 11, 14, tzinfo=timezone.utc)
    record = _record(org, repo)
    identities = [_identity()]
    roster = AuthentikRoster(
        [AuthentikUser("fixture-pk", "fixture", "author@example.test", "Fixture Author", True, at)], at
    )
    log_path = Path(os.devnull)
    capture = BlameCapture(org, repo, "main", "a" * 40, at, Path("fixture.blame"), log_path, 0,
                           1, 1, 0, 0, 0, 256, ("src/app.py",), ())
    repository = Repository(org, repo, "file:///synthetic-only", "main")
    eligible_files = calculate_eligible_file_ownership([record], identities)
    engineering = calculate_engineering_contribution([record], eligible_files, identities)
    review_counts = PullRequestReviewCounts([], [], 0, 0, 0, at)
    inputs = {
        "blame_capture": capture,
        "authentik_users": roster,
        "gitea_repository": repository,
        "blame_records": [record],
        "identity_clusters": identities,
        "file_ownership": calculate_file_ownership([record]),
        "member_repository_ownership": calculate_member_repository_ownership(calculate_file_ownership([record])),
        "member_ownership": calculate_member_ownership(
            [record], calculate_file_ownership([record]),
            calculate_member_repository_ownership(calculate_file_ownership([record])),
        ),
        "eligible_file_ownership": eligible_files,
        "engineering_contribution": engineering,
        "member_pr_review_counts": review_counts,
        "pr_linked_commit_messages": [],
    }

    class TestPostgresResource(PostgresResource):
        def write_blame_commit_summary(self, run_id, rows):
            count = super().write_blame_commit_summary(run_id, rows)
            if corrupt_summary:
                with self.connect() as connection:
                    connection.execute(
                        "UPDATE horizon_gt_features.blame_commit_summary SET line_count = line_count + 1 WHERE run_id = %s",
                        (run_id,),
                    )
            return count

    # Explicit synthetic parsed output keeps this legacy T2.5 corruption harness isolated.
    def _empty_git_history():
        return []
    fake_assets = [asset(name="git_commit_history", key_prefix=["horizon_gt_features"])(_empty_git_history)]
    for name, value in inputs.items():
        def make_asset(asset_name, asset_value):
            def _asset():
                return asset_value
            return asset(name=asset_name)(_asset)
        fake_assets.append(make_asset(name, value))
    store = TestPostgresResource(database_url=database_url)
    job = define_asset_job("full_t25_fixture", selection=AssetSelection.all())
    local_defs = Definitions(
        assets=[
            *fake_assets,
            feature_store_schema,
            pipeline_run_started,
            persist_blame_records,
            persist_authentik_roster_snapshot,
            persist_git_identity_mapping,
            persist_file_ownership,
            persist_member_repository_ownership,
            persist_member_ownership,
            persist_eligible_file_ownership,
            persist_engineering_contribution,
            persist_member_pr_review_counts,
            persist_pr_linked_commit_messages,
            persist_git_commit_history,
            persist_blame_commit_summary,
            pipeline_run_completed,
            prune_blame_lines,
        ],
        asset_checks=[summary_matches_blame],
        resources={"postgres": store},
        jobs=[job],
    )
    job = local_defs.resolve_job_def("full_t25_fixture")
    result = job.execute_in_process(
        resources={"postgres": store},
        instance=DagsterInstance.ephemeral(),
        raise_on_error=False,
    )
    return result, org, repo
