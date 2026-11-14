"""Execute the implemented shared weekly graph with synthetic APIs and local Git/PG only."""
from __future__ import annotations

import ipaddress
import os
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from dagster import DagsterInstance
from psycopg import connect

from pipeline.definitions import defs
from pipeline.project_sources import (
    ProjectSources, parse_project_sources, GiteaPRReviewRequestRow,
    GiteaPRReviewRow, GiteaPullRequestRow,
)
from pipeline.resources import (
    AuthentikRoster, AuthentikUser, PullRequestReviewSnapshot, Repository,
    OrgRepository, RepositoryPullRequests, PostgresResource, PullRequestCommit,
)

NOW = datetime.now(timezone.utc)


class FakePeoplePortal:
    def get_projects(self, season_type, season_year) -> ProjectSources:
        if (season_type, season_year) != ("FALL", 2026):
            raise ValueError("fixture supports FALL 2026")
        return parse_project_sources({
            "seasonType": "FALL", "seasonYear": 2026, "generatedAt": NOW.isoformat(),
            "roleMappingVersion": "fixture-v1", "projects": [{
                "projectPk": "fixture-weekly", "name": "fixture-weekly", "friendlyName": "Fixture",
                "teamStartDate": None, "teamEndDate": None, "archived": False,
                "members": [{"userPk": "fixture-user", "username": "alice",
                    "email": "alice@example.test", "name": "Fixture Alice", "roles": ["engineer"],
                    "roleTitles": {"fixture-weekly": "Engineer"}, "tenureSemesters": 1}],
            }],
        }, "FALL", 2026, NOW)


class FakeAuthentik:
    def get_peopleportal_roster(self):
        return AuthentikRoster([AuthentikUser("fixture-user", "alice", "alice@example.test",
                                              "Fixture Alice", True, NOW)], NOW)


class FakeGitea:
    def __init__(self, git_url):
        self.git_url = git_url

    def get_repository(self, org, name):
        return Repository(org, name, self.git_url, "main", False)

    def list_org_repositories(self, org):
        return [OrgRepository(org, "demo", "main", False, False)]

    def get_repository_pull_requests(self, org, name):
        return RepositoryPullRequests([], [], [], 0)

    def get_pull_request_reviews(self, repository):
        return PullRequestReviewSnapshot(repository.org, repository.name, 0, [], NOW)

    def get_pull_request_commits(self, repository):
        return []


def main() -> int:
    database_url = os.environ.get("HORIZON_TEST_DATABASE_URL", "")
    hostname = urlparse(database_url).hostname or ""
    try:
        local = ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        local = hostname == "localhost"
    if not database_url or not local:
        raise SystemExit("Set HORIZON_TEST_DATABASE_URL to loopback-only throwaway Postgres.")

    with tempfile.TemporaryDirectory(prefix="horizon-weekly-fixture-") as temp:
        repo_path = Path(temp) / "repo"
        repo_path.mkdir()
        subprocess.run(["git", "init", "-b", "main", str(repo_path)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.name", "Fixture Alice"], check=True)
        subprocess.run(["git", "-C", str(repo_path), "config", "user.email", "alice@example.test"], check=True)
        (repo_path / "app.py").write_text("def fixture():\n    return 'weekly'\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_path), "add", "app.py"], check=True)
        subprocess.run(["git", "-C", str(repo_path), "commit", "-m", "fixture source"], check=True,
                       capture_output=True)

        job = defs.resolve_job_def("horizon_weekly")
        result = job.execute_in_process(
            run_config={"ops": {
                "horizon_gt_features__peopleportal_projects": {"config": {"season_type": "FALL", "season_year": 2026}},
                "gitea_repository": {"config": {"org": "fixture-weekly", "repo": "demo"}},
            }},
            resources={"peopleportal": FakePeoplePortal(), "authentik": FakeAuthentik(),
                       "gitea": FakeGitea(str(repo_path)), "postgres": PostgresResource(database_url=database_url)},
            instance=DagsterInstance.get(), raise_on_error=True,
        )
        print(f"horizon_weekly_run_id={result.run_id}")
        with connect(database_url) as connection:
            source = connection.execute("SELECT status,persisted_counts FROM horizon_gt_features.project_source_runs WHERE dagster_run_id=%s", (result.run_id,)).fetchone()
            pipeline = connection.execute("SELECT status,organization,repository FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (result.run_id,)).fetchone()
            print(f"source_manifest={source}")
            print(f"repository_manifest={pipeline}")
        checks = {event.asset_check_evaluation_data.check_name: event.asset_check_evaluation_data.passed
                  for event in result.all_events if event.event_type_value == "ASSET_CHECK_EVALUATION"}
        materialized = {event.asset_key.to_user_string() for event in result.all_events
                        if event.event_type_value == "ASSET_MATERIALIZATION"}
        expected_assets = {key.to_user_string() for key in defs.resolve_all_asset_keys()}
        if materialized != expected_assets:
            raise SystemExit(f"Actual asset materialization mismatch: {len(materialized)}/{len(expected_assets)}")
        required_source_checks = {
            "projects_are_non_empty", "project_orgs_have_repositories",
            "pull_request_pages_are_complete", "project_source_freshness",
            "pull_request_source_freshness", "capture_is_non_empty",
            "capture_accounts_for_every_tracked_file", "records_carry_every_field",
            "records_parse_completely", "commit_log_parses_completely",
            "blame_summary_commits_in_history", "summary_matches_blame",
            "expected_repository_pipeline_freshness",
        }
        failed_required = {name: checks.get(name) for name in required_source_checks
                           if checks.get(name) is not True}
        if failed_required:
            raise SystemExit(f"Required source/repository checks did not pass: {failed_required}")
        print(f"source_checks={{{', '.join(f'{name}={value}' for name, value in sorted(checks.items()))}}}")
        print(f"actual_asset_materializations={len(materialized)}/{len(expected_assets)}")
        print("downstream_limitations=project and ranking publishers are intentionally unavailable; false source contract checks are reported above")
        if source is None or source[0] != "complete" or pipeline != ("complete", "fixture-weekly", "demo"):
            raise SystemExit("The actual shared graph did not persist complete source/repository manifests.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
