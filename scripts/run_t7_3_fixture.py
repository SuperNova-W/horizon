"""Execute the implemented shared weekly graph with synthetic APIs and local Git/PG only."""
from __future__ import annotations

import ipaddress
import os
import subprocess
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlparse
from psycopg.conninfo import conninfo_to_dict

from dagster import DagsterInstance
from psycopg import connect
from psycopg.types.json import Jsonb

from pipeline.definitions import defs
from pipeline.project_sources import (
    ProjectSources, parse_project_sources, GiteaPRReviewRequestRow,
    GiteaPRReviewRow, GiteaPullRequestRow,
)
from pipeline.resources import (
    AuthentikRoster, AuthentikUser, PullRequestReviewSnapshot, Repository,
    OrgRepository, RepositoryPullRequests, PostgresResource, PullRequestCommit,
    GitWorkspace,
)
from pipeline.ranking.store import assert_run_writable

NOW = datetime.now(timezone.utc)
_LOCAL_ACTOR_DATABASES = {
    ("55473", "horizon_t34_feature"), ("55474", "horizon_t34_boss"),
    ("55475", "horizon_t34_master"), ("55476", "horizon_t34_feature_fixture"),
    ("55477", "horizon_t34_boss_fixture"), ("55478", "horizon_t34_master_fixture"),
}


def _validate_fixture_database(value: str) -> None:
    parsed = urlparse(value)
    try:
        parameters = conninfo_to_dict(value)
        host = parameters.get("host", "")
        local = host == "localhost" or ipaddress.ip_address(host).is_loopback
    except (ValueError, TypeError):
        raise SystemExit("T7.3 fixture requires one exact registered local Postgres actor pair.") from None
    if (parsed.scheme not in {"postgres", "postgresql"} or parsed.query or parsed.fragment
            or set(parameters) - {"host", "port", "dbname", "user", "password"}
            or not local or (parameters.get("port"), parameters.get("dbname")) not in _LOCAL_ACTOR_DATABASES):
        raise SystemExit("T7.3 fixture requires one exact registered local Postgres actor pair.")


class LaterDateTime(datetime):
    """Clock moved forward for a same-Dagster-ID retry without waiting a day."""

    @classmethod
    def now(cls, tz=None):
        value = cls.value
        return value if tz is None else value.astimezone(tz)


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

    def get_survey_responses(self, season_type, season_year):
        if (season_type, season_year) != ("FALL", 2026):
            raise ValueError("fixture supports FALL 2026")
        return {"surveyVersion": "fixture-v1", "rounds": [], "responses": []}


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
    _validate_fixture_database(database_url)

    disposable_postgres = PostgresResource(database_url=database_url)
    disposable_postgres.ensure_schema()
    disposable_postgres.ensure_schema()

    with connect(database_url) as connection:
        connection.execute(
            """INSERT INTO horizon_api.publications
               (domain,season_type,season_year,run_id,as_of,published_at)
               VALUES ('projects','FALL',2026,'project-run-before',%s,%s)""",
            (NOW, NOW),
        )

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
                "horizon_gt_features__survey_responses": {"config": {"season_type": "FALL", "season_year": 2026}},
                "gitea_repository": {"config": {"org": "fixture-weekly", "repo": "demo"}},
                "horizon_ranking__ranking_run": {"config": {
                    "season_type": "FALL", "season_year": 2026,
                    "rubric_version": "v1",
                }},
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
            "ranking_source_provenance", "ranked_member_snapshot_integrity",
        }
        failed_required = {name: checks.get(name) for name in required_source_checks
                           if checks.get(name) is not True}
        if failed_required:
            raise SystemExit(f"Required source/repository checks did not pass: {failed_required}")
        print(f"source_checks={{{', '.join(f'{name}={value}' for name, value in sorted(checks.items()))}}}")
        print(f"actual_asset_materializations={len(materialized)}/{len(expected_assets)}")
        with connect(database_url) as connection:
            run_row = connection.execute(
                "SELECT ranking_run_id::text,status,source_runs,selection_evidence,snapshot_complete,as_of,project_run_id,is_final FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s",
                (result.run_id,),
            ).fetchone()
            snapshot = connection.execute(
                "SELECT authentik_user_pk,project_pk,role,comparison_group,window_end,display_name FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s ORDER BY project_pk,authentik_user_pk",
                (run_row[0],),
            ).fetchall() if run_row else []
            print(f"ranking_run={run_row}")
            print(f"ranked_member_rows={snapshot}")
        if source is None or source[0] != "complete" or pipeline != ("complete", "fixture-weekly", "demo"):
            raise SystemExit("The actual shared graph did not persist complete source/repository manifests.")
        if not run_row or run_row[1] != "running" or run_row[2] != {"fixture-weekly/demo": result.run_id}:
            raise SystemExit("Ranking provenance did not select the real complete fixture repository run.")
        initial_as_of = run_row[5]
        if not run_row[4] or run_row[6] != "project-run-before" or run_row[7]:
            raise SystemExit(f"Ranking run did not retain its persisted config and project pointer: {run_row}")
        if len(snapshot) != 1 or snapshot[0][0:4] != (
            "fixture-user", "fixture-weekly", "engineer", "project:fixture-weekly:engineer"
        ):
            raise SystemExit("Ranking member snapshot did not match the real fixture roster.")

        retry_job = defs.resolve_job_def("weekly_ranking")

        def replay(config, *, run_id):
            run = retry_job.execute_in_process(
                run_config={"ops": {"horizon_ranking__ranking_run": {"config": config}}},
                resources={"postgres": PostgresResource(database_url=database_url)},
                instance=DagsterInstance.ephemeral(), run_id=run_id, raise_on_error=False,
            )
            return run

        # A later complete repo manifest and a moved projects pointer must not
        # replace provenance pinned by the original as_of on a same-ID retry.
        later_pipeline = defs.resolve_job_def("blame_ownership").execute_in_process(
            run_config={"ops": {"gitea_repository": {"config": {
                "org": "fixture-weekly", "repo": "demo",
            }}}},
            resources={
                "authentik": FakeAuthentik(),
                "gitea": FakeGitea(str(repo_path)),
                "workspace": GitWorkspace(root=str(Path(temp) / "workspace")),
                "postgres": PostgresResource(database_url=database_url),
            },
            instance=DagsterInstance.ephemeral(), raise_on_error=True,
        )
        with connect(database_url) as connection:
            later_repo_run = connection.execute(
                "SELECT status,completed_at FROM horizon_gt_features.pipeline_runs WHERE run_id=%s",
                (later_pipeline.run_id,),
            ).fetchone()
            if not later_repo_run or later_repo_run[0] != "complete" or later_repo_run[1] <= initial_as_of:
                raise SystemExit(f"The subsequent real repository run did not advance source lineage: {later_repo_run}")
            connection.execute(
                """UPDATE horizon_api.publications SET run_id='project-run-after',
                   as_of=%s,published_at=%s WHERE domain='projects' AND season_type='FALL' AND season_year=2026""",
                (later_repo_run[1], later_repo_run[1]),
            )
        print(f"later_repository_run_id={later_pipeline.run_id} completed_at={later_repo_run[1]}")
        LaterDateTime.value = later_repo_run[1] + timedelta(days=2)
        with patch("pipeline.assets.ranking.datetime", LaterDateTime):
            retry_result = replay({"season_type": "FALL", "season_year": 2026}, run_id=result.run_id)
        if not retry_result.success:
            raise SystemExit("Default-as_of same-ID retry should reuse stored provenance and snapshot.")
        replayed = retry_result.output_for_node("horizon_ranking__ranking_run")
        with connect(database_url) as connection:
            retry_row = connection.execute(
                "SELECT ranking_run_id::text,status,as_of,source_runs,project_run_id,selection_evidence,snapshot_complete FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s",
                (result.run_id,),
            ).fetchone()
            retry_snapshot = connection.execute(
                "SELECT authentik_user_pk,project_pk,role,comparison_group,window_end,display_name FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s ORDER BY project_pk,authentik_user_pk",
                (run_row[0],),
            ).fetchall()
        if (replayed.as_of != initial_as_of or replayed.source_runs != run_row[2]
                or replayed.project_run_id != "project-run-before"
                or retry_row[2] != initial_as_of or retry_row[3] != run_row[2]
                or retry_row[4] != "project-run-before" or retry_snapshot != snapshot):
            raise SystemExit(f"Same-ID retry changed pinned provenance or snapshot: {retry_row}")
        if replayed.as_of != retry_row[2] or replayed.source_runs != retry_row[3]:
            raise SystemExit("Retry output metadata differs from the database provenance.")
        print(f"same_id_retry_run_id={result.run_id} persisted={retry_row[:5]} snapshot_unchanged=true")

        # Incompatible explicit season, year, as_of or rubric inputs reject
        # before any rubric or run row mutation.
        mismatch_configs = [
            {"season_type": "SPRING", "season_year": 2026},
            {"season_type": "FALL", "season_year": 2027},
            {"season_type": "FALL", "season_year": 2026,
             "as_of": (initial_as_of + timedelta(minutes=2)).isoformat()},
            {"season_type": "FALL", "season_year": 2026, "rubric_version": "v99"},
        ]
        for bad_config in mismatch_configs:
            before = retry_row
            bad = replay(bad_config, run_id=result.run_id)
            if bad.success:
                raise SystemExit(f"Incompatible config unexpectedly succeeded: {bad_config}")
            with connect(database_url) as connection:
                after = connection.execute(
                    "SELECT ranking_run_id::text,status,as_of,source_runs,project_run_id,selection_evidence,snapshot_complete FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s",
                    (result.run_id,),
                ).fetchone()
            if after != before:
                raise SystemExit(f"Rejected explicit config mutated the run: {bad_config}")
        print("explicit_mismatch_cases=4 rejected_without_mutation")

        # A terminal run is read-only. Corrupt each snapshot deliberately, retry,
        # and prove the check reports it while the asset leaves the corruption intact.
        for terminal_status, final_flag, marker in (
            ("scored", False, "keep-scored"),
            ("published", False, "keep-published"),
            ("published", True, "keep-final"),
        ):
            with connect(database_url) as connection:
                connection.execute(
                    "UPDATE horizon_ranking.ranking_runs SET status=%s,is_final=%s WHERE ranking_run_id=%s",
                    (terminal_status, final_flag, run_row[0]),
                )
                connection.execute(
                    "UPDATE horizon_ranking.ranked_members SET display_name=%s WHERE ranking_run_id=%s",
                    (marker, run_row[0]),
                )
                try:
                    assert_run_writable(connection, run_row[0])
                except RuntimeError:
                    pass
                else:
                    raise SystemExit(f"Writer guard accepted {terminal_status}/final={final_flag}.")
            terminal = replay({"season_type": "FALL", "season_year": 2026}, run_id=result.run_id)
            if not terminal.success:
                raise SystemExit(f"Terminal retry should complete as a read-only replay: {terminal.run_id}")
            check_passed = next(
                event.asset_check_evaluation_data.passed for event in terminal.all_events
                if event.event_type_value == "ASSET_CHECK_EVALUATION"
                and event.asset_check_evaluation_data.check_name == "ranked_member_snapshot_integrity"
            )
            if check_passed:
                raise SystemExit("Snapshot corruption did not fail the registered integrity check.")
            with connect(database_url) as connection:
                kept = connection.execute(
                    "SELECT display_name FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",
                    (run_row[0],),
                ).fetchone()[0]
                terminal_provenance = connection.execute(
                    "SELECT as_of,source_runs,project_run_id,selection_evidence,snapshot_complete,is_final FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",
                    (run_row[0],),
                ).fetchone()
            if kept != marker or terminal_provenance != (
                initial_as_of, run_row[2], "project-run-before", run_row[3], True, final_flag,
            ):
                raise SystemExit(
                    f"Terminal retry rewrote its immutable snapshot/provenance: {kept!r} {terminal_provenance}"
                )
            print(f"terminal_retry={terminal_status}/final={final_flag} run_id={terminal.run_id} snapshot_marker={kept}")

        # Failed rows are terminal after source recovery; use a new Dagster run
        # ID to recover instead of rewriting the failed run's provenance.
        stale_as_of = datetime.now(timezone.utc) + timedelta(days=1)
        with connect(database_url) as connection:
            connection.execute(
                """INSERT INTO horizon_gt_features.project_repositories
                   (project_pk,organization,repository,default_branch,retrieved_at)
                   VALUES ('fixture-weekly','fixture-weekly','stale-demo','main',%s)""",
                (NOW,),
            )
        stale_result = replay(
            {"season_type": "FALL", "season_year": 2026, "as_of": stale_as_of.isoformat()},
            run_id=None,
        )
        if stale_result.success:
            raise SystemExit("Ranking asset unexpectedly accepted a repository with no completion manifest.")
        with connect(database_url) as connection:
            stale_row = connection.execute(
                "SELECT ranking_run_id::text,status,failure_reason,source_runs FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s",
                (stale_result.run_id,),
            ).fetchone()
        if not stale_row or stale_row[1] != "failed" or "fixture-weekly/stale-demo" not in stale_row[2]:
            raise SystemExit(f"Stale-source failure was not persisted: {stale_row}")
        recovered_repo = defs.resolve_job_def("blame_ownership").execute_in_process(
            run_config={"ops": {"gitea_repository": {"config": {
                "org": "fixture-weekly", "repo": "stale-demo",
            }}}},
            resources={
                "authentik": FakeAuthentik(), "gitea": FakeGitea(str(repo_path)),
                "workspace": GitWorkspace(root=str(Path(temp) / "workspace-stale")),
                "postgres": PostgresResource(database_url=database_url),
            },
            instance=DagsterInstance.ephemeral(), raise_on_error=True,
        )
        failed_retry = replay(
            {"season_type": "FALL", "season_year": 2026, "as_of": stale_as_of.isoformat()},
            run_id=stale_result.run_id,
        )
        if failed_retry.success:
            raise SystemExit("Failed same-ID ranking retry was reopened after source recovery.")
        with connect(database_url) as connection:
            stale_after = connection.execute(
                "SELECT status,failure_reason,source_runs FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s",
                (stale_result.run_id,),
            ).fetchone()
        if stale_after != stale_row[1:]:
            raise SystemExit(f"Failed same-ID retry changed failure provenance: {stale_after}")
        print(f"failed_run_retry_id={stale_result.run_id} recovered_source_run_id={recovered_repo.run_id} persisted={stale_after}")

        # Valid distinct (project, person) keys exercise TL precedence and the
        # preserved separate engineer context for a multi-project TL.
        project_values = [
            ("fixture-alpha", "org-alpha"),
            ("fixture-gamma", "org-gamma"),
            ("fixture-delta", "org-delta"),
        ]
        with connect(database_url) as connection:
            for project_pk, org in project_values:
                connection.execute(
                    """INSERT INTO horizon_gt_features.projects
                       (project_pk,season_type,season_year,name,gitea_org,friendly_name,
                        window_start,window_end,archived,retrieved_at)
                       VALUES (%s,'FALL',2026,%s,%s,%s,'2026-08-31','2026-12-11',false,%s)""",
                    (project_pk, org, org, project_pk, NOW),
                )
                connection.execute(
                    """INSERT INTO horizon_gt_features.project_repositories
                       (project_pk,organization,repository,default_branch,retrieved_at)
                       VALUES (%s,%s,'repo','main',%s)""",
                    (project_pk, org, NOW),
                )
                connection.execute(
                    """INSERT INTO horizon_gt_features.pipeline_runs
                       (run_id,status,organization,repository,default_branch,source_commit_sha,
                        source_retrieved_at,files_tracked,files_captured,files_skipped_binary,
                        files_empty,files_failed,roster_source,roster_retrieved_at,completed_at)
                       VALUES (%s,'complete',%s,'repo','main',%s,%s,0,0,0,0,0,'fixture',%s,%s)""",
                    (f"{project_pk}-complete", org, "c" * 40, NOW, NOW, NOW),
                )
            memberships = [
                ("fixture-lead", "fixture-alpha", ["tech_lead"]),
                ("fixture-lead", "fixture-gamma", ["tech_lead", "engineer"]),
                ("fixture-lead", "fixture-weekly", ["tech_lead"]),
                ("fixture-lead", "fixture-delta", ["engineer"]),
                ("fixture-other-lead", "fixture-gamma", ["tech_lead"]),
            ]
            for user_pk, project_pk, roles in memberships:
                connection.execute(
                    """INSERT INTO horizon_gt_features.project_members
                       (project_pk,authentik_user_pk,username,email,display_name,roles,
                        role_titles,tenure_semesters,role_mapping_version,retrieved_at)
                       VALUES (%s,%s,%s,NULL,%s,%s,%s,2,'fixture-v1',%s)""",
                    (project_pk, user_pk, user_pk, user_pk.title(), roles,
                     Jsonb({project_pk: "Tech Lead" if "tech_lead" in roles else "Engineer"}), NOW),
                )
        multi_result = replay(
            {"season_type": "FALL", "season_year": 2026, "as_of": stale_as_of.isoformat()},
            run_id=None,
        )
        if not multi_result.success:
            raise SystemExit(f"Multi-project ranking asset/check fixture failed: {multi_result.run_id}")
        with connect(database_url) as connection:
            multi = connection.execute(
                "SELECT ranking_run_id::text,source_runs,selection_evidence FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s",
                (multi_result.run_id,),
            ).fetchone()
            multi_members = connection.execute(
                """SELECT authentik_user_pk,project_pk,role,comparison_group,window_end
                   FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s
                   ORDER BY project_pk,authentik_user_pk""",
                (multi[0],),
            ).fetchall()
            source_memberships = connection.execute(
                "SELECT project_pk,roles FROM horizon_gt_features.project_members WHERE authentik_user_pk='fixture-lead' ORDER BY project_pk"
            ).fetchall()
            lead_count = connection.execute(
                "SELECT count(*) FROM horizon_gt_features.project_members WHERE authentik_user_pk='fixture-lead'"
            ).fetchone()[0]
        expected_tuples = {
            ("fixture-user", "fixture-weekly", "engineer", "project:fixture-weekly:engineer"),
            ("fixture-lead", "fixture-alpha", "tech_lead", "club:tech_lead"),
            ("fixture-lead", "fixture-delta", "engineer", "project:fixture-delta:engineer"),
            ("fixture-other-lead", "fixture-gamma", "tech_lead", "club:tech_lead"),
        }
        if {row[:4] for row in multi_members} != expected_tuples or len(multi_members) != 4:
            raise SystemExit(f"Multi-project snapshot violated TL/context/precedence policy: {multi_members}")
        if source_memberships != [
            ("fixture-alpha", ["tech_lead"]),
            ("fixture-delta", ["engineer"]),
            ("fixture-gamma", ["tech_lead", "engineer"]),
            ("fixture-weekly", ["tech_lead"]),
        ] or lead_count != 4:
            raise SystemExit("Ranking snapshot modified or omitted project_members source rows.")
        if multi[2]["fixture-lead"] != {
            "selected_project_pk": "fixture-alpha",
            "omitted_project_pks": ["fixture-gamma", "fixture-weekly"],
            "selection_rule": "lexicographically_first_project_pk; memberships_preserved",
        }:
            raise SystemExit(f"Private TL selection evidence is incorrect: {multi[2]}")
        multi_checks = {
            event.asset_check_evaluation_data.check_name: event.asset_check_evaluation_data.passed
            for event in multi_result.all_events if event.event_type_value == "ASSET_CHECK_EVALUATION"
        }
        if multi_checks.get("ranking_source_provenance") is not True or multi_checks.get("ranked_member_snapshot_integrity") is not True:
            raise SystemExit(f"Registered T4.1 checks failed on valid multi-project fixture: {multi_checks}")
        print(f"multi_project_ranking_run_id={multi_result.run_id} rows={len(multi_members)} source_memberships={lead_count} checks={multi_checks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
