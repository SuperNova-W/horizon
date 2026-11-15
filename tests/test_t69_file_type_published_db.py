"""Retained producer-to-publication-to-anonymous-read proof for T6.9."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import psycopg
import pytest
from dagster import AssetKey, DagsterInstance, Definitions, SourceAsset
from psycopg.types.json import Jsonb

from pipeline.assets.persistence import feature_store_schema
from pipeline.assets.ranking import ranked_members, ranking_run
from pipeline.ownership import EligibleFileOwnership
from pipeline.ranking.admin import AdminError, finalize_ranking
from pipeline.ranking.members import RankedMember
from pipeline.ranking.rubric import load_rubric
from pipeline.ranking import store
from pipeline.storage import PostgresResource
from test_t45_scoring_publish_db import _run_actual_assets, _run_schema_asset, _validate_t45_fixture_database
from test_t69_file_type_snapshot_db import _run_ranking_snapshot


def _source_manifest_counts(ownership: int, roster: int) -> dict[str, int]:
    return {
        "blame_records": 1, "blame_commit_summary": 0, "member_roster_snapshot": roster,
        "git_identity_mapping": 0, "file_ownership": 0, "member_repository_ownership": 0,
        "member_ownership": 0, "eligible_file_ownership": ownership,
        "engineering_contribution": 0, "member_pr_review_counts": 0,
        "pr_linked_commit_messages": 0, "git_commits": 0, "git_commit_coauthors": 0,
    }


def _seed_actual_source(url: str, suffix: str, season_year: int) -> tuple[str, str, list[str]]:
    resource = PostgresResource(database_url=url)
    now = datetime.now(timezone.utc)
    project = f"t69-project-{suffix}"
    repository = f"t69-repository-{suffix}"
    source_run = str(uuid4())
    users = [f"t69-user-{suffix}-{index}" for index in range(3)]
    with psycopg.connect(url) as connection:
        connection.execute("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES (%s,'FALL',%s,'T69 Source Fixture','org','T69 Source Fixture',%s,%s,false,%s)""",
            (project, season_year, date(2026, 8, 1), date(2026, 12, 1), now))
        connection.execute("""INSERT INTO horizon_gt_features.project_repositories
            (project_pk,organization,repository,default_branch,retrieved_at)
            VALUES (%s,'org',%s,'main',%s)""", (project, repository, now))
        for index, user in enumerate(users):
            connection.execute("""INSERT INTO horizon_gt_features.project_members
                (project_pk,authentik_user_pk,username,email,display_name,roles,role_titles,tenure_semesters,
                 role_mapping_version,retrieved_at)
                VALUES (%s,%s,%s,%s,%s,ARRAY['engineer'],%s,2,'t69-source-fixture-v1',%s)""",
                (project, user, f"t69-{index}", f"t69-{index}@example.test", f"Fixture Engineer {index}",
                 Jsonb({"engineer": "Engineer"}), now))
        connection.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,roster_retrieved_at)
            VALUES (%s,'incomplete','org',%s,'main','synthetic-source-commit',%s,1,1,0,0,0,'fixture',%s)""",
            (source_run, repository, now, now))
        connection.execute("""INSERT INTO horizon_gt_features.blame_records
            (run_id,organization,repository,blamed_file_path,line_number_in_file,commit_sha,commit_summary,
             consecutive_line_count,line_number_at_origin,author_name,author_email,authored_at_epoch,
             author_utc_offset,committer_name,committer_email,committed_at_epoch,committer_utc_offset,
             origin_file_path,reaches_history_boundary,authentik_user_pk,identity_resolution)
            VALUES (%s,'org',%s,'src/current.py',1,'sha','synthetic fixture',1,1,'Fixture','t69-0@example.test',1,
             '+0000','Fixture','t69-0@example.test',1,'+0000','src/current.py',false,%s,'directory_email')""",
            (source_run, repository, users[0]))
        for index, user in enumerate(users):
            connection.execute("""INSERT INTO horizon_gt_features.member_roster_snapshot
                (run_id,authentik_user_pk,username,email,display_name,is_active,retrieved_at,source_name)
                VALUES (%s,%s,%s,%s,%s,true,%s,'t69-synthetic-source')""",
                (source_run, user, f"t69-{index}", f"t69-{index}@example.test", f"Fixture Engineer {index}", now))
    extensions = [".py", ".java", ".sql"]
    ownership = [EligibleFileOwnership(
        "org", repository, f"src/member-{index}{extensions[index]}", user, "directory_email",
        [{"email": f"t69-{index}@example.test"}], 5, 10, 5, 0.5, 0.5,
    ) for index, user in enumerate(users)]
    assert resource.write_eligible_file_ownership(source_run, ownership) == len(users)
    resource.complete_pipeline_run(source_run, _source_manifest_counts(len(users), len(users)))
    with psycopg.connect(url) as connection:
        actual = connection.execute("""SELECT pr.status,pr.persisted_counts->>'eligible_file_ownership',
            count(e.file_path) FROM horizon_gt_features.pipeline_runs pr
            LEFT JOIN horizon_gt_features.eligible_file_ownership e USING (run_id)
            WHERE pr.run_id=%s GROUP BY pr.status,pr.persisted_counts""", (source_run,)).fetchone()
    assert actual == ("complete", "3", 3)
    return project, source_run, users


def _seed_numeric_source_metrics(url: str, run_id: str) -> None:
    rubric = load_rubric("v1")
    with psycopg.connect(url) as connection:
        members = connection.execute("""SELECT authentik_user_pk,project_pk FROM horizon_ranking.ranked_members
            WHERE ranking_run_id=%s AND role='engineer' ORDER BY authentik_user_pk""", (run_id,)).fetchall()
        assert len(members) == 3
        metric_rows = []
        for user, project in members:
            for bucket in rubric.rubric.roles["engineer"].buckets:
                for metric in bucket.metrics:
                    source_value = 0.5 if metric.unit == "ratio" else (2.0 if metric.unit == "rating_1_3" else 1.0)
                    metric_rows.append((run_id, user, project, bucket.key, metric.key, source_value, None, Jsonb({"fixture": "numeric source value"})))
        with connection.cursor() as cursor:
            cursor.executemany("""INSERT INTO horizon_ranking.metric_values
                (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""", metric_rows)


def _publish_snapshot(url: str, season_year: int, as_of: datetime) -> tuple[str, str]:
    dagster_id = str(uuid4())
    result = _run_ranking_snapshot(url, dagster_id, as_of, season_year=season_year)
    assert result.success
    with psycopg.connect(url) as connection:
        run_id = connection.execute("SELECT ranking_run_id::text FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s", (dagster_id,)).fetchone()[0]
        frozen = connection.execute("SELECT authentik_user_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s ORDER BY authentik_user_pk", (run_id,)).fetchall()
        assert len(frozen) == 3
        assert [row[1]["extensionCounts"] for row in frozen] == [{".py": 5}, {".java": 5}, {".sql": 5}]
        _seed_numeric_source_metrics(url, run_id)
    publication = _run_actual_assets(dagster_id, url)
    assert publication.success
    with psycopg.connect(url) as connection:
        status = connection.execute("SELECT status FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]
        assert status == "published"
        private = connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s ORDER BY authentik_user_pk", (run_id,)).fetchall()
        public = connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s ORDER BY authentik_user_pk", (run_id,)).fetchall()
        assert private == public
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == 3
        assert connection.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s", (run_id,)).fetchone()[0] == 1
    return dagster_id, run_id


def _sha(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str, separators=(",", ":")).encode()).hexdigest()


def _anonymous_candidates(url: str) -> dict:
    server_root = Path(__file__).parents[1] / "server"
    server_python = server_root / ".venv" / "bin" / "python"
    script = """
import json
from app.config import Settings
from app.main import create_app
from fastapi.testclient import TestClient
app = create_app(Settings(api_database_url=__import__('pydantic').SecretStr(__import__('sys').argv[1]), _env_file=None, anthropic_api_key=None))
with TestClient(app) as client:
    response = client.post('/api/v1/lead-matching/candidates?season=FALL-2099', json={'skills':['Python'], 'domains':['healthcare']})
    assert response.status_code == 200, response.text
    print(json.dumps(response.json()))
"""
    child_env = {key: value for key, value in os.environ.items()
                 if not key.startswith("HORIZON_") and key != "ANTHROPIC_API_KEY"}
    child_env["HORIZON_ENV_FILE"] = ""
    if "PGPASSFILE" not in os.environ:
        pytest.fail("PGPASSFILE must point at the caller's private local credential file.")
    completed = subprocess.run([str(server_python), "-c", script, url], cwd=server_root,
                               env=child_env, capture_output=True, text=True, check=True)
    return json.loads(completed.stdout)


def test_real_source_snapshot_scores_publishes_finalizes_and_serves_anon_candidates():
    url = os.getenv("T45_FIXTURE_DATABASE_URL")
    if not url:
        pytest.fail("T45_FIXTURE_DATABASE_URL must target the registered T6.9 publisher fixture.")
    _validate_t45_fixture_database(url)
    assert _run_schema_asset(url).success
    PostgresResource(database_url=url).ensure_schema()
    season_year = 2099
    suffix = uuid4().hex[:8]
    project, source_run, users = _seed_actual_source(url, suffix, season_year)
    as_of = datetime.now(timezone.utc)
    first_dagster, first_run = _publish_snapshot(url, season_year, as_of)
    postgres = PostgresResource(database_url=url)
    with postgres.connect() as connection:
        first_final = finalize_ranking(connection, first_run, "t69-feature-fixture")
    assert not first_final.idempotent

    # Publish a replacement from the same completed producer while the original
    # source rows remain available; evidence is frozen again by the first snapshot write.
    second_dagster, second_run = _publish_snapshot(url, season_year, datetime.now(timezone.utc))
    with psycopg.connect(url) as connection:
        original_evidence = connection.execute("""SELECT authentik_user_pk,project_pk,file_type_evidence
            FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s ORDER BY authentik_user_pk""", (second_run,)).fetchall()
        score_hash_before = _sha(connection.execute("""SELECT authentik_user_pk,project_pk,status,overall_score,
            coverage,rank_in_group,ranked_in_group,buckets FROM horizon_ranking.member_scores
            WHERE ranking_run_id=%s ORDER BY authentik_user_pk""", (second_run,)).fetchall())
        pointer_before = connection.execute("""SELECT run_id,as_of,published_at FROM horizon_api.publications
            WHERE domain='ranking' AND season_type='FALL' AND season_year=%s""", (season_year,)).fetchone()
        final_pointer_before = connection.execute("""SELECT run_id,as_of,published_at FROM horizon_api.publications
            WHERE domain='ranking_final' AND season_type='FALL' AND season_year=%s""", (season_year,)).fetchone()
        ledger_before = connection.execute("""SELECT season_type,season_year,as_of,published_at
            FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s""", (second_run,)).fetchone()
    pointer_hash = _sha((pointer_before, final_pointer_before, ledger_before))

    # Corrupt only the public evidence. Both replacement finalization and the
    # publisher's terminal retry must reject it without moving pointers/scores.
    changed = Jsonb({"schemaVersion":"language-extensions-v1","status":"available","missingReason":None,
                     "extensionCounts":{".py":4},"totalEligibleSourceLines":4})
    with psycopg.connect(url) as connection:
        connection.execute("UPDATE horizon_api.ranking_leaderboard SET file_type_evidence=%s WHERE ranking_run_id=%s AND authentik_user_pk=%s",
                           (changed, second_run, users[0]))
    with postgres.connect() as connection, pytest.raises(AdminError, match="evidence"):
        finalize_ranking(connection, second_run, "t69-feature-fixture", replace=True)
    failed_replay = _run_actual_assets(second_dagster, url)
    assert not failed_replay.success
    with psycopg.connect(url) as connection:
        assert _sha(connection.execute("""SELECT run_id,as_of,published_at FROM horizon_api.publications
            WHERE domain='ranking' AND season_type='FALL' AND season_year=%s""", (season_year,)).fetchone()) == _sha(pointer_before)
        assert _sha(connection.execute("""SELECT run_id,as_of,published_at FROM horizon_api.publications
            WHERE domain='ranking_final' AND season_type='FALL' AND season_year=%s""", (season_year,)).fetchone()) == _sha(final_pointer_before)
        assert _sha(connection.execute("""SELECT season_type,season_year,as_of,published_at
            FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s""", (second_run,)).fetchone()) == _sha(ledger_before)
        assert _sha((
            connection.execute("""SELECT run_id,as_of,published_at FROM horizon_api.publications
                WHERE domain='ranking' AND season_type='FALL' AND season_year=%s""", (season_year,)).fetchone(),
            connection.execute("""SELECT run_id,as_of,published_at FROM horizon_api.publications
                WHERE domain='ranking_final' AND season_type='FALL' AND season_year=%s""", (season_year,)).fetchone(),
            connection.execute("""SELECT season_type,season_year,as_of,published_at
                FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s""", (second_run,)).fetchone(),
        )) == pointer_hash
        assert _sha(connection.execute("""SELECT authentik_user_pk,project_pk,status,overall_score,coverage,
            rank_in_group,ranked_in_group,buckets FROM horizon_ranking.member_scores
            WHERE ranking_run_id=%s ORDER BY authentik_user_pk""", (second_run,)).fetchall()) == score_hash_before
        assert connection.execute("""SELECT count(*) FROM horizon_api.publications
            WHERE domain='ranking_final' AND run_id=%s AND season_type='FALL' AND season_year=%s""", (first_run, season_year)).fetchone()[0] == 1
        assert connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s ORDER BY authentik_user_pk", (second_run,)).fetchall() == [
            (row[0], row[1], row[2]) for row in original_evidence
        ]
        connection.execute("""UPDATE horizon_api.ranking_leaderboard SET file_type_evidence=source.file_type_evidence
            FROM (SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s) source
            WHERE horizon_api.ranking_leaderboard.ranking_run_id=%s AND horizon_api.ranking_leaderboard.authentik_user_pk=source.authentik_user_pk AND horizon_api.ranking_leaderboard.project_pk=source.project_pk""",
            (second_run, second_run))

    with postgres.connect() as connection:
        replacement = finalize_ranking(connection, second_run, "t69-feature-fixture", replace=True)
    assert not replacement.idempotent
    with psycopg.connect(url) as connection:
        frozen = connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s ORDER BY authentik_user_pk", (second_run,)).fetchall()
        public = connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s ORDER BY authentik_user_pk", (second_run,)).fetchall()
        assert frozen == public == original_evidence
        connection.execute("DELETE FROM horizon_gt_features.eligible_file_ownership WHERE run_id=%s", (source_run,))
        assert connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s ORDER BY authentik_user_pk", (second_run,)).fetchall() == frozen
        assert _sha(connection.execute("""SELECT run_id,as_of,published_at FROM horizon_api.publications
            WHERE domain='ranking_final' AND season_type='FALL' AND season_year=%s""", (season_year,)).fetchone()) != _sha(final_pointer_before)
    with postgres.connect() as connection:
        replay = finalize_ranking(connection, second_run, "t69-feature-fixture")
    assert replay.idempotent

    payload = _anonymous_candidates(url)
    assert payload["currentPublication"]["runId"] == second_run
    assert {row["userPk"] for row in payload["data"]} == set(users)
    assert all(row["evidenceContext"]["runId"] == second_run for row in payload["data"])
    assert [row["fit"] for row in payload["data"]] == [100.0, 0.0, 0.0]
    assert all(context["eligibility"] == "engineer" for row in payload["data"] for context in row["eligibilityContexts"])

    # Anonymous access is read-only and cannot reach private snapshots or write
    # to the curated serving schema.
    with psycopg.connect(url) as connection:
        connection.execute("SET ROLE anon")
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s", (second_run,)).fetchone()[0] == 3
    with psycopg.connect(url) as connection:
        connection.execute("SET ROLE anon")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("SELECT count(*) FROM horizon_ranking.ranked_members")
    with psycopg.connect(url) as connection:
        connection.execute("SET ROLE anon")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("UPDATE horizon_api.ranking_leaderboard SET display_name='mutated' WHERE ranking_run_id=%s", (second_run,))

    print(json.dumps({"sourceRun": source_run, "dagsterRuns": [first_dagster, second_dagster],
                      "rankingRuns": [first_run, second_run], "publisherFixture": "55549/horizon_t69_feature_fixture"}))
