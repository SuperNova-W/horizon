"""T4.6 admin transaction and identity-aligned compare coverage on local PG."""

from __future__ import annotations

import csv
import json
import os
import threading
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb

import pipeline.ranking.admin as admin_module
from pipeline.ranking.admin import (
    AdminError,
    add_calibration_note,
    compare_runs,
    finalize_ranking,
    write_compare_files,
)
from pipeline.ranking.rubric import load_rubric
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="requires registered local Postgres")


def _seed_published(connection, *, dagster_id: str, season_year: int, rows: list[dict], status: str = "published") -> tuple[str, datetime, datetime]:
    loaded = load_rubric("v1")
    connection.execute(
        """INSERT INTO horizon_ranking.rubric_versions(rubric_version,definition,definition_sha256)
           VALUES (%s,%s,%s) ON CONFLICT(rubric_version) DO NOTHING""",
        (loaded.version, Jsonb(loaded.definition), loaded.sha256),
    )
    offset = int(dagster_id[:8], 16) % 10000
    as_of = datetime(2026, 11, 8, tzinfo=timezone.utc) + timedelta(seconds=offset)
    published_at = as_of + timedelta(minutes=5)
    run_id = connection.execute(
        """INSERT INTO horizon_ranking.ranking_runs
             (dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,
              source_runs,selection_evidence,status,snapshot_complete,published_at)
           VALUES (%s,'FALL',%s,%s,%s,'fixture-v1','{}','{}',%s,true,%s)
           RETURNING ranking_run_id::text""",
        (dagster_id, season_year, as_of, loaded.version, status, published_at if status == "published" else None),
    ).fetchone()[0]
    for row in rows:
        user_pk = row["user"]
        project_pk = row.get("project", "project-context")
        connection.execute(
            """INSERT INTO horizon_ranking.ranked_members
                 (ranking_run_id,authentik_user_pk,project_pk,role,display_name,project_name,
                  comparison_group,tenure_semesters,window_start,window_end)
               VALUES (%s,%s,%s,'engineer',%s,'Project',%s,1,%s,%s)""",
            (run_id, user_pk, project_pk, user_pk, f"project:{project_pk}:engineer", date(2026, 8, 31), date(2026, 12, 11)),
        )
        connection.execute(
            """INSERT INTO horizon_ranking.member_scores
                 (ranking_run_id,authentik_user_pk,project_pk,buckets,overall_score,coverage,status,rank_in_group,ranked_in_group)
               VALUES (%s,%s,%s,'{}',%s,0.8,%s,%s,%s)""",
            (run_id, user_pk, project_pk, row["score"], row["status"], row["rank"], row["ranked_in_group"]),
        )
        if status == "published":
            connection.execute(
                """INSERT INTO horizon_api.ranking_leaderboard
                     (ranking_run_id,season_type,season_year,as_of,authentik_user_pk,project_pk,
                      display_name,project_name,role,comparison_group,comparison_group_label,status,
                      overall_score,coverage,rank_in_group,ranked_in_group,tenure_semesters,bucket_scores)
                   VALUES (%s,'FALL',%s,%s,%s,%s,%s,'Project','engineer',%s,'Engineers on Project',%s,%s,0.8,%s,%s,1,'{}')""",
                (run_id, season_year, as_of, user_pk, project_pk, user_pk, f"project:{project_pk}:engineer",
                 row["status"], row["score"], row["rank"], row["ranked_in_group"]),
            )
            connection.execute(
                """INSERT INTO horizon_api.ranking_member_detail(ranking_run_id,authentik_user_pk,project_pk,document)
                   VALUES (%s,%s,%s,%s)""",
                (run_id, user_pk, project_pk, Jsonb({"member": {"userPk": user_pk, "projectPk": project_pk}})),
            )
    if status == "published":
        connection.execute(
            """INSERT INTO horizon_api.publication_runs(domain,run_id,season_type,season_year,as_of,published_at)
               VALUES ('ranking',%s,'FALL',%s,%s,%s)""",
            (run_id, season_year, as_of, published_at),
        )
    return run_id, as_of, published_at


def test_finalization_is_idempotent_and_replace_preserves_weekly_and_immutable_history(
    tmp_path: Path, monkeypatch, capsys
):
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    year = 3200 + uuid4().int % 60000
    ids = [str(uuid4()) for _ in range(3)]
    run_a = run_b = run_unpublished = None
    try:
        with psycopg.connect(url) as connection:
            run_a, as_of_a, published_a = _seed_published(connection, dagster_id=ids[0], season_year=year, rows=[
                {"user": "member-a", "score": 70.0, "status": "ranked", "rank": 1, "ranked_in_group": 2},
                {"user": "member-removed", "score": None, "status": "insufficient_data", "rank": None, "ranked_in_group": None},
                {"user": "=1+1", "score": None, "status": "group_too_small", "rank": None, "ranked_in_group": None},
            ])
            run_b, as_of_b, published_b = _seed_published(connection, dagster_id=ids[1], season_year=year, rows=[
                {"user": "member-a", "score": 82.0, "status": "ranked", "rank": 1, "ranked_in_group": 2},
                {"user": "member-added", "score": None, "status": "group_too_small", "rank": None, "ranked_in_group": None},
            ])
            run_unpublished, _, _ = _seed_published(connection, dagster_id=ids[2], season_year=year,
                rows=[], status="scored")
            connection.execute(
                """INSERT INTO horizon_api.publications(domain,season_type,season_year,run_id,as_of,published_at)
                   VALUES ('ranking','FALL',%s,%s,%s,%s)""",
                (year, run_a, as_of_a, published_a),
            )
            first = finalize_ranking(connection, run_a, "exec-one")
            assert not first.idempotent
        with psycopg.connect(url) as connection:
            retry = finalize_ranking(connection, run_a, "different-retry-actor")
            assert retry.idempotent
            assert retry.finalized_by == "exec-one" and retry.finalized_at == first.finalized_at
            with pytest.raises(AdminError, match="--replace"):
                finalize_ranking(connection, run_b, "exec-two")
        with psycopg.connect(url) as connection:
            weekly_before = connection.execute(
                "SELECT run_id,as_of,published_at FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",
                (year,),
            ).fetchone()
            old_doc_before = connection.execute(
                "SELECT document FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
                (run_a,),
            ).fetchall()
            ledger_before = connection.execute(
                "SELECT published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",
                (run_a,),
            ).fetchone()[0]
            replaced = finalize_ranking(connection, run_b, "exec-two", replace=True)
            assert not replaced.idempotent
        with psycopg.connect(url) as connection:
            assert connection.execute(
                "SELECT run_id,as_of,published_at FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",
                (year,),
            ).fetchone() == weekly_before
            final_pointer = connection.execute(
                "SELECT run_id,as_of,published_at,previous_run_id FROM horizon_api.publications WHERE domain='ranking_final' AND season_type='FALL' AND season_year=%s",
                (year,),
            ).fetchone()
            assert final_pointer == (run_b, as_of_b, published_b, run_a)
            old_final = connection.execute(
                "SELECT is_final,finalized_by,finalized_at FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",
                (run_a,),
            ).fetchone()
            assert old_final == (False, "exec-one", first.finalized_at)
            assert connection.execute(
                "SELECT is_final,finalized_by,finalized_at FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",
                (run_b,),
            ).fetchone() == (True, "exec-two", replaced.finalized_at)
            assert connection.execute(
                "SELECT document FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
                (run_a,),
            ).fetchall() == old_doc_before
            assert connection.execute(
                "SELECT published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",
                (run_a,),
            ).fetchone()[0] == ledger_before
            with pytest.raises(AdminError, match="published"):
                finalize_ranking(connection, run_unpublished, "exec-three")

            result = compare_runs(connection, run_a, run_b)
            by_user = {row["authentik_user_pk"]: row for row in result["records"]}
            assert by_user["member-a"]["score_change"] == 12.0
            assert by_user["member-removed"]["change"] == "removed"
            assert by_user["member-added"]["change"] == "added"
            assert by_user["member-removed"]["base_score"] is None
            assert by_user["member-removed"]["score_change"] is None
            csv_path, md_path = write_compare_files(result, tmp_path)
            with csv_path.open(encoding="utf-8", newline="") as file:
                csv_rows = list(csv.DictReader(file))
            assert len(csv_rows) == 4
            assert next(row for row in csv_rows if row["authentik_user_pk"] == "'=1+1")["change"] == "removed"
            assert "NULL" in md_path.read_text(encoding="utf-8") or "Unavailable" in md_path.read_text(encoding="utf-8")
            with pytest.raises(AdminError, match="already exists"):
                write_compare_files(result, tmp_path)
            note_id = add_calibration_note(connection, ranking_run_id=run_b, user_pk="member-a",
                project_pk="project-context", reviewer_pk="exec-two", agrees=False,
                comment="Review stored scoring context.", suggested_change={"rubric": "check"})
            assert note_id
            with pytest.raises(AdminError, match="published ranking run"):
                add_calibration_note(connection, ranking_run_id=run_b, user_pk="missing-member",
                    project_pk="project-context", reviewer_pk="exec-two", agrees=True, comment="No row.")
            assert connection.execute(
                "SELECT count(*) FROM horizon_ranking.calibration_notes WHERE ranking_run_id=%s",
                (run_b,),
            ).fetchone()[0] == 1
        monkeypatch.setattr(admin_module, "get_pipeline_settings",
                            lambda: SimpleNamespace(require_database_url=lambda: url))
        assert admin_module.main(["finalize", "--ranking-run-id", run_b, "--by", "retry-actor"]) == 0
        finalize_cli = json.loads(capsys.readouterr().out)
        assert finalize_cli["idempotent"] is True and finalize_cli["finalized_by"] == "exec-two"
        assert admin_module.main(["compare", "--base", run_a, "--candidate", run_b,
                                  "--output-dir", str(tmp_path), "--prefix", "cli-compare"]) == 0
        compare_cli = json.loads(capsys.readouterr().out)
        assert Path(compare_cli["csv"]).name == "cli-compare.csv"
        assert Path(compare_cli["markdown"]).name == "cli-compare.md"
        assert admin_module.main(["add-note", "--ranking-run-id", run_b, "--user-pk", "member-a",
                                  "--project-pk", "project-context", "--reviewer-pk", "exec-two",
                                  "--agrees", "true", "--comment", "CLI private note.",
                                  "--suggested-change", '{"rubric":"inspect"}']) == 0
        note_cli = json.loads(capsys.readouterr().out)
        assert note_cli["note_id"]
        with psycopg.connect(url) as connection:
            assert connection.execute(
                "SELECT count(*) FROM horizon_ranking.calibration_notes WHERE ranking_run_id=%s",
                (run_b,),
            ).fetchone()[0] == 2
    finally:
        if run_a or run_b or run_unpublished:
            with psycopg.connect(url) as connection:
                connection.execute("DELETE FROM horizon_ranking.calibration_notes WHERE ranking_run_id = ANY(%s::uuid[])",
                                   ([run for run in (run_a, run_b, run_unpublished) if run],))
                connection.execute("DELETE FROM horizon_api.publications WHERE season_type='FALL' AND season_year=%s AND domain IN ('ranking','ranking_final')", (year,))
                connection.execute("DELETE FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=ANY(%s::text[])",
                                   ([run for run in (run_a, run_b, run_unpublished) if run],))
                connection.execute("DELETE FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=ANY(%s::uuid[])",
                                   ([run for run in (run_a, run_b, run_unpublished) if run],))
                connection.execute("DELETE FROM horizon_api.ranking_member_detail WHERE ranking_run_id=ANY(%s::uuid[])",
                                   ([run for run in (run_a, run_b, run_unpublished) if run],))
                connection.execute("DELETE FROM horizon_ranking.member_scores WHERE ranking_run_id=ANY(%s::uuid[])",
                                   ([run for run in (run_a, run_b, run_unpublished) if run],))
                connection.execute("DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id=ANY(%s::uuid[])",
                                   ([run for run in (run_a, run_b, run_unpublished) if run],))
                connection.execute("DELETE FROM horizon_ranking.ranking_runs WHERE ranking_run_id=ANY(%s::uuid[])",
                                   ([run for run in (run_a, run_b, run_unpublished) if run],))


def test_concurrent_same_season_retry_and_replace_use_one_lock_order(monkeypatch):
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    PostgresResource(database_url=url).ensure_schema()
    year = 82000 + uuid4().int % 1000
    run_a = run_b = None
    barrier = threading.Barrier(2)
    original_lock = admin_module._lock_season
    outcomes = []
    try:
        with psycopg.connect(url) as connection:
            run_a, as_of_a, published_a = _seed_published(
                connection, dagster_id=str(uuid4()), season_year=year, rows=[]
            )
            run_b, _as_of_b, _published_b = _seed_published(
                connection, dagster_id=str(uuid4()), season_year=year, rows=[]
            )
            connection.execute(
                """INSERT INTO horizon_api.publications
                     (domain,season_type,season_year,run_id,as_of,published_at)
                   VALUES ('ranking','FALL',%s,%s,%s,%s)""",
                (year, run_a, as_of_a, published_a),
            )
            weekly_before = (run_a, as_of_a, published_a)
            first = finalize_ranking(connection, run_a, "first-actor")

        def synchronized_lock(connection, season_type, season_year):
            barrier.wait(timeout=5)
            return original_lock(connection, season_type, season_year)

        monkeypatch.setattr(admin_module, "_lock_season", synchronized_lock)

        def run_operation(label, target, replace):
            try:
                with psycopg.connect(url) as connection:
                    connection.execute("SET statement_timeout='8000ms'")
                    result = finalize_ranking(connection, target, label, replace=replace)
                outcomes.append((label, result, None))
            except Exception as error:  # captured and asserted on the parent thread
                outcomes.append((label, None, error))

        retry = threading.Thread(target=run_operation, args=("retry-actor", run_a, False))
        replacement = threading.Thread(target=run_operation, args=("replacement-actor", run_b, True))
        retry.start()
        replacement.start()
        retry.join(timeout=12)
        replacement.join(timeout=12)
        assert not retry.is_alive() and not replacement.is_alive(), "finalization workers did not finish before timeout"
        assert len(outcomes) == 2
        assert not any(isinstance(error, psycopg.errors.DeadlockDetected) for _, _, error in outcomes)
        assert all(error is None or isinstance(error, AdminError) for _, _, error in outcomes)

        with psycopg.connect(url) as connection:
            finals = connection.execute(
                "SELECT ranking_run_id::text FROM horizon_ranking.ranking_runs WHERE season_type='FALL' AND season_year=%s AND is_final",
                (year,),
            ).fetchall()
            assert len(finals) == 1
            pointer = connection.execute(
                "SELECT run_id,as_of,published_at,previous_run_id FROM horizon_api.publications WHERE domain='ranking_final' AND season_type='FALL' AND season_year=%s",
                (year,),
            ).fetchone()
            assert pointer is not None and pointer[0] == finals[0][0]
            old_metadata = connection.execute(
                "SELECT finalized_by,finalized_at FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",
                (run_a,),
            ).fetchone()
            assert old_metadata == ("first-actor", first.finalized_at)
            weekly = connection.execute(
                "SELECT run_id,as_of,published_at FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",
                (year,),
            ).fetchone()
            assert weekly == weekly_before
    finally:
        monkeypatch.setattr(admin_module, "_lock_season", original_lock)
        if run_a or run_b:
            with psycopg.connect(url) as connection:
                connection.execute("DELETE FROM horizon_api.publications WHERE season_type='FALL' AND season_year=%s AND domain IN ('ranking','ranking_final')", (year,))
                connection.execute("DELETE FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=ANY(%s::text[])", ([run for run in (run_a, run_b) if run],))
                connection.execute("DELETE FROM horizon_ranking.member_scores WHERE ranking_run_id=ANY(%s::uuid[])", ([run for run in (run_a, run_b) if run],))
                connection.execute("DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id=ANY(%s::uuid[])", ([run for run in (run_a, run_b) if run],))
                connection.execute("DELETE FROM horizon_ranking.ranking_runs WHERE ranking_run_id=ANY(%s::uuid[])", ([run for run in (run_a, run_b) if run],))
