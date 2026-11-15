"""Registered PostgreSQL integration checks for T4.3's real Dagster asset."""
from __future__ import annotations

import os
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from datetime import date, datetime, timezone
from uuid import uuid4

import psycopg
import pytest
from dagster import DagsterInstance, execute_job, in_process_executor, reconstructable
from psycopg.types.json import Jsonb

from pipeline.definitions import defs
from pipeline.storage import PostgresResource
from pipeline.resources import PeoplePortalClient
from pipeline.assets.project_sources import ProjectSourcesConfig
from pipeline.assets.survey import persist_survey_responses, survey_responses


def _url():
    value = os.getenv("HORIZON_TEST_DATABASE_URL")
    if not value:
        pytest.skip("HORIZON_TEST_DATABASE_URL is not set")
    return value


def _ingest_t34_survey(url, project, proof_id, season_year):
    round_id = f"round-{proof_id}"
    response_rows = []
    for i, (ratee, key, respondent, value) in enumerate([
        ("b", "eng_design", "a", 3),
        ("tl", "lead_design", "b", 3),
        ("tl", "lead_design", "c", 2),
        ("tl", "lead_guidance", "b", 2),
    ]):
        response_rows.append({
            "responseId": f"resp-{i}-{uuid4().hex}", "roundId": round_id,
            "projectPk": project, "respondentPk": respondent, "respondentRole": "engineer",
            "rateePk": ratee, "rateeRole": "tech_lead", "questionKey": key,
            "value": value, "submittedAt": "2026-11-07T00:00:00Z",
        })
    payload = {"surveyVersion": "t43-registered-source-fixture-v1", "rounds": [{
        "roundId": round_id, "month": f"{season_year}-11", "opensAt": f"{season_year}-11-01T00:00:00Z",
        "closesAt": f"{season_year}-11-30T23:59:59Z", "status": "closed",
    }], "responses": response_rows}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            assert self.path == f"/api/horizon/survey-responses?seasonType=FALL&seasonYear={season_year}"
            assert self.headers.get("Authorization") == "Bearer fixture-token"
            data = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()

    class Context:
        run_id = proof_id
        def add_output_metadata(self, _metadata):
            pass

    try:
        portal = PeoplePortalClient(base_url=f"http://127.0.0.1:{server.server_port}", service_token="fixture-token")
        context = Context()
        export = survey_responses.op.compute_fn.decorated_fn(
            context, ProjectSourcesConfig(season_type="FALL", season_year=season_year), portal)
        counts = persist_survey_responses.op.compute_fn.decorated_fn(
            context, "horizon_gt_features", export, PostgresResource(database_url=url))
        assert counts == {"survey_rounds": 1, "survey_answers": 4}
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _fixture(url, *, materialize_ranking=False):
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    dagster_id = str(uuid4())
    project = f"t43-{uuid4().hex}"
    with psycopg.connect(url) as db:
        used_seasons = {row[0] for row in db.execute(
            "SELECT DISTINCT season_year FROM horizon_gt_features.source_fetch_runs WHERE source_key='survey' AND season_type='FALL' AND season_year BETWEEN 2100 AND 2198"
        ).fetchall()}
    season_year = next((year for year in range(2100, 2199) if year not in used_seasons), None)
    if season_year is None:
        pytest.fail("registered T43 fixture database has exhausted its isolated survey-season keys; use a fresh owned cluster")
    source_id = str(uuid4())
    proof_id = f"survey-{uuid4().hex}"
    ranking_run_id = str(uuid4())
    as_of = datetime(2026, 11, 8, 23, tzinfo=timezone.utc)
    start, end = date(2026, 11, 1), date(2026, 11, 8)
    with psycopg.connect(url) as db:
        db.execute("INSERT INTO horizon_ranking.rubric_versions(rubric_version,definition,definition_sha256) VALUES ('t43-db-v1','{}','fixture') ON CONFLICT DO NOTHING")
        db.execute("""INSERT INTO horizon_gt_features.projects(project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES (%s,'FALL',%s,%s,%s,%s,%s,%s,false,now())""", (project, season_year, project, project, project, start, end))
        members = [("a", "alice", ["engineer"]), ("b", "bee", ["engineer"]), ("tl", "lead", ["tech_lead"]), ("c", "cee", ["engineer"]), ("pl", "projectlead", ["project_lead"])]
        for pk, username, roles in members:
            db.execute("""INSERT INTO horizon_gt_features.project_members(project_pk,authentik_user_pk,username,email,display_name,roles,role_titles,tenure_semesters,role_mapping_version,retrieved_at)
                VALUES (%s,%s,%s,%s,%s,%s,'{}',1,'fixture-v1',now())""", (project, pk, username, f"{username}@example.test", username, roles))
        db.execute("INSERT INTO horizon_gt_features.project_repositories(project_pk,organization,repository,default_branch,retrieved_at) VALUES (%s,%s,'repo','main',now())", (project, project))
        db.execute("""INSERT INTO horizon_gt_features.pipeline_runs(run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,roster_retrieved_at,completed_at)
            VALUES (%s,'complete',%s,'repo','main','abc',now(),0,0,0,0,0,'fixture',now(),now())""", (source_id, project))
        db.execute("INSERT INTO horizon_gt_features.member_roster_snapshot(run_id,authentik_user_pk,username,email,display_name,is_active,retrieved_at,source_name) VALUES (%s,'a','alice','alice@example.test','Alice',true,now(),'fixture'),(%s,'b','bee','bee@example.test','Bee',true,now(),'fixture'),(%s,'tl','lead','lead@example.test','Lead',true,now(),'fixture'),(%s,'outside','other','bee@example.test','Outside roster duplicate',true,now(),'fixture')", (source_id, source_id, source_id, source_id))
        if not materialize_ranking:
            db.execute("""INSERT INTO horizon_ranking.ranking_runs(ranking_run_id,dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,source_runs,status,snapshot_complete)
                VALUES (%s,%s,'FALL',%s,%s,'t43-db-v1','fixture-v1',%s,'running',true)""", (ranking_run_id, dagster_id, season_year, as_of, Jsonb({f"{project}/repo": source_id})))
            for user, role in (("b", "engineer"), ("tl", "tech_lead")):
                db.execute("""INSERT INTO horizon_ranking.ranked_members(ranking_run_id,authentik_user_pk,project_pk,role,display_name,project_name,comparison_group,tenure_semesters,window_start,window_end)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,1,%s,%s)""", (ranking_run_id, user, project, role, user, project, "club:tech_lead" if role == "tech_lead" else f"project:{project}:engineer", start, end))
        # Distinct full PR identities and event sources stay scoped to the pinned repository.
        pr_rows = [(11, "a", False), (12, "c", False), (20, "a", True), (21, "a", True)]
        for number, author, merged in pr_rows:
            db.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests(organization,repository,number,title,body,author_login,author_pk,state,merged,created_at,merged_at,html_url,retrieved_at)
                VALUES (%s,'repo',%s,'fixture','',%s,%s,'closed',%s,%s,%s,%s,now())""", (project, number, author, author, merged, datetime(2026, 11, 3, 12, tzinfo=timezone.utc), datetime(2026, 11, 5, 12, tzinfo=timezone.utc) if merged else None, f"https://gitea.example/{project}/repo/pulls/{number}"))
        for review_id, number, reviewer, state, submitted in [(1,11,"b","APPROVED",datetime(2026,11,4,12,tzinfo=timezone.utc)), (2,11,"tl","COMMENT",datetime(2026,11,4,13,tzinfo=timezone.utc)), (3,12,"tl","PENDING",datetime(2026,11,4,14,tzinfo=timezone.utc))]:
            db.execute("INSERT INTO horizon_gt_features.gitea_pr_reviews(organization,repository,pr_number,review_id,reviewer_login,reviewer_pk,state,submitted_at,retrieved_at) VALUES (%s,'repo',%s,%s,%s,%s,%s,%s,now())", (project, number, review_id, reviewer, reviewer, state, submitted))
        db.execute("INSERT INTO horizon_gt_features.gitea_pr_review_requests(organization,repository,pr_number,event_id,requested_login,requested_pk,requested_at,retrieved_at) VALUES (%s,'repo',11,1,'bee','b',%s,now()),(%s,'repo',12,2,'lead','tl',%s,now())", (project, datetime(2026,11,4,10,tzinfo=timezone.utc), project, datetime(2026,11,4,10,tzinfo=timezone.utc)))
        db.execute("INSERT INTO horizon_gt_features.pr_linked_commit_messages(organization,repository,pull_request_number,commit_sha,author_name,author_email,authentik_user_pk,identity_resolution,candidate_count,committed_at,message,dagster_run_id) VALUES (%s,'repo',20,'commit1','Bee','bee@example.test','b','directory_email',1,%s,%s,%s),(%s,'repo',21,'commit2','Alice','alice@example.test','a','directory_email',1,%s,%s,%s)", (project, datetime(2026,11,5,10,tzinfo=timezone.utc), "Change\nCo-authored-by: Lead <lead@example.test>", source_id, project, datetime(2026,11,5,11,tzinfo=timezone.utc), "Change\nCo-authored-by: Bee <bee@example.test>", source_id))
        # The second PR's only contribution by b is a trailer on a future commit.
        # Its merged PR is otherwise eligible, so it must not increase b's collaboration count.
        db.execute("UPDATE horizon_gt_features.pr_linked_commit_messages SET committed_at=%s WHERE dagster_run_id=%s AND organization=%s AND repository='repo' AND pull_request_number=21", (datetime(2026,11,9,11,tzinfo=timezone.utc), source_id, project))
    _ingest_t34_survey(url, project, proof_id, season_year)
    return dagster_id, None if materialize_ranking else ranking_run_id, project, proof_id, url


def _run_asset(dagster_id, url):
    job = defs.resolve_job_def("weekly_ranking")
    return job.execute_in_process(
        op_selection=["feature_store_schema", "horizon_ranking__review_and_rating_metrics", "horizon_ranking__review_and_rating_metrics_review_rating_metric_integrity"],
        resources={"postgres": PostgresResource(database_url=url)},
        instance=DagsterInstance.ephemeral(), run_id=dagster_id, raise_on_error=False)


def _run_metric_check(dagster_id, url):
    job = defs.resolve_job_def("weekly_ranking")
    return job.execute_in_process(
        op_selection=["horizon_ranking__review_and_rating_metrics_review_rating_metric_integrity"],
        resources={"postgres": PostgresResource(database_url=url)},
        instance=DagsterInstance.ephemeral(), run_id=dagster_id, raise_on_error=False,
    )


def _run_source_to_t43_chain(dagster_id, url, season_year, *, persist_run=False):
    job = defs.resolve_job_def("weekly_ranking")
    selected = [
        "feature_store_schema", "horizon_ranking__ranking_run", "horizon_ranking__ranked_members",
        "horizon_ranking__code_and_tenure_metrics", "horizon_ranking__code_and_tenure_metrics_code_tenure_metric_integrity",
        "horizon_ranking__review_and_rating_metrics", "horizon_ranking__review_and_rating_metrics_review_rating_metric_integrity",
    ]
    run_config = {"ops": {"horizon_ranking__ranking_run": {"config": {
        "season_type": "FALL", "season_year": season_year, "rubric_version": "v1",
    }}}}
    if persist_run:
        instance = DagsterInstance.get()
        assert not instance.is_ephemeral
        test_modules = str(Path(__file__).parent)
        os.environ["PYTHONPATH"] = os.pathsep.join(
            part for part in (test_modules, os.environ.get("PYTHONPATH", "")) if part)
        result = execute_job(reconstructable(_weekly_ranking_job), instance=instance,
                             run_config=run_config, op_selection=selected, raise_on_error=False)
        assert instance.get_run_by_id(result.run_id) is not None
        return result
    return job.execute_in_process(
        op_selection=selected,
        run_config=run_config,
        resources={"postgres": PostgresResource(database_url=url)},
        instance=DagsterInstance.ephemeral(), run_id=dagster_id, raise_on_error=False,
    )


def _weekly_ranking_job():
    database_url = os.environ["T43_DATABASE_URL"]
    return defs.resolve_job_def("weekly_ranking").with_top_level_resources(
        {"postgres": PostgresResource(database_url=database_url).get_resource_definition()}).with_executor_def(
            in_process_executor)


def test_t43_real_asset_writes_exact_role_rows_reconciles_latest_survey_and_preserves_peer_values():
    url = _url()
    dagster_id, run_id, project, proof_id, url = _fixture(url)
    with psycopg.connect(url) as db:
        db.execute("INSERT INTO horizon_ranking.metric_values(ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,evidence) VALUES (%s,'b',%s,'code_ownership','files_majority_owned',4,'{}')", (run_id, project))
    result = _run_asset(dagster_id, url)
    assert result.success
    check = {row.check_name: row.passed for row in result.get_asset_check_evaluations()}
    assert check.get("review_rating_metric_integrity") is True
    with psycopg.connect(url) as db:
        rows = db.execute("SELECT authentik_user_pk,metric_key,bucket_key,raw_value,missing_reason,evidence FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s)", (run_id, ["prs_reviewed","review_turnaround_hours","collaborative_prs","eng_timeliness","eng_proactiveness","eng_design","eng_collaboration","team_prs_reviewed","review_spread","lead_proactiveness","lead_design","lead_stakeholder","lead_guidance"])).fetchall()
        assert len(rows) == 14
        per_member = {}
        for user, key, bucket, value, reason, evidence in rows:
            per_member.setdefault(user, {})[key] = (value, reason, evidence)
            assert bucket == ("review_collaboration" if user == "b" and key in {"prs_reviewed", "review_turnaround_hours", "collaborative_prs"} else "peer_ratings" if user == "b" else "review_unblocking" if key in {"team_prs_reviewed", "review_turnaround_hours", "review_spread"} else "leadership_ratings")
        assert set(per_member["b"]) == {"prs_reviewed","review_turnaround_hours","collaborative_prs","eng_timeliness","eng_proactiveness","eng_design","eng_collaboration"}
        assert set(per_member["tl"]) == {"team_prs_reviewed","review_turnaround_hours","review_spread","lead_proactiveness","lead_design","lead_stakeholder","lead_guidance"}
        assert per_member["b"]["prs_reviewed"][0] == 1
        assert per_member["b"]["review_turnaround_hours"][0] == 2
        assert per_member["b"]["collaborative_prs"][0] == 1
        assert per_member["tl"]["team_prs_reviewed"][0] == 1
        assert per_member["tl"]["review_spread"][0] == 0.5
        assert per_member["tl"]["lead_design"][0] == 2.5
        assert per_member["tl"]["lead_guidance"][1] == "too_few_respondents"
        assert db.execute("SELECT raw_value FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key='files_majority_owned'", (run_id,)).fetchone()[0] == 4
        assert db.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s)", (run_id, ["prs_reviewed","team_prs_reviewed"])).fetchone()[0] == 2
        assert all(not {"respondent_pk", "answer", "raw_answer", "email"}.intersection(evidence) for *_prefix, evidence in rows)

    # Same running run ID replaces only T4.3's keys; then a terminal replay is read-only.
    assert _run_asset(dagster_id, url).success
    with psycopg.connect(url) as db:
        assert db.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == 15
        db.execute("UPDATE horizon_ranking.ranking_runs SET status='scored' WHERE ranking_run_id=%s", (run_id,))
        before = db.execute("SELECT metric_key,raw_value,missing_reason,evidence FROM horizon_ranking.metric_values WHERE ranking_run_id=%s ORDER BY metric_key", (run_id,)).fetchall()
    terminal = _run_asset(dagster_id, url)
    assert terminal.success
    with psycopg.connect(url) as db:
        after = db.execute("SELECT metric_key,raw_value,missing_reason,evidence FROM horizon_ranking.metric_values WHERE ranking_run_id=%s ORDER BY metric_key", (run_id,)).fetchall()
        assert before == after


def test_t34_ingestion_to_real_t41_t42_t43_chain_uses_only_materialized_source_rows():
    url = _url()
    dagster_id, _unused_run_id, project, proof_id, url = _fixture(url, materialize_ranking=True)
    with psycopg.connect(url) as db:
        season_year = db.execute("SELECT season_year FROM horizon_gt_features.projects WHERE project_pk=%s", (project,)).fetchone()[0]
        assert db.execute("SELECT count(*) FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='survey'", (proof_id,)).fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM horizon_gt_features.survey_answers WHERE last_seen_fetch_run_id=%s", (proof_id,)).fetchone()[0] == 4
        assert db.execute("SELECT count(*) FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s", (dagster_id,)).fetchone()[0] == 0
    result = _run_source_to_t43_chain(
        dagster_id, url, season_year, persist_run=bool(os.getenv("T43_PERSIST_UI_RUN")))
    assert result.success
    checks = {row.check_name: row.passed for row in result.get_asset_check_evaluations()}
    assert checks.get("code_tenure_metric_integrity") is True
    assert checks.get("review_rating_metric_integrity") is True
    with psycopg.connect(url) as db:
        run_id = db.execute("SELECT ranking_run_id::text FROM horizon_ranking.ranking_runs WHERE dagster_run_id=%s", (result.run_id,)).fetchone()[0]
        ranked = db.execute("SELECT authentik_user_pk,role FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (run_id,)).fetchall()
        assert {user for user, _role in ranked} == {"a", "b", "c", "tl"}
        t43_rows = db.execute("SELECT authentik_user_pk,metric_key,raw_value,missing_reason,evidence FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s)", (run_id, ["prs_reviewed","review_turnaround_hours","collaborative_prs","eng_timeliness","eng_proactiveness","eng_design","eng_collaboration","team_prs_reviewed","review_spread","lead_proactiveness","lead_design","lead_stakeholder","lead_guidance"])).fetchall()
        assert len(t43_rows) == 28
        assert db.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key='files_majority_owned'", (run_id,)).fetchone()[0] == 4
        proof_event = next(event for event in result.get_asset_materialization_events()
                           if event.asset_key.to_user_string() == "horizon_ranking/review_and_rating_metrics")
        assert proof_event.event_specific_data.materialization.metadata["survey_source_proof_id"].value == proof_id


def test_t43_missing_survey_proof_fails_closed_before_metric_writes():
    url = _url()
    dagster_id, run_id, project, proof_id, _ = _fixture(url)
    with psycopg.connect(url) as db:
        db.execute("DELETE FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='survey'", (proof_id,))
    result = _run_asset(dagster_id, url)
    assert not result.success
    with psycopg.connect(url) as db:
        assert db.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s)", (run_id, ["prs_reviewed","team_prs_reviewed","eng_design","lead_design"])).fetchone()[0] == 0


def test_t43_survey_proof_selection_uses_frozen_ranking_season_and_preserves_rows_on_drift():
    url = _url()
    dagster_id, run_id, project, _proof_id, url = _fixture(url)
    assert _run_asset(dagster_id, url).success
    with psycopg.connect(url) as db:
        before = db.execute("SELECT authentik_user_pk,metric_key,raw_value,missing_reason,evidence FROM horizon_ranking.metric_values WHERE ranking_run_id=%s ORDER BY authentik_user_pk,metric_key", (run_id,)).fetchall()
        old_season = db.execute("SELECT season_year FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]
        new_season = old_season + 1
        db.execute("UPDATE horizon_gt_features.projects SET season_year=%s WHERE project_pk=%s", (new_season, project))
        db.execute("INSERT INTO horizon_gt_features.source_fetch_runs(dagster_run_id,source_key,season_type,season_year,retrieved_at,completed_at,status,row_counts,source_version) VALUES (%s,'survey','FALL',%s,now()+interval '1 day',now()+interval '1 day','complete',%s,'wrong-season-empty')", (f"wrong-season-{uuid4().hex}", new_season, Jsonb({"survey_rounds": 0, "survey_answers": 0})))
    result = _run_asset(dagster_id, url)
    assert not result.success
    with psycopg.connect(url) as db:
        after = db.execute("SELECT authentik_user_pk,metric_key,raw_value,missing_reason,evidence FROM horizon_ranking.metric_values WHERE ranking_run_id=%s ORDER BY authentik_user_pk,metric_key", (run_id,)).fetchall()
        assert before == after
    check_result = _run_metric_check(dagster_id, url)
    evaluations = check_result.get_asset_check_evaluations()
    assert len(evaluations) == 1 and evaluations[0].passed is False
    with psycopg.connect(url) as db:
        db.execute("UPDATE horizon_gt_features.projects SET season_year=%s WHERE project_pk=%s", (old_season, project))


def test_t43_latest_valid_empty_proof_suppresses_historical_survey_markers():
    url = _url()
    dagster_id, run_id, project, _old_proof, _ = _fixture(url)
    empty_proof = f"empty-{uuid4().hex}"
    with psycopg.connect(url) as db:
        db.execute("INSERT INTO horizon_gt_features.source_fetch_runs(dagster_run_id,source_key,season_type,season_year,retrieved_at,completed_at,status,row_counts,source_version) SELECT %s,'survey','FALL',season_year,now()+interval '1 day',now()+interval '1 day','complete',%s,'empty-fixture' FROM horizon_gt_features.projects WHERE project_pk=%s", (empty_proof, Jsonb({"survey_rounds": 0, "survey_answers": 0}), project))
    result = _run_asset(dagster_id, url)
    assert result.success
    with psycopg.connect(url) as db:
        values = {key: (value, reason) for key, value, reason in db.execute("SELECT metric_key,raw_value,missing_reason FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s) AND authentik_user_pk='b'", (run_id, ["eng_design"])).fetchall()}
        assert values["eng_design"] == (None, "no_ratings")
        event = next(event for event in result.get_asset_materialization_events() if event.asset_key.to_user_string() == "horizon_ranking/review_and_rating_metrics")
        assert event.event_specific_data.materialization.metadata["survey_source_proof_id"].value == empty_proof
