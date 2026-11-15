"""Disposable-Postgres integration for the real T4.5 Dagster assets."""

import json
import os
from datetime import date, datetime, timezone
from uuid import uuid4

import psycopg
import pytest
from pydantic import ValidationError
from dagster import AssetKey, DagsterInstance, Definitions, SourceAsset, asset
from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import Jsonb

from pipeline.assets.ranking_scores import (_published_read_models_match, _score_integrity_report,
    member_score_integrity, member_scores, publish_ranking, ranking_publication_integrity)
from pipeline.assets.persistence import feature_store_schema
from pipeline.assets import ranking_explanations as explanation_assets
from pipeline.assets.ranking_explanations import member_explanation_integrity, member_explanations
from pipeline.ranking.explanations import is_valid_stored
from pipeline.ranking.rubric import load_rubric
from pipeline.storage import PostgresResource
from conftest import validate_local_test_database

_T45_FIXTURE_TARGETS = {
    ("127.0.0.1", "55564", "horizon_t73_feature_fixture"),
    ("127.0.0.1", "55565", "horizon_t73_boss_fixture"),
    ("127.0.0.1", "55566", "horizon_t73_master_fixture"),

    ("127.0.0.1", "55549", "horizon_t69_feature_fixture"),
    ("127.0.0.1", "55550", "horizon_t69_boss_fixture"),
    ("127.0.0.1", "55551", "horizon_t69_master_fixture"),

    ("127.0.0.1", "55540", "horizon_t58_feature_fixture"),
    ("127.0.0.1", "55541", "horizon_t58_boss_fixture"),
    ("127.0.0.1", "55542", "horizon_t58_master_fixture"),

    ("127.0.0.1", "55470", "horizon_t53_feature_fixture"),
    ("127.0.0.1", "55471", "horizon_t53_boss_fixture"),
    ("127.0.0.1", "55472", "horizon_t53_master_fixture"),

    ("127.0.0.1", "55534", "horizon_t59_feature_fixture"),
    ("127.0.0.1", "55535", "horizon_t59_boss_fixture"),
    ("127.0.0.1", "55536", "horizon_t59_master_fixture"),

    ("127.0.0.1", "55525", "horizon_t46_feature_fixture"),
    ("127.0.0.1", "55526", "horizon_t46_boss_fixture"),
    ("127.0.0.1", "55527", "horizon_t46_master_fixture"),
    ("127.0.0.1", "55519", "horizon_t57_feature_fixture"),
    ("127.0.0.1", "55520", "horizon_t57_boss_fixture"),
    ("127.0.0.1", "55521", "horizon_t57_master_fixture"),
    ("127.0.0.1", "55495", "horizon_t44_feature_fixture"),
    ("127.0.0.1", "55496", "horizon_t44_boss_fixture"),
    ("127.0.0.1", "55497", "horizon_t44_master_fixture"),
    ("127.0.0.1", "55510", "horizon_t56_feature_fixture"),
    ("127.0.0.1", "55511", "horizon_t56_boss_fixture"),
    ("127.0.0.1", "55512", "horizon_t56_master_fixture"),
    ("127.0.0.1", "55513", "horizon_t65_feature_fixture"),
    ("127.0.0.1", "55514", "horizon_t65_boss_fixture"),
    ("127.0.0.1", "55515", "horizon_t65_master_fixture"),
    ("127.0.0.1", "55504", "horizon_t55_feature_fixture"),
    ("127.0.0.1", "55505", "horizon_t55_boss_fixture"),
    ("127.0.0.1", "55506", "horizon_t55_master_fixture"),
    ("127.0.0.1", "55488", "horizon_t43_feature_fixture"),
    ("127.0.0.1", "55489", "horizon_t43_boss_fixture"),
    ("127.0.0.1", "55490", "horizon_t43_master_fixture"),
    ("127.0.0.1", "55482", "horizon_t54_feature_fixture"),
    ("127.0.0.1", "55483", "horizon_t54_boss_fixture"),
    ("127.0.0.1", "55484", "horizon_t54_master_fixture"),
    ("127.0.0.1", "55464", "horizon_t45_feature_fixture"),
    ("127.0.0.1", "55465", "horizon_t45_boss_fixture"),
    ("127.0.0.1", "55466", "horizon_t45_master_fixture"),
}


def _validate_t45_fixture_database(value: str) -> None:
    """Validate effective fixture routing before any connection or schema work."""
    validate_local_test_database(value)
    params = conninfo_to_dict(value)
    effective_target = (params.get("host"), params.get("port"), params.get("dbname"))
    if effective_target not in _T45_FIXTURE_TARGETS:
        raise ValueError("T4.5 actual-fixture tests require an explicitly approved loopback actor fixture database.")


def _database() -> str:
    value = os.getenv("HORIZON_TEST_DATABASE_URL")
    if not value:
        pytest.skip("HORIZON_TEST_DATABASE_URL is not set")
    return value


def _seed_run(connection, dagster_id: str, *, suffix: str = "", season_year: int = 2026,
              duplicate_a_project: bool = False) -> tuple[str, str, dict]:
    loaded = load_rubric("v1")
    connection.execute("""INSERT INTO horizon_ranking.rubric_versions
        (rubric_version,definition,definition_sha256) VALUES (%s,%s,%s)
        ON CONFLICT (rubric_version) DO NOTHING""",
        (loaded.version,Jsonb(loaded.definition),loaded.sha256))
    run_id = connection.execute("""INSERT INTO horizon_ranking.ranking_runs
        (dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,
         source_runs,selection_evidence,status,snapshot_complete)
        VALUES (%s,'FALL',%s,%s,%s,'fixture-v1','{}','{}','running',true)
        RETURNING ranking_run_id::text""",
        (dagster_id,season_year,datetime(2026,11,8,18,tzinfo=timezone.utc),loaded.version)).fetchone()[0]
    fixture = json.loads((__import__("pathlib").Path(__file__).parent / "fixtures" / "ranking_worked_example.json").read_text())
    role = loaded.rubric.roles["engineer"]
    raw_inputs = fixture["members"]
    values = {}
    for member, metrics in raw_inputs.items():
        user_pk = f"{member}{suffix}"
        project_pk = f"project-x{suffix}"
        comparison = f"project:{project_pk}:engineer"
        connection.execute("""INSERT INTO horizon_ranking.ranked_members
            (ranking_run_id,authentik_user_pk,project_pk,role,display_name,role_title,project_name,
             comparison_group,tenure_semesters,window_start,window_end)
            VALUES (%s,%s,%s,'engineer',%s,NULL,'Project X',%s,%s,%s,%s)""",
            (run_id,user_pk,project_pk,member,comparison,
             metrics["tenure_semesters"],date(2026,8,31),date(2026,12,11)))
        values[(member,user_pk,project_pk)] = metrics
        for bucket in role.buckets:
            for metric in bucket.metrics:
                value = metrics[metric.key]
                raw, reason = (value["raw"],value["reason"]) if isinstance(value,dict) else (value,None)
                evidence = {"fixture": "worked-example"}
                if metric.key == "files_majority_owned" and member == "A":
                    evidence = {"repositories":["org/repo","leak@example.test"],
                                "run_ids":{"org/repo":"run-42","leak@example.test":"secret"},
                                "private":{"respondent_email":"private.sentinel@example.test",
                                           "answer":"private.sentinel@example.test"},
                                "contribution_rows":3}
                elif metric.key == "prs_reviewed" and member == "A":
                    evidence = {"pr_numbers":[12], "pr_refs":[
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://gitea.example/org/repo/pulls/12"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://gitea.example/org/repo/private.sentinel@example.test"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://gitea.example/org/repo/pulls/12%2Fprivate.sentinel%40example.test"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://private.sentinel@example.test@gitea.example/org/repo/pulls/12"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://gitea.example/other/repo/pulls/12"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://gitea.example/org/other/pulls/12"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://gitea.example/org/repo/pulls/99"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://gitea.example:99999/org/repo/pulls/12"},
                        {"organization":"org","repository":"repo","number":12,
                         "url":"https://[::1/org/repo/pulls/12"},
                    ]}
                connection.execute("""INSERT INTO horizon_ranking.metric_values
                    (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id,user_pk,project_pk,bucket.key,metric.key,raw,reason,Jsonb(evidence)))
    if duplicate_a_project:
        # A synthetic second membership for the same member exercises the actual
        # member_scores and publisher path across project-scoped comparison groups.
        member = "A"
        user_pk = f"{member}{suffix}"
        project_pk = f"project-y{suffix}"
        comparison = f"project:{project_pk}:engineer"
        metrics = values[(member, user_pk, f"project-x{suffix}")]
        connection.execute("""INSERT INTO horizon_ranking.ranked_members
            (ranking_run_id,authentik_user_pk,project_pk,role,display_name,role_title,project_name,
             comparison_group,tenure_semesters,window_start,window_end)
            VALUES (%s,%s,%s,'engineer',%s,NULL,'Project Y',%s,%s,%s,%s)""",
            (run_id,user_pk,project_pk,member,comparison,metrics["tenure_semesters"],date(2026,8,31),date(2026,12,11)))
        for bucket in role.buckets:
            for metric in bucket.metrics:
                value = metrics[metric.key]
                raw, reason = (value["raw"],value["reason"]) if isinstance(value,dict) else (value,None)
                connection.execute("""INSERT INTO horizon_ranking.metric_values
                    (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id,user_pk,project_pk,bucket.key,metric.key,raw,reason,Jsonb({"fixture":"multi-project-source"})))
    return run_id, f"project-x{suffix}", values


def test_real_publisher_returns_same_member_documents_for_multiple_projects():
    url = _database()
    schema_result = _run_schema_asset(url)
    assert schema_result.success
    dagster_id = str(uuid4())
    # Use a unique synthetic season so retained fixture history from another
    # test cannot be pulled into this publisher run's prior-season document read.
    season_year = 2200 + uuid4().int % 100_000
    suffix = f"multi{uuid4().hex[:6]}"
    with psycopg.connect(url) as connection:
        run_id, _, _ = _seed_run(connection, dagster_id, suffix=suffix, season_year=season_year,
                                 duplicate_a_project=True)
    result = _run_actual_assets(dagster_id, url)
    assert result.success
    with psycopg.connect(url) as connection:
        rows = connection.execute("""SELECT document FROM horizon_api.ranking_member_detail
            WHERE ranking_run_id=%s AND authentik_user_pk=%s ORDER BY project_pk""",
            (run_id, f"A{suffix}")).fetchall()
        documents = [row[0] for row in rows]
        assert [doc["member"]["projectPk"] for doc in documents] == [f"project-x{suffix}", f"project-y{suffix}"]
        assert documents[0]["overall"]["status"] == "ranked"
        assert documents[1]["overall"]["status"] == "group_too_small"
        assert documents[1]["overall"]["score"] is None
        assert documents[1]["overall"]["rankInGroup"] is None
        assert documents[1]["overall"]["rankedInGroup"] is None
        assert any(metric["missingReason"] for bucket in documents[0]["buckets"] for metric in bucket["metrics"])


def _run_actual_assets(dagster_id: str, url: str):
    resources = {"postgres":PostgresResource(database_url=url)}
    deps = [SourceAsset(AssetKey(["horizon_ranking","ranked_members"])),
            SourceAsset(AssetKey(["horizon_ranking","code_and_tenure_metrics"])),
            SourceAsset(AssetKey(["horizon_ranking","delivery_metrics"]))]
    assets = [*deps,member_scores,member_explanations,publish_ranking]
    definitions = Definitions(assets=assets,asset_checks=[member_explanation_integrity],resources=resources)
    job = definitions.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(resources=resources,instance=DagsterInstance.ephemeral(),
        run_id=dagster_id,raise_on_error=False)


def _run_schema_asset(url: str):
    resources = {"postgres": PostgresResource(database_url=url)}
    definitions = Definitions(assets=[feature_store_schema], resources=resources)
    job = definitions.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(op_selection=["feature_store_schema"], resources=resources,
                                  instance=DagsterInstance.ephemeral(), raise_on_error=False)


def _run_score_asset(dagster_id: str, url: str):
    assets = [SourceAsset(AssetKey(["horizon_ranking","ranked_members"])),
              SourceAsset(AssetKey(["horizon_ranking","code_and_tenure_metrics"])),
              SourceAsset(AssetKey(["horizon_ranking","delivery_metrics"])),member_scores]
    job = Definitions(assets=assets,resources={"postgres":PostgresResource(database_url=url)}).resolve_implicit_global_asset_job_def()
    return job.execute_in_process(op_selection=["horizon_ranking__member_scores"],
        instance=DagsterInstance.ephemeral(),run_id=dagster_id,raise_on_error=False)


def _run_explanations_only(dagster_id: str, url: str):
    @asset(key=AssetKey(["horizon_ranking", "member_scores"]))
    def materialized_test_member_scores() -> int:
        return 0
    assets = [materialized_test_member_scores, member_explanations]
    resources = {"postgres": PostgresResource(database_url=url)}
    definitions = Definitions(assets=assets, resources=resources)
    job = definitions.resolve_implicit_global_asset_job_def()
    # Include the fake score output in this fresh ephemeral instance so the
    # explanation body runs instead of failing while loading an absent pickle.
    return job.execute_in_process(op_selection=["*horizon_ranking__member_explanations"],
        resources=resources, instance=DagsterInstance.ephemeral(), run_id=dagster_id, raise_on_error=False)


def _run_publish_asset(dagster_id: str, url: str):
    # A test-only materialized input allows Dagster to execute the real publisher body
    # for an unscored database run instead of failing on an unavailable source IO.
    @asset(key=AssetKey(["horizon_ranking","member_scores"]))
    def materialized_test_member_scores() -> int:
        return 0
    @asset(key=AssetKey(["horizon_ranking","member_explanations"]))
    def materialized_test_member_explanations() -> int:
        return 0
    assets = [materialized_test_member_scores,materialized_test_member_explanations,publish_ranking]
    job = Definitions(assets=assets,resources={"postgres":PostgresResource(database_url=url)}).resolve_implicit_global_asset_job_def()
    return job.execute_in_process(op_selection=["*horizon_api__publish_ranking"],
        instance=DagsterInstance.ephemeral(),run_id=dagster_id,raise_on_error=False)


def test_real_dagster_scores_and_publishes_immutable_history_atomically():
    url = _database()
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    season_key = f"fixture{uuid4().hex[:6]}"
    # Preserve the rubric version's immutable hash across repeated invocations.
    dagster_a,dagster_b,dagster_failure = (str(uuid4()) for _ in range(3))
    season_year = 2200 + uuid4().int % 100_000
    with psycopg.connect(url) as connection:
        run_a, _, _ = _seed_run(connection,dagster_a,suffix=season_key,season_year=season_year)
        run_b, _, _ = _seed_run(connection,dagster_b,suffix=season_key,season_year=season_year)
        connection.execute("DROP TRIGGER IF EXISTS inject_t46_private_explanation ON horizon_ranking.member_scores")
        connection.execute("DROP FUNCTION IF EXISTS horizon_ranking.inject_t46_private_explanation()")
        connection.execute(f"""CREATE FUNCTION horizon_ranking.inject_t46_private_explanation() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN
              IF NEW.ranking_run_id='{run_a}'::uuid THEN
                NEW.explanation := jsonb_set(NEW.explanation,'{{summary}}','"Safe fixture summary"'::jsonb);
                NEW.explanation := jsonb_set(NEW.explanation,'{{bucket_notes,code_ownership}}','"Safe note"'::jsonb);
                NEW.explanation := NEW.explanation || jsonb_build_object(
                  'respondent_email','private.sentinel@example.test',
                  'raw_answers',jsonb_build_array('private.sentinel@example.test'),
                  'nested_private',jsonb_build_object('contact','private.sentinel@example.test'));
              END IF;
              RETURN NEW;
            END; $$""")
        connection.execute("""CREATE TRIGGER inject_t46_private_explanation BEFORE UPDATE OF explanation ON horizon_ranking.member_scores
            FOR EACH ROW EXECUTE FUNCTION horizon_ranking.inject_t46_private_explanation()""")
    result_a = _run_actual_assets(dagster_a,url)
    assert result_a.success
    assert result_a.run_id == dagster_a
    with psycopg.connect(url) as connection:
        connection.execute("DROP TRIGGER inject_t46_private_explanation ON horizon_ranking.member_scores")
        connection.execute("DROP FUNCTION horizon_ranking.inject_t46_private_explanation()")
        pub_a = connection.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",(season_year,)).fetchone()
        assert pub_a == (run_a,None)
        assert connection.execute("SELECT status FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",(run_a,)).fetchone()[0] == "published"
        stored_explanations = connection.execute(
            "SELECT authentik_user_pk,explanation FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
            (run_a,),
        ).fetchall()
        assert len(stored_explanations) == 4
        assert all(value["requested_model"] and value["input_sha256"] and value["prompt_version"] == "explain-v1"
                   for _, value in stored_explanations)
        assert all(is_valid_stored(value, bucket_keys={"code_ownership", "delivery", "consistency", "review_collaboration", "peer_ratings", "club_engagement"})
                   for _, value in stored_explanations)
        explanation_event = next(event for event in result_a.get_asset_materialization_events()
                                 if event.asset_key.to_user_string() == "horizon_ranking/member_explanations")
        explanation_metadata = explanation_event.event_specific_data.materialization.metadata
        assert explanation_metadata["provider_calls"].value == 0
        assert explanation_metadata["fallback_rows"].value == 4
        detail_a = connection.execute("SELECT document FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s AND authentik_user_pk=%s",(run_a,f"A{season_key}")).fetchone()[0]
        encoded = json.dumps(detail_a,sort_keys=True)
        assert "private.sentinel@example.test" not in encoded
        assert "leak@example.test" not in encoded
        pr_metric = next(metric for bucket in detail_a["buckets"] for metric in bucket["metrics"]
                         if metric["key"] == "prs_reviewed")
        assert pr_metric["evidence"] == {"pr_numbers":[12], "pr_refs":[
            {"organization":"org","repository":"repo","number":12,
             "url":"https://gitea.example/org/repo/pulls/12"},
        ]}
        assert "private.sentinel" not in json.dumps(pr_metric["evidence"])
        assert detail_a["explanation"]["summary"] == "Safe fixture summary"
        assert detail_a["buckets"][0]["note"] == "Safe note"
        assert set(detail_a["explanation"]) == {"summary", "dataGaps", "model", "generated"}
        assert "input_sha256" not in json.dumps(detail_a["explanation"])
        assert "requested_model" not in json.dumps(detail_a["explanation"])
        assert "generated_at" not in json.dumps(detail_a["explanation"])
        assert detail_a["history"][-1]["rankingRunId"] == run_a
        assert _published_read_models_match(connection,run_a)[0]
        connection.execute("SAVEPOINT t45_identity_check")
        connection.execute("UPDATE horizon_api.ranking_leaderboard SET authentik_user_pk='tampered-member' WHERE ranking_run_id=%s AND authentik_user_pk=%s",(run_a,f"A{season_key}"))
        assert not _published_read_models_match(connection,run_a)[0]
        connection.execute("ROLLBACK TO SAVEPOINT t45_identity_check")
        connection.execute("UPDATE horizon_api.ranking_member_detail SET document=jsonb_set(document,'{member,userPk}','\"tampered-member\"') WHERE ranking_run_id=%s AND authentik_user_pk=%s",(run_a,f"A{season_key}"))
        assert not _published_read_models_match(connection,run_a)[0]
        connection.execute("ROLLBACK TO SAVEPOINT t45_identity_check")
        connection.execute("RELEASE SAVEPOINT t45_identity_check")
        ledger_a = connection.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(run_a,)).fetchone()[0]
    result_b = _run_actual_assets(dagster_b,url)
    assert result_b.success
    assert result_b.run_id == dagster_b
    explanation_event_b = next(event for event in result_b.get_asset_materialization_events()
                               if event.asset_key.to_user_string() == "horizon_ranking/member_explanations")
    explanation_metadata_b = explanation_event_b.event_specific_data.materialization.metadata
    assert explanation_metadata_b["provider_calls"].value == 0
    assert explanation_metadata_b["cache_rows"].value == 4
    with psycopg.connect(url) as connection:
        origins_a = connection.execute(
            "SELECT authentik_user_pk,explanation->>'model',explanation->>'generated_at' FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
            (run_a,),
        ).fetchall()
        origins_b = connection.execute(
            "SELECT authentik_user_pk,explanation->>'model',explanation->>'generated_at' FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
            (run_b,),
        ).fetchall()
        assert origins_b == origins_a
    print(f"T4.5 feature-suite actual Dagster IDs: A={result_a.run_id}, B={result_b.run_id}")
    with psycopg.connect(url) as connection:
        pub_b = connection.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",(season_year,)).fetchone()
        assert pub_b == (run_b,run_a)
        doc_b = connection.execute("SELECT document FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s AND authentik_user_pk=%s",(run_b,f"A{season_key}")).fetchone()[0]
        assert [row["rankingRunId"] for row in doc_b["history"]] == [run_a,run_b]
        assert doc_b["overall"]["rankedInGroup"] == 4
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s",(run_b,)).fetchone()[0] == 4
        ledger_b = connection.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(run_b,)).fetchone()[0]
        assert ledger_b >= ledger_a
        # A retry is read-only and cannot rewind the pointer or change immutable timestamps.
        retry_a = _run_actual_assets(dagster_a,url)
        assert retry_a.success
        assert connection.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",(season_year,)).fetchone() == (run_b,run_a)
        assert connection.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(run_a,)).fetchone()[0] == ledger_a
    with psycopg.connect(url) as connection:
        connection.execute("UPDATE horizon_ranking.ranking_runs SET is_final=true,finalized_by='fixture',finalized_at=now() WHERE ranking_run_id=%s",(run_b,))
    final_retry = _run_actual_assets(dagster_b,url)
    assert final_retry.success
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",(season_year,)).fetchone() == (run_b,run_a)
        # Force a real SQL failure after leaderboard inserts have started.
        run_c, _, _ = _seed_run(connection,dagster_failure,suffix=season_key,season_year=season_year)
        connection.execute("""CREATE FUNCTION horizon_api.reject_t45_detail() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.ranking_run_id = '%s'::uuid THEN RAISE EXCEPTION 'injected publish failure'; END IF; RETURN NEW; END; $$""" % run_c)
        connection.execute("""CREATE TRIGGER reject_t45_detail BEFORE INSERT ON horizon_api.ranking_member_detail
            FOR EACH ROW EXECUTE FUNCTION horizon_api.reject_t45_detail()""")
    failed = _run_actual_assets(dagster_failure,url)
    assert not failed.success
    with psycopg.connect(url) as connection:
        connection.execute("DROP TRIGGER reject_t45_detail ON horizon_api.ranking_member_detail")
        connection.execute("DROP FUNCTION horizon_api.reject_t45_detail()")
        assert connection.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",(season_year,)).fetchone() == (run_b,run_a)
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s",(run_c,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s",(run_c,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(run_c,)).fetchone()[0] == 0
        assert connection.execute("SELECT status FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",(run_c,)).fetchone()[0] == "failed"


def test_boolean_bucket_score_stops_before_explanation_provider_or_write(monkeypatch):
    url = _database()
    PostgresResource(database_url=url).ensure_schema()
    dagster_id = str(uuid4())
    season_year = 2200 + uuid4().int % 100_000
    with psycopg.connect(url) as connection:
        run_id, _, _ = _seed_run(connection, dagster_id, suffix=f"bool-{uuid4().hex[:6]}", season_year=season_year)
    scored = _run_score_asset(dagster_id, url)
    assert scored.success
    with psycopg.connect(url) as connection:
        row = connection.execute(
            "SELECT buckets,overall_score,coverage FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk LIMIT 1",
            (run_id,),
        ).fetchone()
        bucket_key = next(iter(row[0]))
        connection.execute(
            "UPDATE horizon_ranking.member_scores SET buckets=jsonb_set(buckets,ARRAY[%s,'score'],'true'::jsonb) WHERE ranking_run_id=%s AND authentik_user_pk=(SELECT authentik_user_pk FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk LIMIT 1)",
            (bucket_key, run_id, run_id),
        )
        before = connection.execute(
            "SELECT overall_score,coverage,status,explanation FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
            (run_id,),
        ).fetchall()
        definition = connection.execute(
            "SELECT definition FROM horizon_ranking.rubric_versions WHERE rubric_version='v1'"
        ).fetchone()[0]
        from pipeline.ranking.rubric import Rubric
        from pipeline.assets.ranking_explanations import _build_member_inputs
        with pytest.raises(ValidationError, match="numeric explanation input"):
            _build_member_inputs(connection, run_id, Rubric.model_validate(definition))

    calls = []
    monkeypatch.setattr(explanation_assets, "explain_many", lambda *args, **kwargs: calls.append(1))
    explained = _run_explanations_only(dagster_id, url)
    assert not explained.success
    failure_messages = [event.event_specific_data.error.message for event in explained.get_step_failure_events()]
    assert any("T4.6 explanation materialization failed" in message for message in failure_messages)
    assert calls == []
    with psycopg.connect(url) as connection:
        after = connection.execute(
            "SELECT overall_score,coverage,status,explanation FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
            (run_id,),
        ).fetchall()
    assert after == before


def test_corrupt_explanation_hash_blocks_job_and_direct_publisher_atomically():
    url = _database()
    PostgresResource(database_url=url).ensure_schema()
    dagster_id = str(uuid4())
    season_year = 2200 + uuid4().int % 100_000
    prior_pointer = f"preserved-{uuid4()}"
    prior_as_of = datetime(2026, 11, 1, tzinfo=timezone.utc)
    prior_published = datetime(2026, 11, 2, tzinfo=timezone.utc)
    with psycopg.connect(url) as connection:
        run_id, _, _ = _seed_run(connection, dagster_id, suffix=f"hash-{uuid4().hex[:6]}", season_year=season_year)
        connection.execute(
            """INSERT INTO horizon_api.publications
                 (domain,season_type,season_year,run_id,as_of,published_at)
               VALUES ('ranking','FALL',%s,%s,%s,%s)""",
            (season_year, prior_pointer, prior_as_of, prior_published),
        )
        connection.execute("DROP TRIGGER IF EXISTS corrupt_t46_explanation_hash ON horizon_ranking.member_scores")
        connection.execute("DROP FUNCTION IF EXISTS horizon_ranking.corrupt_t46_explanation_hash()")
        connection.execute(
            """CREATE FUNCTION horizon_ranking.corrupt_t46_explanation_hash() RETURNS trigger
               LANGUAGE plpgsql AS $$ BEGIN
                 NEW.explanation := jsonb_set(NEW.explanation, '{input_sha256}', to_jsonb(repeat('0',64)));
                 RETURN NEW;
               END; $$"""
        )
        connection.execute(
            """CREATE TRIGGER corrupt_t46_explanation_hash BEFORE UPDATE OF explanation
               ON horizon_ranking.member_scores FOR EACH ROW
               EXECUTE FUNCTION horizon_ranking.corrupt_t46_explanation_hash()"""
        )
    try:
        complete_job = _run_actual_assets(dagster_id, url)
        assert not complete_job.success
        materialized_keys = {
            event.asset_key.to_user_string()
            for event in complete_job.get_asset_materialization_events()
        }
        assert "horizon_api/publish_ranking" not in materialized_keys
        with psycopg.connect(url) as connection:
            connection.execute("DROP TRIGGER corrupt_t46_explanation_hash ON horizon_ranking.member_scores")
            connection.execute("DROP FUNCTION horizon_ranking.corrupt_t46_explanation_hash()")
            assert connection.execute(
                "SELECT run_id,as_of,published_at FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",
                (season_year,),
            ).fetchone() == (prior_pointer, prior_as_of, prior_published)
            assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == 0
            assert connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == 0
            assert connection.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s", (run_id,)).fetchone()[0] == 0
            assert connection.execute("SELECT status FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == "scored"

        # A direct publisher subset does not depend on the asset check; its
        # transaction must independently reject the same corrupted provenance.
        direct = _run_publish_asset(dagster_id, url)
        assert not direct.success
        with psycopg.connect(url) as connection:
            assert connection.execute(
                "SELECT run_id,as_of,published_at FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",
                (season_year,),
            ).fetchone() == (prior_pointer, prior_as_of, prior_published)
            assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == 0
            assert connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == 0
            assert connection.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s", (run_id,)).fetchone()[0] == 0
    finally:
        with psycopg.connect(url) as connection:
            connection.execute("DROP TRIGGER IF EXISTS corrupt_t46_explanation_hash ON horizon_ranking.member_scores")
            connection.execute("DROP FUNCTION IF EXISTS horizon_ranking.corrupt_t46_explanation_hash()")
            connection.execute("DELETE FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s", (season_year,))


def test_empty_publish_and_unscored_publish_refusal():
    url = _database()
    postgres = PostgresResource(database_url=url)
    postgres.ensure_schema()
    empty_id,unscored_id = (str(uuid4()) for _ in range(2))
    season_year = 2200 + uuid4().int % 100_000
    with psycopg.connect(url) as connection:
        empty_run,_,_ = _seed_run(connection,empty_id,season_year=season_year)
        connection.execute("DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",(empty_run,))
        unscored_run,_,_ = _seed_run(connection,unscored_id,season_year=season_year+1)
        connection.execute("DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",(unscored_run,))
    empty = _run_actual_assets(empty_id,url)
    assert empty.success
    refused = _run_publish_asset(unscored_id,url)
    assert not refused.success
    failure_messages = [event.event_specific_data.error.message for event in refused.get_step_failure_events()]
    assert any("Only a scored, non-final new ranking run may be published." in message for message in failure_messages)
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=%s",(season_year,)).fetchone()[0] == empty_run
        assert connection.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(empty_run,)).fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s",(empty_run,)).fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s",(empty_run,)).fetchone()[0] == 0
        assert connection.execute("SELECT status FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",(unscored_run,)).fetchone()[0] == "running"
        assert connection.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(unscored_run,)).fetchone()[0] == 0


def test_member_score_integrity_detects_missing_rows_and_rank_tampering():
    url = _database()
    PostgresResource(database_url=url).ensure_schema()
    dagster_id = str(uuid4())
    with psycopg.connect(url) as connection:
        run_id,_,_ = _seed_run(connection,dagster_id,suffix=f"tamper{uuid4().hex[:6]}")
    scored = _run_score_asset(dagster_id,url)
    assert scored.success
    with psycopg.connect(url) as connection:
        clean = _score_integrity_report(connection,run_id)
        assert clean["member_rows"] == clean["score_rows"] == 4
        assert clean["integrity_violations"] == 0
        connection.execute("SAVEPOINT t45_missing_score")
        connection.execute("DELETE FROM horizon_ranking.member_scores WHERE ranking_run_id=%s AND authentik_user_pk LIKE 'A%%'",(run_id,))
        missing = _score_integrity_report(connection,run_id)
        assert missing["missing_scores"] == 1 and missing["integrity_violations"] > 0
        connection.execute("ROLLBACK TO SAVEPOINT t45_missing_score")
        connection.execute("RELEASE SAVEPOINT t45_missing_score")
        connection.execute("SAVEPOINT t45_bad_rank")
        connection.execute("UPDATE horizon_ranking.member_scores SET rank_in_group=rank_in_group+1 WHERE ranking_run_id=%s AND authentik_user_pk LIKE 'A%%'",(run_id,))
        bad_rank = _score_integrity_report(connection,run_id)
        assert bad_rank["bad_ranks"] > 0 and bad_rank["integrity_violations"] > 0
        connection.execute("ROLLBACK TO SAVEPOINT t45_bad_rank")
        connection.execute("RELEASE SAVEPOINT t45_bad_rank")


def test_scored_retry_does_not_recalculate_after_metric_source_mutation():
    url = _database()
    PostgresResource(database_url=url).ensure_schema()
    dagster_id = str(uuid4())
    with psycopg.connect(url) as connection:
        run_id,_,_ = _seed_run(connection,dagster_id,suffix=f"retry{uuid4().hex[:6]}")
    first = _run_score_asset(dagster_id,url)
    assert first.success
    with psycopg.connect(url) as connection:
        before = connection.execute("""SELECT percentile FROM horizon_ranking.metric_values
            WHERE ranking_run_id=%s AND authentik_user_pk LIKE 'A%%' AND metric_key='files_majority_owned'""",(run_id,)).fetchone()[0]
        connection.execute("""UPDATE horizon_ranking.metric_values SET raw_value=raw_value+10000
            WHERE ranking_run_id=%s AND metric_key='files_majority_owned'""",(run_id,))
    retry = _run_score_asset(dagster_id,url)
    assert retry.success
    with psycopg.connect(url) as connection:
        after = connection.execute("""SELECT percentile FROM horizon_ranking.metric_values
            WHERE ranking_run_id=%s AND authentik_user_pk LIKE 'A%%' AND metric_key='files_majority_owned'""",(run_id,)).fetchone()[0]
        assert after == before


def test_explanation_write_rollback_and_terminal_replay_are_read_only():
    url = _database()
    PostgresResource(database_url=url).ensure_schema()
    dagster_id = str(uuid4())
    season_year = 2200 + uuid4().int % 100_000
    with psycopg.connect(url) as connection:
        run_id, _, _ = _seed_run(connection, dagster_id, suffix=f"t46rollback{uuid4().hex[:5]}", season_year=season_year)
    scored = _run_score_asset(dagster_id, url)
    assert scored.success
    with psycopg.connect(url) as connection:
        connection.execute("DROP TRIGGER IF EXISTS reject_t46_explanation ON horizon_ranking.member_scores")
        connection.execute("DROP FUNCTION IF EXISTS horizon_ranking.reject_t46_explanation()")
        connection.execute("DROP SEQUENCE IF EXISTS horizon_ranking.t46_reject_explanation_attempts")
        connection.execute("CREATE SEQUENCE horizon_ranking.t46_reject_explanation_attempts START WITH 1")
        connection.execute(f"""CREATE FUNCTION horizon_ranking.reject_t46_explanation() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN
              IF NEW.ranking_run_id='{run_id}'::uuid THEN
                PERFORM nextval('horizon_ranking.t46_reject_explanation_attempts');
                IF NEW.authentik_user_pk LIKE 'B%%'
                THEN RAISE EXCEPTION 'injected explanation write failure'; END IF;
              END IF;
              RETURN NEW;
            END; $$""")
        connection.execute("""CREATE TRIGGER reject_t46_explanation BEFORE UPDATE OF explanation ON horizon_ranking.member_scores
            FOR EACH ROW EXECUTE FUNCTION horizon_ranking.reject_t46_explanation()""")
    rejected = _run_explanations_only(dagster_id, url)
    assert not rejected.success
    failure_messages = [event.event_specific_data.error.message for event in rejected.get_step_failure_events()]
    assert any("T4.6 explanation materialization failed" in message for message in failure_messages)
    with psycopg.connect(url) as connection:
        assert connection.execute(
            "SELECT last_value,is_called FROM horizon_ranking.t46_reject_explanation_attempts"
        ).fetchone() == (2, True)
        assert connection.execute(
            "SELECT count(*) FROM horizon_ranking.member_scores WHERE ranking_run_id=%s AND explanation IS NOT NULL",
            (run_id,),
        ).fetchone()[0] == 0
        connection.execute("DROP TRIGGER reject_t46_explanation ON horizon_ranking.member_scores")
        connection.execute("DROP FUNCTION horizon_ranking.reject_t46_explanation()")
        connection.execute("DROP SEQUENCE horizon_ranking.t46_reject_explanation_attempts")
    published = _run_actual_assets(dagster_id, url)
    assert published.success
    with psycopg.connect(url) as connection:
        assert connection.execute("SELECT status FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] == "published"
        before = connection.execute(
            "SELECT authentik_user_pk,explanation FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
            (run_id,),
        ).fetchall()
    replay = _run_actual_assets(dagster_id, url)
    assert replay.success
    event = next(event for event in replay.get_asset_materialization_events()
                 if event.asset_key.to_user_string() == "horizon_ranking/member_explanations")
    metadata = event.event_specific_data.materialization.metadata
    assert metadata["provider_calls"].value == 0
    assert metadata["retry"].value == "read-only terminal verification"
    with psycopg.connect(url) as connection:
        after = connection.execute(
            "SELECT authentik_user_pk,explanation FROM horizon_ranking.member_scores WHERE ranking_run_id=%s ORDER BY authentik_user_pk",
            (run_id,),
        ).fetchall()
        assert after == before


def test_actual_fixture_contract_has_private_evidence_sentinel_only_in_private_rows():
    """Run this against a separate explicitly registered actor fixture cluster only."""
    url = os.getenv("T45_FIXTURE_DATABASE_URL")
    if not url:
        pytest.skip("T45_FIXTURE_DATABASE_URL is unset; set it to an explicitly approved actor fixture pair.")
    _validate_t45_fixture_database(url)
    postgres = PostgresResource(database_url=url)
    with psycopg.connect(url) as connection:
        connection.execute("""DO $$ BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='anon') THEN CREATE ROLE anon; END IF;
            END $$""")
    postgres.ensure_schema()
    dagster_id = str(uuid4())
    with psycopg.connect(url) as connection:
        # Keep the real fixture season API-selectable for a follow-up read check.
        run_id, _, _ = _seed_run(connection,dagster_id,suffix=f"fixture{uuid4().hex[:6]}",season_year=2026)
    result = _run_actual_assets(dagster_id,url)
    assert result.success
    assert result.run_id == dagster_id
    print(f"T4.5 actual-fixture Dagster ID: {result.run_id}")
    with psycopg.connect(url,autocommit=True) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s",(run_id,)).fetchone()[0] == 4
        connection.execute("SET ROLE anon")
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s",(run_id,)).fetchone()[0] == 4
        assert connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s",(run_id,)).fetchone()[0] == 4
        assert connection.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(run_id,)).fetchone()[0] == 1
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("SELECT count(*) FROM horizon_ranking.metric_values").fetchone()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("SELECT count(*) FROM horizon_gt_features.project_members").fetchone()


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55470/horizon_t53_feature_fixture",
    "postgresql://postgres@127.0.0.1:55471/horizon_t53_boss_fixture",
    "postgresql://postgres@127.0.0.1:55472/horizon_t53_master_fixture",

    "postgresql://postgres@127.0.0.1:55534/horizon_t59_feature_fixture",
    "postgresql://postgres@127.0.0.1:55535/horizon_t59_boss_fixture",
    "postgresql://postgres@127.0.0.1:55536/horizon_t59_master_fixture",

    "postgresql://postgres@127.0.0.1:55525/horizon_t46_feature_fixture",
    "postgresql://postgres@127.0.0.1:55526/horizon_t46_boss_fixture",
    "postgresql://postgres@127.0.0.1:55527/horizon_t46_master_fixture",
    "postgresql://postgres@127.0.0.1:55519/horizon_t57_feature_fixture",
    "postgresql://postgres@127.0.0.1:55520/horizon_t57_boss_fixture",
    "postgresql://postgres@127.0.0.1:55521/horizon_t57_master_fixture",
    "postgresql://postgres@127.0.0.1:55488/horizon_t43_feature_fixture",
    "postgresql://postgres@127.0.0.1:55489/horizon_t43_boss_fixture",
    "postgresql://postgres@127.0.0.1:55490/horizon_t43_master_fixture",
    "postgresql://postgres@127.0.0.1:55482/horizon_t54_feature_fixture",
    "postgresql://postgres@127.0.0.1:55483/horizon_t54_boss_fixture",
    "postgresql://postgres@127.0.0.1:55484/horizon_t54_master_fixture",
    "postgresql://postgres@127.0.0.1:55464/horizon_t45_feature_fixture",
    "postgresql://postgres@127.0.0.1:55465/horizon_t45_boss_fixture",
    "postgresql://postgres@127.0.0.1:55466/horizon_t45_master_fixture",
])
def test_t45_actual_fixture_guard_accepts_registered_pairs_without_connecting(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Guard validation must not connect."))
    _validate_t45_fixture_database(dsn)


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55482/horizon_t54_feature_fixture",
    "postgresql://postgres@127.0.0.1:55483/horizon_t54_boss_fixture",
    "postgresql://postgres@127.0.0.1:55484/horizon_t54_master_fixture",
])
def test_t45_actual_fixture_guard_accepts_registered_t54_pairs_without_connecting(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Guard validation must not connect."))
    _validate_t45_fixture_database(dsn)


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55461/horizon_t45_feature",
    "postgresql://postgres@127.0.0.1:55462/horizon_t45_boss",
    "postgresql://postgres@127.0.0.1:55463/horizon_t45_master",
    "postgresql://postgres@127.0.0.1:55467/horizon_t53_feature_fixture",
    "postgresql://postgres@127.0.0.1:55482/horizon_t54_master_fixture",
    "postgresql://postgres@127.0.0.1:55465/horizon_t45_boss_fixture?host=remote.example",
    "postgresql://postgres@127.0.0.1:55465/horizon_t45_boss_fixture?hostaddr=192.0.2.1",
])
def test_t45_actual_fixture_guard_rejects_nonfixture_or_rerouted_pairs_without_connecting(monkeypatch, dsn):
    calls = []
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: calls.append(a))
    with pytest.raises(ValueError):
        _validate_t45_fixture_database(dsn)
    assert calls == []


@pytest.mark.parametrize("dsn", [
    "postgresql://postgres@127.0.0.1:55470/horizon_t53_boss_fixture",
    "postgresql://postgres@127.0.0.1:55471/horizon_t53_master_fixture",
])
def test_t53_t45_fixture_rejects_crossed_actor_pair_without_connecting(monkeypatch, dsn):
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: pytest.fail("Must not connect"))
    with pytest.raises(ValueError):
        _validate_t45_fixture_database(dsn)
