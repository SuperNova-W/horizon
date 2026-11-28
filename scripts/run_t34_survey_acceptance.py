"""End-to-end T3.4 acceptance, invoked by the loopback People Portal harness."""
from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

from dagster import materialize
import psycopg


def main() -> None:
    # The People Portal Python SDK lives in the TechOps repository.
    sdk = os.environ.get("PEOPLEPORTAL_SDK_PATH") or str(
        Path(__file__).resolve().parents[2] / "peopleportal/sdk/python/src")
    sys.path.insert(0, sdk)
    from peopleportal_sdk import ApiClient, Configuration
    from peopleportal_sdk.api.horizon_api import HorizonApi
    from pipeline.assets.survey import PeoplePortalClient
    from pipeline.database_target_guard import validate_local_test_database
    from pipeline.definitions import feature_store_schema, persist_survey_responses, survey_responses
    from pipeline.storage import PostgresResource

    origin = os.environ["T34_PEOPLEPORTAL_ORIGIN"]
    token = os.environ["T34_SERVICE_TOKEN"]
    database_url = os.environ.get("HORIZON_DATABASE_URL", "")
    test_database_url = os.environ.get("HORIZON_TEST_DATABASE_URL", "")
    actor = os.environ.get("T34_DATABASE_ACTOR", "")
    parsed_origin = urlsplit(origin)
    if (parsed_origin.scheme != "http" or parsed_origin.hostname != "127.0.0.1" or
        parsed_origin.port is None or parsed_origin.username or parsed_origin.password or
        parsed_origin.query or parsed_origin.fragment):
        raise RuntimeError("T3.4 acceptance only permits its actual loopback People Portal origin.")
    pg_targets = {
        "t34Feature": "postgresql://postgres@127.0.0.1:55473/horizon_t34_feature",
        "t34Boss": "postgresql://postgres@127.0.0.1:55474/horizon_t34_boss",
        "t34Master": "postgresql://postgres@127.0.0.1:55475/horizon_t34_master",
    }
    mongo_actors = {"t34Feature": "t34Feature", "t34Boss": "t34Boss", "t34Master": "t34Master"}
    if (actor not in pg_targets or database_url != pg_targets[actor]
            or test_database_url != database_url
            or os.environ.get("PEOPLEPORTAL_SURVEY_SUBMISSION_TEST_TARGET") != mongo_actors[actor]):
        raise RuntimeError(f"T3.4 actor mismatch: actor={actor!r}, target={os.environ.get('PEOPLEPORTAL_SURVEY_SUBMISSION_TEST_TARGET')!r}, db_match={database_url == pg_targets.get(actor)}, test_db_match={test_database_url == database_url}.")
    from psycopg.conninfo import conninfo_to_dict
    try:
        validate_local_test_database(database_url, allowed_targets={
            ("55473", "horizon_t34_feature"), ("55474", "horizon_t34_boss"), ("55475", "horizon_t34_master")})
        params = conninfo_to_dict(database_url)
    except Exception as exc:
        raise RuntimeError("T3.4 acceptance rejected the PostgreSQL actor URI before connecting.") from exc
    parsed_db = urlsplit(database_url)
    if (params.get("user") != "postgres" or params.get("host") != "127.0.0.1"
            or params.get("port") != str(parsed_db.port) or params.get("dbname") != parsed_db.path.lstrip("/")
            or parsed_db.username != "postgres" or parsed_db.password or parsed_db.query or parsed_db.fragment):
        raise RuntimeError("T3.4 acceptance requires a credential-free exact loopback URI.")
    api = HorizonApi(ApiClient(Configuration(host=origin)))
    print("Calling generated People Portal SDK...", flush=True)
    generated = api.get_survey_responses(season_type="FALL", season_year=2026,
                                         _request_timeout=10,
                                         _headers={"Authorization": f"Bearer {token}"})
    print("Generated SDK export received.", flush=True)
    generated_dict = generated.to_dict()
    assert generated_dict["rounds"] and generated_dict["responses"], "T3.3 HTTP submissions must appear in generated SDK export"
    assert all("respondentRole" in row and row["respondentRole"] for row in generated_dict["responses"])

    peopleportal = PeoplePortalClient(base_url=origin, service_token=token, timeout_seconds=10)
    validated = peopleportal.get_survey_responses("FALL", 2026)
    print("PeoplePortalClient export validated.", flush=True)
    assert len(validated["responses"]) == len(generated_dict["responses"])
    result = materialize(
        [feature_store_schema, survey_responses, persist_survey_responses],
        resources={"peopleportal": peopleportal, "postgres": PostgresResource(database_url=database_url)},
        run_config={"ops": {"horizon_gt_features__survey_responses": {"config": {"season_type": "FALL", "season_year": 2026}}}},
    )
    print("Registered Dagster assets materialized.", flush=True)
    assert result.success, result
    run_id = result.run_id
    with psycopg.connect(database_url) as connection:
        rounds = connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE last_seen_fetch_run_id=%s", (run_id,)).fetchone()[0]
        answers = connection.execute("SELECT count(*) FROM horizon_gt_features.survey_answers WHERE last_seen_fetch_run_id=%s", (run_id,)).fetchone()[0]
        proof = connection.execute("SELECT row_counts FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key='survey'", (run_id,)).fetchone()
    assert rounds == len(validated["rounds"]) and answers == len(validated["responses"])
    assert proof and proof[0] == {"survey_rounds": rounds, "survey_answers": answers}
    with psycopg.connect(database_url) as connection:
        totals_after_first = (
            connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds").fetchone()[0],
            connection.execute("SELECT count(*) FROM horizon_gt_features.survey_answers").fetchone()[0],
        )
    retry = materialize(
        [feature_store_schema, survey_responses, persist_survey_responses],
        resources={"peopleportal": peopleportal, "postgres": PostgresResource(database_url=database_url)},
        run_config={"ops": {"horizon_gt_features__survey_responses": {"config": {"season_type": "FALL", "season_year": 2026}}}},
    )
    assert retry.success, retry
    with psycopg.connect(database_url) as connection:
        assert (connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds").fetchone()[0],
                connection.execute("SELECT count(*) FROM horizon_gt_features.survey_answers").fetchone()[0]) == totals_after_first
    print(f"T3.4 actual HTTP -> generated SDK -> PeoplePortalClient -> registered Dagster assets -> PostgreSQL passed: runs={run_id},{retry.run_id}, rounds={rounds}, answers={answers}, proof={proof[0]}; SQL reingestion was idempotent")


if __name__ == "__main__":
    main()
