"""End-to-end T3.4 acceptance, invoked by the loopback People Portal harness."""
from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

from dagster import materialize
import psycopg


def main() -> None:
    root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(root / "peopleportal/sdk/python/src"))
    from peopleportal_sdk import ApiClient, Configuration
    from peopleportal_sdk.api.horizon_api import HorizonApi
    from pipeline.assets.survey import PeoplePortalClient
    from pipeline.definitions import feature_store_schema, persist_survey_responses, survey_responses
    from pipeline.storage import PostgresResource

    origin = os.environ["T34_PEOPLEPORTAL_ORIGIN"]
    token = os.environ["T34_SERVICE_TOKEN"]
    database_url = os.environ["HORIZON_DATABASE_URL"]
    parsed_origin = urlsplit(origin)
    if (parsed_origin.scheme != "http" or parsed_origin.hostname != "127.0.0.1" or
        parsed_origin.port is None or parsed_origin.username or parsed_origin.password or
        parsed_origin.query or parsed_origin.fragment):
        raise RuntimeError("T3.4 acceptance only permits its actual loopback People Portal origin.")
    if database_url != "postgresql://postgres@127.0.0.1:55473/horizon_t34_feature":
        raise RuntimeError("T3.4 acceptance only permits the registered feature PostgreSQL actor pair.")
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
    with psycopg.connect(database_url) as connection:
        baseline_rounds = connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds").fetchone()[0]
        baseline_answers = connection.execute("SELECT count(*) FROM horizon_gt_features.survey_answers").fetchone()[0]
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
    retry = materialize(
        [feature_store_schema, survey_responses, persist_survey_responses],
        resources={"peopleportal": peopleportal, "postgres": PostgresResource(database_url=database_url)},
        run_config={"ops": {"horizon_gt_features__survey_responses": {"config": {"season_type": "FALL", "season_year": 2026}}}},
    )
    assert retry.success, retry
    with psycopg.connect(database_url) as connection:
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds").fetchone()[0] == baseline_rounds + rounds
        assert connection.execute("SELECT count(*) FROM horizon_gt_features.survey_answers").fetchone()[0] == baseline_answers + answers
    print(f"T3.4 actual HTTP -> generated SDK -> PeoplePortalClient -> registered Dagster assets -> PostgreSQL passed: runs={run_id},{retry.run_id}, rounds={rounds}, answers={answers}, proof={proof[0]}; SQL reingestion was idempotent")


if __name__ == "__main__":
    main()
