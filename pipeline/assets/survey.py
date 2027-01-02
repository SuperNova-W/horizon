"""Private T3.4 People Portal export and transactional Supabase ingestion."""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from dagster import AssetExecutionContext, AssetIn, Failure, MetadataValue, RetryPolicy, asset

from ..resources import PeoplePortalClient
from ..source_fetches import lock_source_fetch_scope, record_complete_source_fetch
from ..storage import PostgresResource
from ..survey import immutable_survey_retry_counts, survey_export_source_version
from .project_sources import ProjectSourcesConfig, _season


@dataclass(frozen=True)
class SurveyExport:
    season_type: str
    season_year: int
    survey_version: str
    retrieved_at: datetime
    rounds: tuple[dict[str, Any], ...]
    responses: tuple[dict[str, Any], ...]


@asset(key_prefix=["horizon_gt_features"], group_name="01_collect_club_data", kinds={"peopleportal", "python"},
       owners=["yash.ponnaganti@gmail.com"], tags={"spec": "T3.4"}, retry_policy=RetryPolicy(max_retries=2, delay=5),
       description="Fetches the private, service-token-only People Portal survey export for one configured season.",
       metadata={"endpoint": "GET /api/horizon/survey-responses", "privacy": "private respondent-level source"})
def survey_responses(context: AssetExecutionContext, config: ProjectSourcesConfig,
                     peopleportal: PeoplePortalClient) -> SurveyExport:
    season_type, season_year = _season(config)
    # Order the snapshot by when retrieval began, not when a possibly delayed
    # HTTP response arrived. This lets the transactional shared guard reject
    # an older in-flight response after a newer fetch has committed.
    retrieved_at = datetime.now(timezone.utc)
    payload = peopleportal.get_survey_responses(season_type, season_year)
    round_ids = {row["roundId"] for row in payload["rounds"]}
    if any(row["roundId"] not in round_ids for row in payload["responses"]):
        raise Failure(description="Survey answer references a round outside the export.")
    na_answers = sum(row["value"] is None for row in payload["responses"])
    context.add_output_metadata({"season": f"{season_type}-{season_year}", "rounds": len(payload["rounds"]),
                                 "answers": len(payload["responses"]), "na_answers": na_answers,
                                 "survey_version": payload["surveyVersion"]})
    return SurveyExport(season_type, season_year, payload["surveyVersion"], retrieved_at,
                        tuple(payload["rounds"]), tuple(payload["responses"]))


@asset(key_prefix=["horizon_gt_features"], group_name="01_collect_club_data", kinds={"postgres", "python"},
       owners=["yash.ponnaganti@gmail.com"], tags={"spec": "T3.4"},
       ins={"survey_responses": AssetIn(["horizon_gt_features", "survey_responses"])},
       description="Validates and upserts survey rounds and answers, then records reconciled fetch proof in the same transaction.",
       metadata={"tables": "survey_rounds, survey_answers, source_fetch_runs", "privacy": "private respondent-level source"})
def persist_survey_responses(context: AssetExecutionContext, feature_store_schema: str,
                             survey_responses: SurveyExport, postgres: PostgresResource) -> dict[str, int]:
    del feature_store_schema
    export = survey_responses
    expected = {"survey_rounds": len(export.rounds), "survey_answers": len(export.responses)}
    source_version = survey_export_source_version(export.survey_version, export.rounds, export.responses)
    na_answers = sum(row["value"] is None for row in export.responses)
    with postgres.connect() as connection:
        prior = lock_source_fetch_scope(connection, source_key="survey", season_type=export.season_type,
                                        season_year=export.season_year, retrieved_at=export.retrieved_at,
                                        dagster_run_id=context.run_id)
        if prior is not None:
            try:
                counts = immutable_survey_retry_counts(prior, expected, source_version)
            except ValueError as exc:
                raise Failure(description=str(exc)) from exc
            context.add_output_metadata({"season": f"{export.season_type}-{export.season_year}",
                                         "rounds": MetadataValue.int(counts["survey_rounds"]),
                                         "answers": MetadataValue.int(counts["survey_answers"]),
                                         "na_answers": MetadataValue.int(na_answers),
                                         "source_fetch": MetadataValue.text("immutable retry (read-only)")})
            return counts
        for row in export.rounds:
            connection.execute("""INSERT INTO horizon_gt_features.survey_rounds
                (round_id,season_type,season_year,month,opens_at,closes_at,status,retrieved_at,last_seen_fetch_run_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(round_id) DO UPDATE SET
                season_type=EXCLUDED.season_type,season_year=EXCLUDED.season_year,month=EXCLUDED.month,
                opens_at=EXCLUDED.opens_at,closes_at=EXCLUDED.closes_at,status=EXCLUDED.status,
                retrieved_at=EXCLUDED.retrieved_at,last_seen_fetch_run_id=EXCLUDED.last_seen_fetch_run_id""",
                (row["roundId"], export.season_type, export.season_year, row["month"], row["opensAt"], row["closesAt"], row["status"], export.retrieved_at, context.run_id))
        for row in export.responses:
            connection.execute("""INSERT INTO horizon_gt_features.survey_answers
                (response_id,question_key,round_id,project_pk,respondent_pk,respondent_role,ratee_pk,ratee_role,value,submitted_at,retrieved_at,last_seen_fetch_run_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(response_id,question_key) DO UPDATE SET
                round_id=EXCLUDED.round_id,project_pk=EXCLUDED.project_pk,respondent_pk=EXCLUDED.respondent_pk,
                respondent_role=EXCLUDED.respondent_role,ratee_pk=EXCLUDED.ratee_pk,ratee_role=EXCLUDED.ratee_role,
                value=EXCLUDED.value,submitted_at=EXCLUDED.submitted_at,retrieved_at=EXCLUDED.retrieved_at,
                last_seen_fetch_run_id=EXCLUDED.last_seen_fetch_run_id""",
                (row["responseId"], row["questionKey"], row["roundId"], row["projectPk"], row["respondentPk"],
                 row["respondentRole"], row["rateePk"], row["rateeRole"], row["value"], row["submittedAt"], export.retrieved_at, context.run_id))
        actual = {
            "survey_rounds": connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE season_type=%s AND season_year=%s AND last_seen_fetch_run_id=%s", (export.season_type, export.season_year, context.run_id)).fetchone()[0],
            "survey_answers": connection.execute("SELECT count(*) FROM horizon_gt_features.survey_answers a JOIN horizon_gt_features.survey_rounds r USING(round_id) WHERE r.season_type=%s AND r.season_year=%s AND a.last_seen_fetch_run_id=%s", (export.season_type, export.season_year, context.run_id)).fetchone()[0],
        }
        record_complete_source_fetch(connection, dagster_run_id=context.run_id, source_key="survey",
                                     season_type=export.season_type, season_year=export.season_year,
                                     retrieved_at=export.retrieved_at, expected_counts=expected,
                                     actual_counts=actual, source_version=source_version)
    context.add_output_metadata({"season": f"{export.season_type}-{export.season_year}",
                                 "rounds": MetadataValue.int(actual["survey_rounds"]),
                                 "answers": MetadataValue.int(actual["survey_answers"]),
                                 "na_answers": MetadataValue.int(na_answers),
                                 "source_fetch": MetadataValue.text("complete")})
    return actual
