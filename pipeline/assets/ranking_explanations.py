"""T4.6's private member explanations between scoring and publication."""

from collections import defaultdict
from threading import Lock

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Failure,
    MetadataValue,
    asset,
    asset_check,
)
from psycopg.types.json import Jsonb

from ..config import get_pipeline_settings
from ..ranking import store
from ..ranking.explanations import (
    PROMPT_VERSION,
    ExplanationBucketInput,
    ExplanationInput,
    ExplanationMetricInput,
    cache_compatible,
    canonical_input,
    explain_many,
    is_valid_stored,
)
from ..ranking.rubric import Rubric
from ..storage import PostgresResource


def _build_member_inputs(connection, run_id: str, rubric: Rubric):
    rows = connection.execute(
        """SELECT r.authentik_user_pk,r.project_pk,r.role,r.comparison_group,
                  r.project_name,s.buckets,s.overall_score,s.coverage,s.status,s.explanation,
                  (SELECT count(*) FROM horizon_ranking.ranked_members g
                   WHERE g.ranking_run_id=r.ranking_run_id
                     AND g.comparison_group=r.comparison_group)
           FROM horizon_ranking.ranked_members r
           JOIN horizon_ranking.member_scores s USING(ranking_run_id,authentik_user_pk,project_pk)
           WHERE r.ranking_run_id=%s
           ORDER BY r.comparison_group,r.authentik_user_pk,r.project_pk""",
        (run_id,),
    ).fetchall()
    metric_rows = connection.execute(
        """SELECT authentik_user_pk,project_pk,metric_key,raw_value,percentile,missing_reason
           FROM horizon_ranking.metric_values WHERE ranking_run_id=%s
           ORDER BY authentik_user_pk,project_pk,metric_key""",
        (run_id,),
    ).fetchall()
    metrics = defaultdict(dict)
    for user_pk, project_pk, key, raw, percentile, reason in metric_rows:
        metrics[(user_pk, project_pk)][key] = (raw, percentile, reason)

    items = []
    for row in rows:
        user_pk, project_pk, role, comparison_group, project_name, bucket_scores, overall, coverage, status, existing, group_size = row
        if role not in rubric.roles:
            raise ValueError("A scored member has an unsupported role.")
        role_spec = rubric.roles[role]
        bucket_keys = {bucket.key for bucket in role_spec.buckets}
        if not isinstance(bucket_scores, dict) or set(bucket_scores) != bucket_keys:
            raise ValueError("Stored score bucket keys do not match the current role rubric.")
        input_buckets = {}
        for bucket in role_spec.buckets:
            bucket_score = bucket_scores[bucket.key]
            if not isinstance(bucket_score, dict) or set(bucket_score) != {"score", "metricCoverage"}:
                raise ValueError("Stored bucket scores are malformed.")
            metric_inputs = []
            for metric in bucket.metrics:
                values = metrics[(user_pk, project_pk)].get(metric.key)
                if values is None:
                    raise ValueError("Stored score is missing a rubric metric row.")
                raw, percentile, reason = values
                if raw is None and (not isinstance(reason, str) or not reason.strip()):
                    raise ValueError("A missing metric has no validated missing reason.")
                metric_inputs.append(ExplanationMetricInput(
                    label=metric.label,
                    unit=metric.unit,
                    raw_value=raw,
                    percentile=percentile,
                    missing_reason=reason,
                ))
            input_buckets[bucket.key] = ExplanationBucketInput(
                label=bucket.label,
                weight=bucket.weight,
                score=bucket_score["score"],
                metrics=metric_inputs,
            )
        label = f"Engineers on {project_name}" if role == "engineer" else "All tech leads"
        input_data, input_sha256 = canonical_input(
            ExplanationInput(
                role=role,
                comparison_group_label=label,
                comparison_group_size=group_size,
                status=status,
                overall_score=overall,
                coverage=coverage,
                buckets=input_buckets,
            ),
            bucket_keys,
        )
        items.append({
            "user_pk": user_pk,
            "project_pk": project_pk,
            "input": input_data,
            "input_sha256": input_sha256,
            "bucket_keys": bucket_keys,
            "existing": dict(existing) if isinstance(existing, dict) else None,
        })
    return items


def validated_member_inputs(connection, run_id: str, rubric: Rubric) -> list[dict]:
    """Rebuild canonical allowlisted inputs and verify their stored explanations."""
    items = _build_member_inputs(connection, run_id, rubric)
    for item in items:
        if not is_valid_stored(
            item["existing"],
            bucket_keys=item["bucket_keys"],
            input_sha256=item["input_sha256"],
        ):
            raise ValueError("A member explanation does not match the current canonical scored input.")
    return items


def _find_compatible_cache(connection, item: dict, run_id: str, requested_model: str) -> dict | None:
    existing = item["existing"]
    if cache_compatible(existing, bucket_keys=item["bucket_keys"], input_sha256=item["input_sha256"],
                        requested_model=requested_model, prompt_version=PROMPT_VERSION):
        return existing
    rows = connection.execute(
        """SELECT s.explanation
           FROM horizon_ranking.member_scores s
           JOIN horizon_ranking.ranking_runs r USING(ranking_run_id)
           WHERE s.authentik_user_pk=%s AND s.project_pk=%s AND s.ranking_run_id<>%s
             AND s.explanation->>'input_sha256'=%s
             AND s.explanation->>'prompt_version'=%s
             AND s.explanation->>'requested_model'=%s
             AND r.status IN ('scored','published')
           ORDER BY r.as_of DESC,s.ranking_run_id DESC LIMIT 1""",
        (item["user_pk"], item["project_pk"], run_id, item["input_sha256"], PROMPT_VERSION, requested_model),
    ).fetchall()
    for (candidate,) in rows:
        candidate = dict(candidate) if isinstance(candidate, dict) else None
        if cache_compatible(candidate, bucket_keys=item["bucket_keys"], input_sha256=item["input_sha256"],
                            requested_model=requested_model, prompt_version=PROMPT_VERSION):
            return candidate
    return None


def _terminal_explanations(connection, items: list[dict]) -> tuple[int, int]:
    cached = fallback = 0
    for item in items:
        value = item["existing"]
        if not is_valid_stored(value, bucket_keys=item["bucket_keys"], input_sha256=item["input_sha256"]):
            raise ValueError("Published or final ranking run has an incomplete explanation; terminal replay is read-only.")
        cached += 1
        fallback += int(not value["generated"])
    return cached, fallback


@asset(
    key=AssetKey(["horizon_ranking", "member_explanations"]),
    ins={"member_scores": AssetIn(key=AssetKey(["horizon_ranking", "member_scores"]))},
    group_name="23_ranking_explanations",
    kinds={"anthropic", "python", "postgres"},
    owners=["team:MichaelHiddenMB"],
    tags={"spec": "T4.6"},
    description="T4.6: Adds private, allowlisted plain-language explanations to frozen member scores before publication.",
    metadata={"table": "horizon_ranking.member_scores.explanation", "track_owner": "team:MichaelHiddenMB", "feature": "T4.6"},
)
def member_explanations(context: AssetExecutionContext, member_scores: int, postgres: PostgresResource) -> int:
    del member_scores
    settings = get_pipeline_settings()
    try:
        with postgres.connect() as connection:
            run = store.read_ranking_run(connection, context.run.run_id, for_update=True)
            if run is None:
                raise ValueError("No T4.1 ranking run exists for this Dagster run.")
            definition = connection.execute(
                "SELECT definition FROM horizon_ranking.rubric_versions WHERE rubric_version=%s",
                (run.rubric_version,),
            ).fetchone()
            if definition is None:
                raise ValueError("The persisted ranking rubric is missing.")
            rubric = Rubric.model_validate(definition[0])
            items = _build_member_inputs(connection, run.ranking_run_id, rubric)
            if run.status in {"published"} or run.is_final:
                cache_count, fallback_count = _terminal_explanations(connection, items)
                context.add_output_metadata({
                    "ranking_run_id": MetadataValue.text(run.ranking_run_id),
                    "persisted_rows": MetadataValue.int(len(items)),
                    "null_rows": MetadataValue.int(sum(
                        item["input"]["overall_score"] is None for item in items
                    )),
                    "fallback_rows": MetadataValue.int(fallback_count),
                    "cache_rows": MetadataValue.int(cache_count),
                    "provider_calls": MetadataValue.int(0),
                    "retry": MetadataValue.text("read-only terminal verification"),
                })
                return len(items)
            if run.status != "scored":
                raise ValueError("Explanations require an immutable scored ranking run.")

            for item in items:
                cached = _find_compatible_cache(connection, item, run.ranking_run_id, settings.anthropic_model)
                item["cached"] = cached
            # The pool has four workers; every member is bounded to two provider attempts.
            provider_calls = 0
            calls_lock = Lock()

            def record_provider_call() -> None:
                nonlocal provider_calls
                with calls_lock:
                    provider_calls += 1

            output_values = explain_many(
                items,
                requested_model=settings.anthropic_model,
                api_key=settings.anthropic_api_key,
                on_provider_call=record_provider_call,
            )
            updates = []
            for item, output in zip(items, output_values, strict=True):
                if item["existing"] != output:
                    updates.append((output, run.ranking_run_id, item["user_pk"], item["project_pk"]))
            if updates:
                with connection.cursor() as cursor:
                    cursor.executemany(
                        """UPDATE horizon_ranking.member_scores SET explanation=%s
                           WHERE ranking_run_id=%s AND authentik_user_pk=%s AND project_pk=%s""",
                        [(Jsonb(value), run_id, user_pk, project_pk)
                         for value, run_id, user_pk, project_pk in updates],
                    )
            fallback_count = sum(not output["generated"] for output in output_values)
            cache_count = sum(item["cached"] is not None for item in items)
            context.add_output_metadata({
                "ranking_run_id": MetadataValue.text(run.ranking_run_id),
                "persisted_rows": MetadataValue.int(len(items)),
                "written_rows": MetadataValue.int(len(updates)),
                "null_rows": MetadataValue.int(sum(item["input"]["overall_score"] is None for item in items)),
                "fallback_rows": MetadataValue.int(fallback_count),
                "cache_rows": MetadataValue.int(cache_count),
                "provider_calls": MetadataValue.int(provider_calls),
            })
            return len(items)
    except Exception as error:
        raise Failure(description="T4.6 explanation materialization failed; inspect validated inputs and Dagster logs.") from error


@asset_check(
    asset=member_explanations,
    name="member_explanation_integrity",
    blocking=True,
    description="Every scored member has one bounded explanation with matching private provenance.",
)
def member_explanation_integrity(context: AssetCheckExecutionContext, postgres: PostgresResource) -> AssetCheckResult:
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id)
        if run is None:
            return AssetCheckResult(passed=False, description="Ranking run is missing.")
        try:
            definition = connection.execute(
                "SELECT definition FROM horizon_ranking.rubric_versions WHERE rubric_version=%s",
                (run.rubric_version,),
            ).fetchone()
            if definition is None:
                raise ValueError("rubric missing")
            items = validated_member_inputs(
                connection, run.ranking_run_id, Rubric.model_validate(definition[0])
            )
            fallback_count = connection.execute(
                """SELECT count(*) FROM horizon_ranking.member_scores
                   WHERE ranking_run_id=%s AND explanation->>'generated'='false'""",
                (run.ranking_run_id,),
            ).fetchone()[0]
            null_count = sum(item["input"]["overall_score"] is None for item in items)
        except Exception:
            return AssetCheckResult(passed=False, description="Explanation rows or provenance are invalid.")
    return AssetCheckResult(
        passed=True,
        description="Every scored member has a bounded explanation with exact input provenance.",
        metadata={"persisted_rows": MetadataValue.int(len(items)), "fallback_rows": MetadataValue.int(fallback_count), "null_rows": MetadataValue.int(null_count)},
    )
