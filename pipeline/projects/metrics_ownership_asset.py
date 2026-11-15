"""Registered T5.7 ownership/capacity materialization and integrity check."""

from datetime import timezone
from math import isfinite

from dagster import (AssetCheckExecutionContext, AssetCheckResult, AssetIn, AssetKey,
                     AssetExecutionContext, Failure, MetadataValue, asset, asset_check)
from psycopg.types.json import Jsonb

from ..storage import PostgresResource
from .assets import ProjectRun
from .metrics_ownership import (COUNT_KEYS, OWNERSHIP_METRIC_KEYS, SHARE_KEYS,
                                compute_project_ownership_metrics)


def _inputs(connection, project_run: ProjectRun):
    projects = [dict(project_pk=row[0], window_start=row[1]) for row in connection.execute(
        """SELECT project_pk,window_start FROM horizon_gt_features.projects
             WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",
        (project_run.season_type, project_run.season_year),
    ).fetchall()]
    project_ids = [project["project_pk"] for project in projects]
    repositories = [dict(project_pk=row[0], organization=row[1], repository=row[2])
                    for row in connection.execute(
        """SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories
             WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository""",
        (project_ids,),
    ).fetchall()] if project_ids else []
    members = [dict(project_pk=row[0], authentik_user_pk=row[1], roles=row[2])
               for row in connection.execute(
        """SELECT project_pk,authentik_user_pk,roles FROM horizon_gt_features.project_members
             WHERE project_pk=ANY(%s) ORDER BY project_pk,authentik_user_pk""",
        (project_ids,),
    ).fetchall()] if project_ids else []
    pins = dict(project_run.source_runs)
    pin_ids = list(pins.values())
    proof_rows = connection.execute(
        """SELECT run_id,organization,repository,status,completed_at
             FROM horizon_gt_features.pipeline_runs WHERE run_id=ANY(%s)""", (pin_ids,)
    ).fetchall() if pin_ids else []
    complete_pins = {row[0]: dict(organization=row[1], repository=row[2], status=row[3],
                                  completed_at=row[4]) for row in proof_rows}
    summaries = [dict(zip(("run_id", "organization", "repository", "authentik_user_pk",
                           "line_count", "eligible"), row))
                 for row in connection.execute(
        """SELECT run_id,organization,repository,authentik_user_pk,line_count,eligible
             FROM horizon_gt_features.blame_commit_summary WHERE run_id=ANY(%s)
             ORDER BY run_id,organization,repository,commit_sha,blamed_file_path""", (pin_ids,)
    ).fetchall()] if pin_ids else []
    repo_pairs = [(row["organization"], row["repository"]) for row in repositories]
    activities = [dict(zip(("organization", "repository", "authentik_user_pk", "activity_at",
                            "source", "eligible_lines_changed"), row))
                  for row in connection.execute(
        """SELECT organization,repository,authentik_user_pk,activity_at,source,eligible_lines_changed
             FROM horizon_gt_features.member_commit_activity
             WHERE organization=ANY(%s) AND repository=ANY(%s) AND activity_at<=%s
             ORDER BY organization,repository,activity_at,authentik_user_pk""",
        ([org for org, _ in repo_pairs], [repo for _, repo in repo_pairs], project_run.as_of),
    ).fetchall()] if repo_pairs else []
    return projects, repositories, members, summaries, activities, pins, complete_pins


def _compute(inputs, project_run: ProjectRun):
    projects, repositories, members, summaries, activities, pins, complete_pins = inputs
    return compute_project_ownership_metrics(
        projects=projects, repositories=repositories, members=members, summaries=summaries,
        activities=activities, source_runs=pins, complete_pins=complete_pins,
        as_of=project_run.as_of,
    )


@asset(
    key=AssetKey(["horizon_projects", "project_ownership_metrics"]),
    ins={"project_run": AssetIn(["horizon_projects", "project_run"])},
    deps=[AssetKey(["horizon_gt_features", "persist_project_sources"]),
          AssetKey(["horizon_gt_features", "pipeline_run_completed"]),
          AssetKey(["horizon_gt_features", "persist_blame_commit_summary"]),
          AssetKey(["horizon_gt_features", "persist_git_commit_history"]),
          AssetKey(["horizon_gt_features", "persist_pr_linked_commit_messages"])],
    group_name="12_project_metrics",
    kinds={"python", "postgres"},
    owners=["team:innovateshah"],
    tags={"spec": "T5.7"},
    description="T5.7: computes eight current-week project ownership and engineering-capacity metrics from frozen ProjectRun pins and the existing activity view.",
    metadata={"table": "horizon_projects.project_metrics", "privacy": "private"},
)
def project_ownership_metrics(context: AssetExecutionContext, project_run: ProjectRun,
                              postgres: PostgresResource) -> int:
    with postgres.connect() as connection:
        run = connection.execute(
            """SELECT season_type,season_year,as_of,source_runs,status
                 FROM horizon_projects.project_runs WHERE run_id=%s FOR UPDATE""",
            (project_run.run_id,),
        ).fetchone()
        if run is None or (run[0], run[1], run[2], dict(run[3])) != (
                project_run.season_type, project_run.season_year, project_run.as_of,
                project_run.source_runs):
            raise Failure(description="T5.7 project-run provenance does not match its persisted run.")
        if run[4] != "running":
            raise Failure(description=f"Project run {project_run.run_id} is {run[4]}; T5.7 cannot mutate it.")
        try:
            metrics = _compute(_inputs(connection, project_run), project_run)
        except (ValueError, KeyError, TypeError) as exc:
            raise Failure(description=f"T5.7 source integrity validation failed: {exc}") from exc
        connection.execute(
            "DELETE FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)",
            (project_run.run_id, list(OWNERSHIP_METRIC_KEYS)),
        )
        for metric in metrics:
            connection.execute(
                """INSERT INTO horizon_projects.project_metrics
                   (run_id,project_pk,week_start,metric_key,value,missing_reason,evidence)
                   VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (project_run.run_id, metric.project_pk, metric.week_start, metric.metric_key,
                 metric.value, metric.missing_reason, Jsonb(metric.evidence)),
            )
        actual = connection.execute(
            """SELECT count(*),count(*) FILTER (WHERE value IS NULL),
                      count(*) FILTER (WHERE value IS NULL AND missing_reason IS NULL),
                      count(DISTINCT project_pk),count(DISTINCT week_start)
                 FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)""",
            (project_run.run_id, list(OWNERSHIP_METRIC_KEYS)),
        ).fetchone()
        if actual[0] != len(metrics) or actual[2]:
            raise Failure(description="T5.7 SQL reconciliation did not match the computed metric rows.")
    context.add_output_metadata({
        "project_run_id": MetadataValue.text(project_run.run_id),
        "persisted_rows": MetadataValue.int(actual[0]),
        "null_rows": MetadataValue.int(actual[1]),
        "projects": MetadataValue.int(actual[3]),
        "weeks": MetadataValue.int(actual[4]),
        "metric_keys": MetadataValue.json(list(OWNERSHIP_METRIC_KEYS)),
        "materialization": MetadataValue.text("SQL-reconciled; one transaction"),
    })
    return actual[0]


@asset_check(asset=project_ownership_metrics, name="project_ownership_metric_integrity",
             description="Every eligible project has exactly eight current-week T5.7 values with valid source, range, count, and NULL-reason semantics.",
             additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"])})
def project_ownership_metric_integrity(context: AssetCheckExecutionContext,
                                       project_ownership_metrics: int,
                                       project_run: ProjectRun,
                                       postgres: PostgresResource) -> AssetCheckResult:
    del project_ownership_metrics
    with postgres.connect() as connection:
        run = connection.execute(
            "SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s",
            (project_run.run_id,),
        ).fetchone()
        meta = {"execution_run_id": MetadataValue.text(context.run.run_id),
                "project_run_id": MetadataValue.text(project_run.run_id)}
        if run is None:
            return AssetCheckResult(passed=False, description="The corresponding project_run row is missing.",
                                    metadata={**meta, "problem": MetadataValue.text("missing project_run")})
        if (run[0], run[1], run[2], dict(run[3])) != (
                project_run.season_type, project_run.season_year, project_run.as_of,
                project_run.source_runs):
            return AssetCheckResult(passed=False,
                description="Persisted project_run does not match the supplied immutable project scope.",
                metadata={**meta, "problem": MetadataValue.text("business scope/provenance mismatch")})
        if run[4] not in {"running", "computed", "published"}:
            return AssetCheckResult(passed=False,
                description=f"The persisted project_run is not in a verifiable status: {run[4]}.",
                metadata={**meta, "project_run_status": MetadataValue.text(run[4])})
        try:
            expected_metrics = _compute(_inputs(connection, project_run), project_run)
        except (ValueError, KeyError, TypeError) as exc:
            return AssetCheckResult(passed=False,
                description=f"T5.7 source integrity validation failed: {exc}",
                metadata={**meta, "problem": MetadataValue.text(str(exc))})
        rows = connection.execute(
            """SELECT project_pk,week_start,metric_key,value,missing_reason,evidence
                 FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)
                 ORDER BY project_pk,week_start,metric_key""",
            (project_run.run_id, list(OWNERSHIP_METRIC_KEYS)),
        ).fetchall()

    problems: list[str] = []
    if run[4] == "failed":
        problems.append("project_run is failed")
    expected = {(m.project_pk, m.week_start, m.metric_key): m for m in expected_metrics}
    actual = {}
    for project_pk, week_start, key, value, reason, evidence in rows:
        identity = (project_pk, week_start, key)
        if identity in actual:
            problems.append(f"duplicate persisted key {key} for {project_pk} {week_start}")
        actual[identity] = (value, reason, evidence)
    if set(actual) != set(expected):
        problems.append("persisted project/week/key set does not match current nonarchived project roster")
    for identity, wanted in expected.items():
        found = actual.get(identity)
        if found is None:
            continue
        value, reason, evidence = found
        key = wanted.metric_key
        if not isinstance(evidence, dict):
            problems.append(f"{identity} evidence is not a JSON object")
            evidence = {}
        if value is None:
            if reason != wanted.missing_reason:
                problems.append(f"{identity} has NULL reason {reason!r}, expected {wanted.missing_reason!r}")
        else:
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or value < 0:
                problems.append(f"{identity} has invalid numeric value")
            elif key in COUNT_KEYS and int(value) != value:
                problems.append(f"{identity} count is not an integer")
            elif key in SHARE_KEYS and value > 1:
                problems.append(f"{identity} share is outside [0,1]")
            if reason is not None:
                problems.append(f"{identity} has a missing reason alongside a value")
        if value != wanted.value or reason != wanted.missing_reason:
            if value is None or wanted.value is None or value != wanted.value:
                problems.append(f"{identity} does not match independently recomputed source inputs")
        if evidence != wanted.evidence:
            problems.append(f"{identity} provenance or denominator evidence does not match source inputs")
        if evidence.get("as_of") != project_run.as_of.astimezone(timezone.utc).isoformat():
            problems.append(f"{identity} has incorrect as_of evidence")
    if problems:
        return AssetCheckResult(passed=False, description="; ".join(problems[:8]),
                                metadata={**meta, "problems": MetadataValue.json(problems[:40])})
    return AssetCheckResult(passed=True,
        description="Eight current-week T5.7 rows per nonarchived project reconcile to the immutable ProjectRun and source inputs.",
        metadata={**meta, "persisted_rows": MetadataValue.int(len(rows)),
                  "project_count": MetadataValue.int(len({m.project_pk for m in expected_metrics})),
                  "week_start": MetadataValue.text(
                      expected_metrics[0].week_start.isoformat() if expected_metrics else "no_projects"),
                  "metric_keys": MetadataValue.json(list(OWNERSHIP_METRIC_KEYS))})
