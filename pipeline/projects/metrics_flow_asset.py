"""Registered T5.5 project engineering-flow materialization."""

from dagster import (AssetCheckExecutionContext, AssetCheckResult, AssetIn,
                     AssetKey, AssetExecutionContext, Failure, MetadataValue,
                     asset, asset_check)
from psycopg.types.json import Jsonb
from datetime import timezone
from math import isfinite

from ..storage import PostgresResource
from .assets import ProjectRun
from .metrics_flow import COUNT_KEYS, FLOW_METRIC_KEYS, compute_project_flow_metrics, weeks_for


@asset(
    key=AssetKey(["horizon_projects", "project_flow_metrics"]),
    ins={"project_run": AssetIn(["horizon_projects", "project_run"])},
    deps=[AssetKey(["horizon_gt_features", "persist_project_sources"]),
          AssetKey(["horizon_gt_features", "pipeline_run_completed"])],
    group_name="12_project_metrics",
    kinds={"python", "postgres"},
    owners=["team:innovateshah"],
    tags={"spec": "T5.5"},
    description="Computes seven deterministic weekly PR flow metrics using each project's pinned repository evidence.",
    metadata={"table": "horizon_projects.project_metrics", "privacy": "private"},
)
def project_flow_metrics(context: AssetExecutionContext, project_run: ProjectRun,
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
            raise Failure(description="T5.5 project-run provenance does not match its persisted run.")
        if run[4] != "running":
            raise Failure(description=f"Project run {project_run.run_id} is {run[4]}; T5.5 cannot mutate it.")
        projects = [dict(project_pk=row[0], window_start=row[1]) for row in connection.execute(
            """SELECT project_pk,window_start FROM horizon_gt_features.projects
                 WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",
            (project_run.season_type, project_run.season_year),
        ).fetchall()]
        project_ids = [p["project_pk"] for p in projects]
        repositories = [dict(project_pk=row[0], organization=row[1], repository=row[2])
                        for row in connection.execute(
            """SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories
                 WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository""",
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
        repo_pairs = [(r["organization"], r["repository"]) for r in repositories]
        if repo_pairs:
            prs = [dict(zip(("organization", "repository", "number", "author_login", "state",
                             "merged", "created_at", "merged_at", "closed_at"), row))
                   for row in connection.execute(
                """SELECT organization,repository,number,author_login,state,merged,created_at,merged_at,closed_at
                     FROM horizon_gt_features.gitea_pull_requests
                     WHERE organization=ANY(%s) AND repository=ANY(%s)
                     ORDER BY organization,repository,number""",
                ([org for org, _ in repo_pairs], [repo for _, repo in repo_pairs]),
            ).fetchall()]
            review_ids = [(r["organization"], r["repository"], r["number"]) for r in prs]
            reviews = [dict(zip(("organization", "repository", "pr_number", "review_id", "reviewer_login",
                                 "state", "submitted_at"), row))
                       for row in connection.execute(
                """SELECT organization,repository,pr_number,review_id,reviewer_login,state,submitted_at
                     FROM horizon_gt_features.gitea_pr_reviews
                     WHERE organization=ANY(%s) AND repository=ANY(%s)
                     ORDER BY organization,repository,pr_number,review_id""",
                ([org for org, _ in repo_pairs], [repo for _, repo in repo_pairs]),
            ).fetchall()] if review_ids else []
        else:
            prs, reviews = [], []

        try:
            metrics = compute_project_flow_metrics(
                projects=projects, repositories=repositories, pull_requests=prs, reviews=reviews,
                source_runs=pins, complete_pins=complete_pins, as_of=project_run.as_of,
            )
        except (ValueError, KeyError, TypeError) as exc:
            raise Failure(description=f"T5.5 source integrity validation failed: {exc}") from exc

        # All reads and validation precede scoped replacement. The caller-owned
        # connection commits replacement as one atomic project-run transaction.
        connection.execute(
            "DELETE FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)",
            (project_run.run_id, list(FLOW_METRIC_KEYS)),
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
            (project_run.run_id, list(FLOW_METRIC_KEYS)),
        ).fetchone()
        if actual[0] != len(metrics) or actual[2]:
            raise Failure(description="T5.5 SQL reconciliation did not match the computed metric rows.")
    context.add_output_metadata({
        "run_id": MetadataValue.text(project_run.run_id),
        "persisted_rows": MetadataValue.int(actual[0]),
        "null_rows": MetadataValue.int(actual[1]),
        "projects": MetadataValue.int(actual[3]),
        "weeks": MetadataValue.int(actual[4]),
        "metric_keys": MetadataValue.json(list(FLOW_METRIC_KEYS)),
        "materialization": MetadataValue.text("SQL-reconciled; one transaction"),
    })
    return actual[0]


@asset_check(asset=project_flow_metrics, name="project_flow_metric_integrity",
             description="Every eligible project/week in the persisted project run has seven finite nonnegative values or a declared missing reason.",
             additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"])})
def project_flow_metric_integrity(context: AssetCheckExecutionContext,
                                  project_flow_metrics: int, project_run: ProjectRun,
                                  postgres: PostgresResource) -> AssetCheckResult:
    del project_flow_metrics
    # A subset retry has a fresh Dagster execution ID but deliberately reuses
    # the already materialized ProjectRun business snapshot through its IO edge.
    run_id = project_run.run_id
    with postgres.connect() as connection:
        run = connection.execute(
            "SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s",
            (run_id,)
        ).fetchone()
        if run is None:
            return AssetCheckResult(passed=False, description="The corresponding project_run row is missing.",
                                    metadata={"execution_run_id": MetadataValue.text(context.run.run_id),
                                              "project_run_id": MetadataValue.text(run_id),
                                              "problem": MetadataValue.text("missing project_run")})
        if (run[0], run[1], run[2], dict(run[3])) != (
                project_run.season_type, project_run.season_year, project_run.as_of,
                project_run.source_runs):
            return AssetCheckResult(passed=False,
                description="The persisted project_run does not match the supplied immutable project scope.",
                metadata={"execution_run_id": MetadataValue.text(context.run.run_id),
                          "project_run_id": MetadataValue.text(run_id),
                          "problem": MetadataValue.text("business scope/provenance mismatch")})
        if run[4] not in {"running", "computed", "published"}:
            return AssetCheckResult(passed=False,
                description=f"The persisted project_run is not in a verifiable status: {run[4]}.",
                metadata={"execution_run_id": MetadataValue.text(context.run.run_id),
                          "project_run_id": MetadataValue.text(run_id),
                          "project_run_status": MetadataValue.text(run[4])})
        projects = connection.execute(
            """SELECT project_pk,window_start FROM horizon_gt_features.projects
                 WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",
            (run[0], run[1]),
        ).fetchall()
        repositories = connection.execute(
            """SELECT pr.project_pk,pr.organization,pr.repository
                 FROM horizon_gt_features.project_repositories pr
                 JOIN horizon_gt_features.projects p USING (project_pk)
                 WHERE p.season_type=%s AND p.season_year=%s AND p.archived=FALSE
                 ORDER BY pr.project_pk,pr.organization,pr.repository""",
            (run[0], run[1]),
        ).fetchall()
        rows = connection.execute(
            """SELECT project_pk,week_start,metric_key,value,missing_reason,evidence
                 FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)
                 ORDER BY project_pk,week_start,metric_key""",
            (run_id, list(FLOW_METRIC_KEYS)),
        ).fetchall()
        pin_ids = list(dict(run[3]).values())
        pinned_rows = connection.execute(
            """SELECT run_id,organization,repository,status,completed_at
                 FROM horizon_gt_features.pipeline_runs WHERE run_id=ANY(%s)""", (pin_ids,)
        ).fetchall() if pin_ids else []

    source_runs = dict(run[3])
    pinned_by_id = {row[0]: row[1:] for row in pinned_rows}
    pin_problems = []
    run_as_of = run[2].astimezone(timezone.utc)
    for slug, pinned_id in source_runs.items():
        proof = pinned_by_id.get(pinned_id)
        expected_slug = f"{proof[0]}/{proof[1]}" if proof else None
        if (proof is None or expected_slug != slug or proof[2] != "complete"
                or proof[3] is None or proof[3].astimezone(timezone.utc) > run_as_of):
            pin_problems.append(f"{slug} does not identify a complete same-repository run completed by as_of")
    repos_by_project: dict[str, set[str]] = {}
    for project_pk, org, repo in repositories:
        repos_by_project.setdefault(project_pk, set()).add(f"{org}/{repo}")
    expected: dict[tuple[str, object], set[str]] = {}
    for project_pk, window_start in projects:
        for week in weeks_for(window_start, run[2]):
            expected[(project_pk, week.start.date())] = set(FLOW_METRIC_KEYS)
    actual = {}
    for project_pk, week_start, key, value, reason, evidence in rows:
        actual.setdefault((project_pk, week_start), {})[key] = (value, reason, dict(evidence))

    problems: list[str] = list(pin_problems)
    if run[4] == "failed":
        problems.append("project_run is failed")
    if set(actual) != set(expected):
        problems.append("persisted project/week pairs do not match the current nonarchived season roster")
    for pair, keys in expected.items():
        metrics = actual.get(pair, {})
        if set(metrics) != keys:
            problems.append(f"{pair[0]} {pair[1]} does not have exactly seven T5.5 keys")
            continue
        missing_repos = sorted(repos_by_project.get(pair[0], set()) - set(source_runs))
        project_repositories = repos_by_project.get(pair[0], set())
        expected_pins = {slug: source_runs[slug] for slug in project_repositories if slug in source_runs}
        for key, (value, reason, evidence) in metrics.items():
            if (evidence.get("as_of") is None or not isinstance(evidence.get("partial_week"), bool)
                    or not isinstance(evidence.get("source_runs"), dict)
                    or evidence.get("as_of") != run[2].astimezone(timezone.utc).isoformat()
                    or evidence.get("source_runs") != expected_pins
                    or evidence.get("missing_source_repositories") != missing_repos
                    or not evidence.get("source_snapshot_policy")):
                problems.append(f"{pair[0]} {pair[1]} {key} has incomplete provenance evidence")
            if value is None:
                if reason is None:
                    problems.append(f"{pair[0]} {pair[1]} {key} is NULL without a reason")
                if missing_repos:
                    if reason != "source_unavailable":
                        problems.append(f"{pair[0]} {pair[1]} {key} lacks source_unavailable reason")
                elif key in COUNT_KEYS or reason != {
                    "median_open_pr_age_days": "no_open_prs",
                    "median_time_to_first_review_hours": "no_reviews",
                    "median_time_to_merge_hours": "no_merged_prs",
                }.get(key):
                    problems.append(f"{pair[0]} {pair[1]} {key} has an invalid missing reason")
            elif (reason is not None or not isfinite(value) or value < 0
                  or (key in COUNT_KEYS and not float(value).is_integer())):
                problems.append(f"{pair[0]} {pair[1]} {key} has an invalid numeric value/reason")
            if missing_repos and (value is not None or reason != "source_unavailable"):
                problems.append(f"{pair[0]} {pair[1]} {key} fabricated a value without all repository pins")
    passed = not problems
    return AssetCheckResult(passed=passed, metadata={
        "execution_run_id": MetadataValue.text(context.run.run_id),
        "project_run_id": MetadataValue.text(run_id),
        "rows": MetadataValue.int(len(rows)), "expected_rows": MetadataValue.int(len(expected) * len(FLOW_METRIC_KEYS)),
        "expected_project_weeks": MetadataValue.int(len(expected)),
        "actual_project_weeks": MetadataValue.int(len(actual)),
        "project_run_status": MetadataValue.text(run[4]),
        "problems": MetadataValue.json(problems),
        "query": MetadataValue.text("SQL rows reconciled against exact-season roster, project weeks, keys, values and source pins"),
    })
