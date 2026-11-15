"""Registered T5.6 review-process metrics and SQL integrity check."""

from datetime import timezone
from math import isfinite

from dagster import (AssetCheckExecutionContext, AssetCheckResult, AssetIn,
                     AssetKey, AssetExecutionContext, Failure, MetadataValue,
                     asset, asset_check)
from psycopg.types.json import Jsonb

from ..storage import PostgresResource
from .assets import ProjectRun
from .metrics_flow import weeks_for
from .metrics_review import (MERGE_METRIC_KEYS, REVIEW_METRIC_KEYS, SHARE_KEYS,
                             compute_project_review_metrics)


@asset(
    key=AssetKey(["horizon_projects", "project_review_metrics"]),
    ins={"project_run": AssetIn(["horizon_projects", "project_run"])},
    deps=[AssetKey(["horizon_gt_features", "persist_project_sources"]),
          AssetKey(["horizon_gt_features", "pipeline_run_completed"])],
    group_name="12_project_metrics",
    kinds={"python", "postgres"},
    owners=["team:innovateshah"],
    tags={"spec": "T5.6"},
    description="T5.6: Computes five deterministic weekly project code-review process metrics from pinned repository PR and review sources.",
    metadata={"table": "horizon_projects.project_metrics", "privacy": "private"},
)
def project_review_metrics(context: AssetExecutionContext, project_run: ProjectRun,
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
            raise Failure(description="T5.6 project-run provenance does not match its persisted run.")
        if run[4] != "running":
            raise Failure(description=f"Project run {project_run.run_id} is {run[4]}; T5.6 cannot mutate it.")
        projects = [dict(project_pk=row[0], window_start=row[1]) for row in connection.execute(
            """SELECT project_pk,window_start FROM horizon_gt_features.projects
                 WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",
            (project_run.season_type, project_run.season_year),
        ).fetchall()]
        project_ids = [row["project_pk"] for row in projects]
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
        repo_pairs = [(row["organization"], row["repository"]) for row in repositories]
        if repo_pairs:
            orgs = [org for org, _ in repo_pairs]
            names = [name for _, name in repo_pairs]
            prs = [dict(zip(("organization", "repository", "number", "author_login", "state",
                             "merged", "created_at", "merged_at", "closed_at"), row))
                   for row in connection.execute(
                """SELECT organization,repository,number,author_login,state,merged,created_at,merged_at,closed_at
                     FROM horizon_gt_features.gitea_pull_requests
                     WHERE organization=ANY(%s) AND repository=ANY(%s)
                     ORDER BY organization,repository,number""", (orgs, names),
            ).fetchall()]
            reviews = [dict(zip(("organization", "repository", "pr_number", "review_id",
                                 "reviewer_login", "reviewer_pk", "state", "submitted_at"), row))
                       for row in connection.execute(
                """SELECT organization,repository,pr_number,review_id,reviewer_login,reviewer_pk,state,submitted_at
                     FROM horizon_gt_features.gitea_pr_reviews
                     WHERE organization=ANY(%s) AND repository=ANY(%s)
                     ORDER BY organization,repository,pr_number,review_id""", (orgs, names),
            ).fetchall()]
        else:
            prs, reviews = [], []
        try:
            metrics = compute_project_review_metrics(
                projects=projects, repositories=repositories, pull_requests=prs, reviews=reviews,
                source_runs=pins, complete_pins=complete_pins, as_of=project_run.as_of,
            )
        except (ValueError, KeyError, TypeError) as exc:
            raise Failure(description=f"T5.6 source integrity validation failed: {exc}") from exc

        # Replace only this feature's keys inside the run-locked caller transaction.
        connection.execute(
            "DELETE FROM horizon_projects.project_metrics WHERE run_id=%s AND metric_key=ANY(%s)",
            (project_run.run_id, list(REVIEW_METRIC_KEYS)),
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
            (project_run.run_id, list(REVIEW_METRIC_KEYS)),
        ).fetchone()
        if actual[0] != len(metrics) or actual[2]:
            raise Failure(description="T5.6 SQL reconciliation did not match the computed metric rows.")
    context.add_output_metadata({
        "project_run_id": MetadataValue.text(project_run.run_id),
        "persisted_rows": MetadataValue.int(actual[0]),
        "null_rows": MetadataValue.int(actual[1]),
        "projects": MetadataValue.int(actual[3]),
        "weeks": MetadataValue.int(actual[4]),
        "metric_keys": MetadataValue.json(list(REVIEW_METRIC_KEYS)),
        "materialization": MetadataValue.text("SQL-reconciled; one transaction"),
    })
    return actual[0]


@asset_check(asset=project_review_metrics, name="project_review_metric_integrity",
             description="Every eligible project/week has exactly five valid T5.6 values or the specified NULL reason.",
             additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"])})
def project_review_metric_integrity(context: AssetCheckExecutionContext,
                                    project_review_metrics: int, project_run: ProjectRun,
                                    postgres: PostgresResource) -> AssetCheckResult:
    del project_review_metrics
    run_id = project_run.run_id
    with postgres.connect() as connection:
        run = connection.execute(
            "SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s",
            (run_id,),
        ).fetchone()
        meta = {"execution_run_id": MetadataValue.text(context.run.run_id),
                "project_run_id": MetadataValue.text(run_id)}
        if run is None:
            return AssetCheckResult(passed=False, description="The corresponding project_run row is missing.",
                                    metadata={**meta, "problem": MetadataValue.text("missing project_run")})
        source_runs = dict(run[3])
        if (run[0], run[1], run[2], source_runs) != (
                project_run.season_type, project_run.season_year, project_run.as_of,
                project_run.source_runs):
            return AssetCheckResult(passed=False,
                description="Persisted project_run does not match the supplied immutable project scope.",
                metadata={**meta, "problem": MetadataValue.text("business scope/provenance mismatch")})
        if run[4] not in {"running", "computed", "published"}:
            return AssetCheckResult(passed=False,
                description=f"The persisted project_run is not in a verifiable status: {run[4]}.",
                metadata={**meta, "project_run_status": MetadataValue.text(run[4])})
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
            (run_id, list(REVIEW_METRIC_KEYS)),
        ).fetchall()
        pin_ids = list(source_runs.values())
        pin_rows = connection.execute(
            """SELECT run_id,organization,repository,status,completed_at
                 FROM horizon_gt_features.pipeline_runs WHERE run_id=ANY(%s)""", (pin_ids,),
        ).fetchall() if pin_ids else []

    problems: list[str] = []
    as_of_utc = run[2].astimezone(timezone.utc)
    pins_by_id = {row[0]: row[1:] for row in pin_rows}
    for slug, pin_id in source_runs.items():
        proof = pins_by_id.get(pin_id)
        if (proof is None or slug != f"{proof[0]}/{proof[1]}" or proof[2] != "complete"
                or proof[3] is None or proof[3].astimezone(timezone.utc) > as_of_utc):
            problems.append(f"{slug} does not identify a complete same-repository run completed by as_of")
    repos_by_project: dict[str, set[str]] = {}
    for project_pk, org, repo in repositories:
        repos_by_project.setdefault(project_pk, set()).add(f"{org}/{repo}")
    expected: dict[tuple[str, object], set[str]] = {}
    for project_pk, window_start in projects:
        for week in weeks_for(window_start, run[2]):
            expected[(project_pk, week.start.date())] = set(REVIEW_METRIC_KEYS)
    actual: dict[tuple[str, object], dict[str, tuple[float | None, str | None, object]]] = {}
    for project_pk, week_start, key, value, reason, evidence in rows:
        group = actual.setdefault((project_pk, week_start), {})
        if key in group:
            problems.append(f"duplicate persisted key {key} for {project_pk} {week_start}")
        if not isinstance(evidence, dict):
            problems.append(f"{project_pk} {week_start} {key} evidence is not a JSON object")
        group[key] = (value, reason, evidence if isinstance(evidence, dict) else {})
    if run[4] == "failed":
        problems.append("project_run is failed")
    if set(actual) != set(expected):
        problems.append("persisted project/week pairs do not match the current nonarchived season roster")
    for pair, expected_keys in expected.items():
        metrics = actual.get(pair, {})
        if set(metrics) != expected_keys:
            problems.append(f"{pair[0]} {pair[1]} does not have exactly five T5.6 keys")
            continue
        project_repos = repos_by_project.get(pair[0], set())
        missing = sorted(project_repos - set(source_runs))
        expected_pins = {slug: source_runs[slug] for slug in project_repos if slug in source_runs}
        for key, (value, reason, evidence) in metrics.items():
            if (evidence.get("as_of") != as_of_utc.isoformat()
                    or not isinstance(evidence.get("partial_week"), bool)
                    or evidence.get("source_runs") != expected_pins
                    or evidence.get("missing_source_repositories") != missing
                    or not evidence.get("source_snapshot_policy")):
                problems.append(f"{pair[0]} {pair[1]} {key} has incomplete provenance evidence")
            if missing:
                if value is not None or reason != "source_unavailable":
                    problems.append(f"{pair[0]} {pair[1]} {key} must be source_unavailable")
                continue
            detail = evidence
            if value is None:
                if key == "distinct_reviewers":
                    problems.append(f"{pair[0]} {pair[1]} distinct_reviewers is NULL with complete source")
                    continue
                wanted = "no_merged_prs" if key in MERGE_METRIC_KEYS else "no_reviews"
                if reason != wanted:
                    problems.append(f"{pair[0]} {pair[1]} {key} has invalid NULL reason")
                if key in MERGE_METRIC_KEYS and detail.get("merged_prs") != 0:
                    problems.append(f"{pair[0]} {pair[1]} {key} NULL lacks zero merge denominator")
                if key == "changes_requested_share" and detail.get("reviewed_prs") != 0:
                    problems.append(f"{pair[0]} {pair[1]} {key} NULL lacks zero review denominator")
                continue
            if reason is not None or not isfinite(value) or value < 0:
                problems.append(f"{pair[0]} {pair[1]} {key} has invalid number/reason")
                continue
            if key in SHARE_KEYS and value > 1:
                problems.append(f"{pair[0]} {pair[1]} {key} exceeds 1")
            if key == "distinct_reviewers" and not float(value).is_integer():
                problems.append(f"{pair[0]} {pair[1]} distinct_reviewers is not an integer")
            denominator, numerator = {
                "merged_prs_without_review_share": (detail.get("merged_prs"), detail.get("merged_without_premerge_review")),
                "changes_requested_share": (detail.get("reviewed_prs"), detail.get("reviewed_prs_with_changes_requested")),
                "reviews_per_merged_pr": (detail.get("merged_prs"), detail.get("premerge_counting_reviews")),
                "merged_prs_approved_share": (detail.get("merged_prs"), detail.get("merged_prs_with_premerge_approval")),
            }.get(key, (None, None))
            if key in MERGE_METRIC_KEYS | {"changes_requested_share"}:
                if (not isinstance(denominator, int) or isinstance(denominator, bool) or denominator <= 0
                        or not isinstance(numerator, int) or isinstance(numerator, bool) or numerator < 0):
                    problems.append(f"{pair[0]} {pair[1]} {key} has invalid numerator/denominator evidence")
                elif abs(float(value) - numerator / denominator) > 1e-12:
                    problems.append(f"{pair[0]} {pair[1]} {key} does not reconcile to evidence counts")
            if key == "distinct_reviewers" and detail.get("distinct_reviewer_identities") != int(value):
                problems.append(f"{pair[0]} {pair[1]} distinct reviewer evidence does not reconcile")
    passed = not problems
    return AssetCheckResult(passed=passed, metadata={
        **meta,
        "rows": MetadataValue.int(len(rows)),
        "expected_rows": MetadataValue.int(len(expected) * len(REVIEW_METRIC_KEYS)),
        "expected_project_weeks": MetadataValue.int(len(expected)),
        "actual_project_weeks": MetadataValue.int(len(actual)),
        "project_run_status": MetadataValue.text(run[4]),
        "problems": MetadataValue.json(problems),
        "query": MetadataValue.text("SQL rows reconciled against exact-season roster, weeks, five keys, numeric evidence and source pins"),
    })
