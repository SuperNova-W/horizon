"""T4.2 persistence asset for code, consistency and tenure metrics."""
from collections import Counter

from dagster import AssetCheckExecutionContext, AssetCheckResult, AssetExecutionContext, AssetKey, MetadataValue, asset, asset_check

from ..ranking import store
from ..ranking.metrics_code import CODE_TENURE_METRIC_KEYS, compute_code_and_tenure_metrics
from ..storage import PostgresResource


@asset(
    key=AssetKey(["horizon_ranking", "code_and_tenure_metrics"]),
    deps=[
        AssetKey(["horizon_ranking", "ranked_members"]),
        AssetKey(["horizon_gt_features", "persist_engineering_contribution"]),
        AssetKey(["horizon_gt_features", "persist_blame_commit_summary"]),
        AssetKey(["horizon_gt_features", "persist_git_commit_history"]),
    ],
    group_name="21_ranking_metrics",
    kinds={"python", "postgres"},
    owners=["team:MichaelHiddenMB"],
    tags={"spec": "T4.2"},
    description="T4.2: Computes code ownership, Git consistency, end loading and tenure metrics for each ranked member.",
    metadata={"table": "horizon_ranking.metric_values", "track_owner": "team:MichaelHiddenMB", "feature": "T4.2"},
)
def code_and_tenure_metrics(context: AssetExecutionContext, postgres: PostgresResource) -> int:
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id, for_update=True)
        if run is None:
            raise RuntimeError(f"No T4.1 ranking run for Dagster run {context.run.run_id}.")
        if run.status != "running" or run.is_final:
            members = connection.execute("""SELECT authentik_user_pk,project_pk,role
                FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s""", (run.ranking_run_id,)).fetchall()
            existing = connection.execute("""SELECT count(*),
                    count(*) FILTER (WHERE raw_value IS NULL),
                    count(*) FILTER (WHERE raw_value IS NULL AND missing_reason IS NULL)
                FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s)""",
                (run.ranking_run_id, list(CODE_TENURE_METRIC_KEYS))).fetchone()
            if members:
                expected = {
                    "engineer": {"files_majority_owned","non_boundary_lines","surviving_commits","active_week_ratio","end_loading","tenure_semesters"},
                    "tech_lead": {"files_majority_owned","non_boundary_lines","team_end_loading","tenure_semesters"},
                }
                prior = connection.execute("""SELECT authentik_user_pk,project_pk,array_agg(metric_key)
                    FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s)
                    GROUP BY authentik_user_pk,project_pk""", (run.ranking_run_id,list(CODE_TENURE_METRIC_KEYS))).fetchall()
                keys_by_member = {(user, project): set(keys) for user, project, keys in prior}
                member_keys = {(user, project) for user, project, _role in members}
                if set(keys_by_member) != member_keys or any(keys_by_member.get((user, project), set()) != expected[role] for user, project, role in members) or existing[2]:
                    raise RuntimeError("Terminal ranking run has incomplete T4.2 rows; refusing immutable replay.")
            elif existing[0]:
                raise RuntimeError("Terminal empty ranking snapshot unexpectedly has T4.2 rows; refusing immutable replay.")
            context.add_output_metadata({"ranking_run_id": MetadataValue.text(run.ranking_run_id), "persisted_rows": MetadataValue.int(existing[0]), "ranked_members": MetadataValue.int(len(members)), "null_rows": MetadataValue.int(existing[1]), "retry": MetadataValue.text("read-only terminal replay")})
            return existing[0]
        # The run lock is held through reads and replacement. Immutable T4.1
        # runs fail before any metric rows are touched; transaction rolls back.
        run = store.assert_run_writable(connection, run.ranking_run_id)
        ranked = connection.execute("""SELECT r.authentik_user_pk,r.project_pk,r.role,r.tenure_semesters,
                    r.window_start,r.window_end,p.window_start,p.window_end
                FROM horizon_ranking.ranked_members r
                JOIN horizon_gt_features.projects p USING (project_pk)
                WHERE r.ranking_run_id=%s ORDER BY r.project_pk,r.authentik_user_pk""", (run.ranking_run_id,)).fetchall()
        members = [dict(authentik_user_pk=x[0], project_pk=x[1], role=x[2], tenure_semesters=x[3], window_start=x[4], window_end=x[7]) for x in ranked]
        team_by_project: dict[str, set[str]] = {}
        for project_pk, user_pk, roles in connection.execute("""SELECT project_pk,authentik_user_pk,roles
            FROM horizon_gt_features.project_members WHERE project_pk = ANY(%s)""", ([m["project_pk"] for m in members],)).fetchall():
            if "engineer" in roles or "tech_lead" in roles:
                team_by_project.setdefault(project_pk, set()).add(user_pk)
        out = []
        for member in members:
            project_pk = member["project_pk"]
            repo_rows = connection.execute("""SELECT organization,repository FROM horizon_gt_features.project_repositories
                WHERE project_pk=%s ORDER BY organization,repository""", (project_pk,)).fetchall()
            repos = [dict(organization=x[0], repository=x[1]) for x in repo_rows]
            pairs = [(r["organization"], r["repository"]) for r in repos]
            if not pairs:
                contributions = summaries = activities = commits = []
            else:
                source_run_map = run.source_runs
                contributions, summaries, activities, commits = [], [], [], []
                for repo in repos:
                    org, name = repo["organization"], repo["repository"]
                    slug = f"{org}/{name}"; source_id = source_run_map.get(slug)
                    if source_id:
                        contributions.extend(dict(zip(("run_id","organization","repository","authentik_user_pk","majority_owned_files","non_boundary_surviving_lines"), row)) for row in connection.execute("""SELECT run_id,organization,repository,authentik_user_pk,majority_owned_files,non_boundary_surviving_lines FROM horizon_gt_features.engineering_contribution WHERE run_id=%s AND organization=%s AND repository=%s""", (source_id,org,name)).fetchall())
                        summaries.extend(dict(zip(("run_id","organization","repository","commit_sha","authentik_user_pk","eligible"), row)) for row in connection.execute("""SELECT run_id,organization,repository,commit_sha,authentik_user_pk,eligible FROM horizon_gt_features.blame_commit_summary WHERE run_id=%s AND organization=%s AND repository=%s""", (source_id,org,name)).fetchall())
                    activities.extend(dict(zip(("organization","repository","authentik_user_pk","activity_at","source","eligible_lines_changed"), row)) for row in connection.execute("""SELECT organization,repository,authentik_user_pk,activity_at,source,eligible_lines_changed FROM horizon_gt_features.member_commit_activity WHERE organization=%s AND repository=%s AND activity_at<=%s""", (org,name,run.as_of)).fetchall())
                    commits.extend(dict(zip(("organization","repository","authentik_user_pk","authored_at","eligible_lines_added","on_default_branch","commit_sha"), row)) for row in connection.execute("""SELECT organization,repository,authentik_user_pk,authored_at,eligible_lines_added,on_default_branch,commit_sha FROM horizon_gt_features.git_commits WHERE organization=%s AND repository=%s AND authored_at<=%s""", (org,name,run.as_of)).fetchall())
            values = compute_code_and_tenure_metrics(member=member, team_member_pks=team_by_project.get(project_pk,set()), repositories=repos, source_runs=run.source_runs, contributions=contributions, blame_summaries=summaries, activities=activities, commits=commits, as_of=run.as_of)
            bucket_map = {"files_majority_owned": "own_code" if member["role"] == "tech_lead" else "code_ownership", "non_boundary_lines": "own_code" if member["role"] == "tech_lead" else "code_ownership", "surviving_commits": "code_ownership", "active_week_ratio": "consistency", "end_loading": "consistency", "team_end_loading": "team_consistency", "tenure_semesters": "club_engagement"}
            out.extend((member["authentik_user_pk"], project_pk, bucket_map[v.metric_key], v) for v in values)
        count = store.replace_metric_values(connection, run.ranking_run_id, out, metric_keys=CODE_TENURE_METRIC_KEYS)
        null_count = sum(v.raw_value is None for *_, v in out)
        context.add_output_metadata({"ranking_run_id": MetadataValue.text(run.ranking_run_id), "persisted_rows": MetadataValue.int(count), "ranked_members": MetadataValue.int(len(members)), "null_rows": MetadataValue.int(null_count), "null_reasons": MetadataValue.json(dict(Counter(v.missing_reason for *_, v in out if v.missing_reason))), "integrity": MetadataValue.text("one applicable T4.2 value per ranked member and metric")})
    return count


@asset_check(asset=code_and_tenure_metrics, name="code_tenure_metric_integrity", description="Every ranked member has one row for each role-applicable T4.2 metric; missing values carry a reason.")
def code_tenure_metric_integrity(context: AssetCheckExecutionContext, postgres: PostgresResource) -> AssetCheckResult:
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id)
        if run is None:
            return AssetCheckResult(passed=False, description="Ranking run is missing.")
        rows = connection.execute("""SELECT r.role,r.authentik_user_pk,r.project_pk,
                array_remove(array_agg(m.metric_key),NULL),count(m.metric_key),
                count(*) FILTER (WHERE m.metric_key IS NOT NULL AND m.raw_value IS NULL),
                count(*) FILTER (WHERE m.metric_key IS NOT NULL AND m.raw_value IS NULL AND m.missing_reason IS NULL)
            FROM horizon_ranking.ranked_members r LEFT JOIN horizon_ranking.metric_values m
              ON m.ranking_run_id=r.ranking_run_id AND m.authentik_user_pk=r.authentik_user_pk AND m.project_pk=r.project_pk
             AND m.metric_key=ANY(%s)
            WHERE r.ranking_run_id=%s GROUP BY r.role,r.authentik_user_pk,r.project_pk""", (list(CODE_TENURE_METRIC_KEYS),run.ranking_run_id)).fetchall()
        applicable = {
            "engineer": {"files_majority_owned","non_boundary_lines","surviving_commits","active_week_ratio","end_loading","tenure_semesters"},
            "tech_lead": {"files_majority_owned","non_boundary_lines","team_end_loading","tenure_semesters"},
        }
        bad = sum(1 for role, _user, _project, keys, _count, _nulls, missing_reason in rows if set(keys) != applicable[role] or missing_reason)
        total = sum(row[4] for row in rows)
        nulls = sum(row[5] for row in rows)
    return AssetCheckResult(passed=bad == 0, description="Role-specific T4.2 rows are complete and NULL values explain why." if bad == 0 else "T4.2 rows are missing or role-inapplicable metrics were written.", metadata={"checked_rows": MetadataValue.int(total), "null_rows": MetadataValue.int(nulls), "integrity_violations": MetadataValue.int(bad)})
