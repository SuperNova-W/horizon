"""T4.4 frozen-project SOW delivery metrics and guarded persistence."""
from collections import Counter
from math import isfinite

from dagster import AssetCheckExecutionContext, AssetCheckResult, AssetExecutionContext, AssetKey, MetadataValue, asset, asset_check

from ..projects.read_models import ProjectTimelineDocument
from ..ranking import store
from ..ranking.metrics_code import MetricValue
from ..ranking.metrics_delivery import ENGINEER_KEYS, LEAD_KEYS, compute_delivery_metrics
from ..storage import PostgresResource

ALL_KEYS = ENGINEER_KEYS + LEAD_KEYS
BUCKETS = {"verified_completion": "delivery", "on_time_rate": "delivery",
           "team_verified_completion": "team_delivery", "team_on_time_rate": "team_delivery"}


def _role_keys(role: str) -> set[str]:
    return set(ENGINEER_KEYS if role == "engineer" else LEAD_KEYS)


def _metric_row_is_valid(role: str, key: str, value: float | None, reason: str | None) -> bool:
    if key not in _role_keys(role):
        return False
    if value is None:
        allowed = {
            "verified_completion": {"no_sow", "no_owned_tasks"},
            "on_time_rate": {"no_sow", "no_owned_tasks", "no_done_tasks"},
            "team_verified_completion": {"no_sow", "no_due_tasks"},
            "team_on_time_rate": {"no_sow", "no_done_tasks"},
        }[key]
        return reason in allowed
    return reason is None and isfinite(value) and 0.0 <= value <= 1.0


def _selected_project_inputs(connection, run):
    """Resolve only immutable published project selection proof, then private values."""
    if run.project_run_id is None:
        return {}, {}
    project_run = connection.execute("""SELECT season_type,season_year,as_of,status
        FROM horizon_projects.project_runs WHERE run_id=%s FOR SHARE""", (run.project_run_id,)).fetchone()
    if project_run is None or project_run[3] != "published":
        raise RuntimeError("pinned project run is absent or not published")
    if project_run[:2] != (run.season_type, run.season_year) or project_run[2] > run.as_of:
        raise RuntimeError("pinned project run has a mismatched season or future as_of")
    ledger = connection.execute("""SELECT season_type,season_year,as_of FROM horizon_api.publication_runs
        WHERE domain='projects' AND run_id=%s""", (run.project_run_id,)).fetchone()
    if ledger is None or ledger != project_run[:3]:
        raise RuntimeError("pinned project publication ledger is missing or inconsistent")
    summaries = connection.execute("""SELECT project_pk,as_of,window_end,has_sow
        FROM horizon_api.project_summaries WHERE run_id=%s AND season_type=%s AND season_year=%s""",
        (run.project_run_id, run.season_type, run.season_year)).fetchall()
    summary_by_project = {row[0]: row for row in summaries}
    if len(summary_by_project) != len(summaries):
        raise RuntimeError("published project summary contains duplicate identities")
    # A stray timeline without its matching frozen summary is corruption.
    timeline_rows = connection.execute("""SELECT project_pk,document FROM horizon_api.project_sow_timeline
        WHERE run_id=%s""", (run.project_run_id,)).fetchall()
    timelines = {row[0]: row[1] for row in timeline_rows}
    if len(timelines) != len(timeline_rows) or set(timelines) - set(summary_by_project):
        raise RuntimeError("published project timeline does not match frozen summaries")
    member_projects = {m[0] for m in connection.execute(
        "SELECT DISTINCT project_pk FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (run.ranking_run_id,)).fetchall()}
    results = {}
    for project_pk in member_projects:
        summary = summary_by_project.get(project_pk)
        if summary is None or not summary[3]:
            results[project_pk] = (False, [], {}, [], None)
            continue
        document = ProjectTimelineDocument.model_validate(timelines.get(project_pk))
        if (document.run_id != run.project_run_id or document.project_pk != project_pk
                or document.as_of != project_run[2] or summary[1] != project_run[2]
                or document.sow is None or document.progress.total != len(document.tasks)):
            raise RuntimeError("published SOW timeline is missing or inconsistent")
        task_ids = [task.task_id for task in document.tasks]
        if len(task_ids) != len(set(task_ids)):
            raise RuntimeError("published SOW timeline contains duplicate task IDs")
        task_rows = connection.execute("""SELECT t.task_id::text,t.task_key,t.project_pk,t.due_date,
                    b.breakdown_id::text,b.sow_id,d.project_pk,d.season_type,d.season_year
                FROM horizon_projects.sow_tasks t JOIN horizon_projects.sow_breakdowns b USING (breakdown_id)
                JOIN horizon_projects.sow_documents d USING (sow_id)
                WHERE t.task_id=ANY(%s::uuid[]) ORDER BY t.task_id""", (task_ids,)).fetchall() if task_ids else []
        if len(task_rows) != len(task_ids) or any(row[2] != project_pk or row[6] != project_pk
                or row[7:9] != (run.season_type, run.season_year) for row in task_rows):
            raise RuntimeError("published SOW task IDs do not resolve to this project and season")
        sow_ids = {row[5] for row in task_rows}
        breakdown_ids = {row[4] for row in task_rows}
        if len(sow_ids) > 1 or len(breakdown_ids) > 1:
            raise RuntimeError("published SOW task IDs cross breakdowns")
        if task_rows and next(iter(sow_ids)) != document.sow.sow_id:
            raise RuntimeError("published SOW identity does not match private task rows")
        # Valid empty SOW manifests are accepted only when the SOW exists in private source.
        if not task_rows:
            sow = connection.execute("""SELECT project_pk,season_type,season_year FROM horizon_projects.sow_documents
                WHERE sow_id=%s""", (document.sow.sow_id,)).fetchone()
            if sow != (project_pk, run.season_type, run.season_year):
                raise RuntimeError("empty published SOW identity does not resolve")
        status_rows = connection.execute("""SELECT s.task_id::text,s.as_of,s.completion,s.completion_value,s.completed_at,
                    s.owner_pks FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING(task_id)
                WHERE s.run_id=%s AND t.project_pk=%s ORDER BY s.task_id""", (run.project_run_id, project_pk)).fetchall()
        if {row[0] for row in status_rows} != set(task_ids) or any(row[1] != project_run[2] for row in status_rows):
            raise RuntimeError("selected SOW status rows do not exactly match the frozen task manifest")
        tasks = [dict(task_id=row[0], task_key=row[1], project_pk=row[2], due_date=row[3]) for row in task_rows]
        statuses = {row[0]: dict(completion=row[2], completion_value=row[3], completed_at=row[4], owner_pks=list(row[5]), pr_numbers=[])
                    for row in status_rows}
        pr_rows = connection.execute("""SELECT m.task_id::text,m.pr_number FROM horizon_projects.sow_task_matches m
            WHERE m.run_id=%s AND m.task_id=ANY(%s::uuid[]) ORDER BY m.task_id,m.pr_number""",
            (run.project_run_id, task_ids)).fetchall() if task_ids else []
        for task_id, number in pr_rows:
            statuses[task_id]["pr_numbers"].append(int(number))
        overrides = [dict(override_id=row[0],task_id=row[1],completion=row[2],owner_pks=row[3],set_at=row[4])
            for row in connection.execute("""SELECT o.override_id::text,o.task_id::text,o.completion,o.owner_pks,o.set_at
                FROM horizon_projects.sow_task_overrides o WHERE o.task_id=ANY(%s::uuid[]) AND o.set_at<=%s
                ORDER BY o.task_id,o.set_at,o.override_id""", (task_ids,run.as_of)).fetchall()] if task_ids else []
        results[project_pk] = (True, tasks, statuses, overrides, summary[2])
    return results, member_projects


@asset(key=AssetKey(["horizon_ranking", "delivery_metrics"]),
       deps=[AssetKey(["horizon_ranking", "ranked_members"]), AssetKey(["horizon_projects", "sow_task_status"])],
       group_name="21_ranking_metrics", kinds={"python", "postgres"}, owners=["team:MichaelHiddenMB"],
       tags={"spec": "T4.4"},
       description="T4.4: Computes frozen published SOW delivery metrics for ranked engineers and tech leads.",
       metadata={"table":"horizon_ranking.metric_values","track_owner":"team:MichaelHiddenMB","feature":"T4.4"})
def delivery_metrics(context: AssetExecutionContext, postgres: PostgresResource) -> int:
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id, for_update=True)
        if run is None:
            raise RuntimeError("No T4.1 ranking run exists for this Dagster run.")
        members = connection.execute("""SELECT authentik_user_pk,project_pk,role FROM horizon_ranking.ranked_members
            WHERE ranking_run_id=%s ORDER BY project_pk,authentik_user_pk""", (run.ranking_run_id,)).fetchall()
        if run.status != "running" or run.is_final:
            prior = connection.execute("""SELECT authentik_user_pk,project_pk,metric_key,raw_value,missing_reason
                FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s)""",
                (run.ranking_run_id,list(ALL_KEYS))).fetchall()
            expected = {(u,p):_role_keys(role) for u,p,role in members}
            actual = {}
            for user,project,key,_value,_reason in prior:
                actual.setdefault((user,project),set()).add(key)
            if actual != expected:
                raise RuntimeError("Terminal ranking run has incomplete T4.4 metrics; refusing immutable replay.")
            context.add_output_metadata({
                "ranking_run_id":MetadataValue.text(run.ranking_run_id),
                "persisted_rows":MetadataValue.int(len(prior)),
                "ranked_members":MetadataValue.int(len(members)),
                "null_rows":MetadataValue.int(sum(row[3] is None for row in prior)),
                "null_reasons":MetadataValue.json(dict(Counter(row[4] for row in prior if row[3] is None and row[4]))),
                "retry":MetadataValue.text("read-only terminal replay"),
            })
            return len(prior)
        store.assert_run_writable(connection, run.ranking_run_id)
        project_inputs, _ = _selected_project_inputs(connection, run)
        out = []
        for user, project, role in members:
            if role not in {"engineer","tech_lead"}:
                raise RuntimeError("ranked snapshot contains an unsupported T4.4 role")
            selected = project_inputs.get(project, (False, [], {}, [], None))
            has_sow, tasks, statuses, overrides, window_end = selected
            values = compute_delivery_metrics(member={"authentik_user_pk":user,"role":role},tasks=tasks,
                statuses=statuses,overrides=overrides,as_of=run.as_of,window_end=window_end or run.as_of.astimezone().date(),has_sow=has_sow)
            out.extend((user,project,BUCKETS[v.metric_key],v) for v in values)
        count = store.replace_metric_values(connection,run.ranking_run_id,out,metric_keys=ALL_KEYS)
        context.add_output_metadata({"ranking_run_id":MetadataValue.text(run.ranking_run_id),"persisted_rows":MetadataValue.int(count),
            "ranked_members":MetadataValue.int(len(members)),"null_rows":MetadataValue.int(sum(v.raw_value is None for *_,v in out)),
            "null_reasons":MetadataValue.json(dict(Counter(v.missing_reason for *_,v in out if v.missing_reason)))})
        return count


@asset_check(asset=delivery_metrics,name="delivery_metric_integrity",description="Every ranked member has exactly the two role-applicable T4.4 rows.")
def delivery_metric_integrity(context: AssetCheckExecutionContext, postgres: PostgresResource) -> AssetCheckResult:
    with postgres.connect() as connection:
        run=store.read_ranking_run(connection,context.run.run_id)
        if run is None:
            return AssetCheckResult(passed=False,description="Ranking run is missing.")
        rows=connection.execute("""SELECT r.role,r.authentik_user_pk,r.project_pk,
                m.metric_key,m.raw_value,m.missing_reason
            FROM horizon_ranking.ranked_members r LEFT JOIN horizon_ranking.metric_values m
              ON m.ranking_run_id=r.ranking_run_id AND m.authentik_user_pk=r.authentik_user_pk AND m.project_pk=r.project_pk
             AND m.metric_key=ANY(%s) WHERE r.ranking_run_id=%s""",
             (list(ALL_KEYS),run.ranking_run_id)).fetchall()
    grouped={}
    for role,user,project,key,value,reason in rows:
        state=grouped.setdefault((role,user,project),{"keys":set(),"invalid":False})
        if key is not None:
            state["keys"].add(key)
            state["invalid"] |= not _metric_row_is_valid(role,key,value,reason)
    bad=sum(state["keys"]!=_role_keys(role) or state["invalid"] for (role,_u,_p),state in grouped.items())
    return AssetCheckResult(passed=bad==0,description="Role-specific T4.4 rows are complete and values/reasons are valid." if bad==0 else "T4.4 rows are missing, duplicated, non-finite/out-of-range, or have invalid missing reasons.",
        metadata={"members":MetadataValue.int(len(grouped)),"integrity_violations":MetadataValue.int(bad)})
