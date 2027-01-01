"""Registered stage that stores week-over-week project changes before publication.

Writes ``horizon_projects.project_weekly_changes`` for the run. ``publish_projects`` copies the
rows to ``horizon_api.project_weekly_changes`` in its publication transaction, so the dashboard
only ever sees changes that belong to the publication it is reading.
"""

from datetime import datetime, time, timedelta

from dagster import (AssetCheckExecutionContext, AssetCheckResult, AssetExecutionContext, AssetIn, AssetKey,
                     Failure, MetadataValue, asset, asset_check)
from psycopg.types.json import Jsonb

from ..academic_calendar import semester as academic_semester
from ..health_rubric import latest_complete_week_anchor
from ..storage import PostgresResource
from .assets import ProjectRun
from .run_metrics import NEW_YORK
from .weekly_changes import (ACTIVITY_METRICS, Baseline, FlagState, HealthState, ProjectState, TaskState,
                             compute_project_changes, week_monday)

COLUMNS = ("change_key", "category", "direction", "week_start", "baseline_run_id", "previous_value",
           "current_value", "delta", "notable", "priority", "message", "evidence")


def find_baseline_run(connection, project_run: ProjectRun) -> tuple[str, datetime] | None:
    """The last published run of the season whose as_of falls before this run's calendar week."""
    week_start = week_monday(project_run.as_of.astimezone(NEW_YORK).date())
    cutoff = datetime.combine(week_start, time.min, tzinfo=NEW_YORK)
    return connection.execute("""SELECT run_id,as_of FROM horizon_projects.project_runs
        WHERE season_type=%s AND season_year=%s AND status='published' AND run_id<>%s AND as_of<%s
        ORDER BY as_of DESC,published_at DESC NULLS LAST,run_id DESC LIMIT 1""",
        (project_run.season_type, project_run.season_year, project_run.run_id, cutoff)).fetchone()


def load_project_states(connection, run_id: str) -> dict[str, ProjectState]:
    """Health, SOW task status and risk flags for every project with a health row in the run."""
    health = {pk: HealthState(rubric, None if score is None else float(score), status)
              for pk, rubric, score, status in connection.execute(
                  """SELECT project_pk,rubric_version,health_score,health_status FROM horizon_projects.project_health
                     WHERE run_id=%s ORDER BY project_pk""", (run_id,)).fetchall()}
    tasks: dict[str, list[TaskState]] = {}
    for pk, task_id, breakdown_id, title, completion, timeline in connection.execute(
            """SELECT t.project_pk,t.task_id,t.breakdown_id,t.title,s.completion,s.timeline_status
               FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING (task_id)
               WHERE s.run_id=%s ORDER BY t.project_pk,t.due_date NULLS LAST,t.sort_order,t.task_key""",
            (run_id,)).fetchall():
        tasks.setdefault(pk, []).append(TaskState(str(task_id), str(breakdown_id), title, completion, timeline))
    flags: dict[str, dict[str, FlagState]] = {}
    for pk, key, severity, message in connection.execute(
            """SELECT project_pk,flag_key,severity,message FROM horizon_projects.project_risk_flags
               WHERE run_id=%s ORDER BY project_pk,flag_key""", (run_id,)).fetchall():
        flags.setdefault(pk, {})[key] = FlagState(severity, message)
    return {pk: ProjectState(state, tuple(tasks.get(pk, ())), flags.get(pk, {})) for pk, state in health.items()}


@asset(key=AssetKey(["horizon_projects", "project_weekly_changes"]),
       ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
            "project_health": AssetIn(["horizon_projects", "project_health"])},
       group_name="14_project_health", kinds={"python", "postgres"}, owners=["team:innovateshah"],
       tags={"spec": "T5.8"},
       description=("Compares each project with last week's published snapshot (health, SOW tasks, risk flags) "
                    "and its previous week of PR activity, and stores every comparison."),
       metadata={"table": "horizon_projects.project_weekly_changes", "privacy": "private"})
def project_weekly_changes(context: AssetExecutionContext, project_run: ProjectRun, project_health: int,
                           postgres: PostgresResource) -> int:
    del project_health  # ordering only: health rows must exist for this run
    today = project_run.as_of.astimezone(NEW_YORK).date()
    run_week = week_monday(today)
    latest_week = latest_complete_week_anchor(today)
    term = academic_semester(project_run.season_type, project_run.season_year)
    with postgres.connect() as connection:
        run = connection.execute("SELECT status FROM horizon_projects.project_runs WHERE run_id=%s FOR UPDATE",
                                 (project_run.run_id,)).fetchone()
        if run is None or run[0] == "failed":
            raise Failure(description="Weekly changes need a live project run.")
        if run[0] == "published":
            count = connection.execute("SELECT count(*) FROM horizon_projects.project_weekly_changes WHERE run_id=%s",
                                       (project_run.run_id,)).fetchone()[0]
            context.add_output_metadata({"project_run_id": MetadataValue.text(project_run.run_id),
                                         "rows": MetadataValue.int(count), "replay": MetadataValue.text("read-only")})
            return count
        current = load_project_states(connection, project_run.run_id)
        found = find_baseline_run(connection, project_run)
        baseline = None
        if found is not None:
            baseline_week = week_monday(found[1].astimezone(NEW_YORK).date())
            baseline = Baseline(found[0], baseline_week, load_project_states(connection, found[0]))
        metrics: dict[str, dict] = {}
        for pk, week, key, value in connection.execute(
                """SELECT project_pk,week_start,metric_key,value FROM horizon_projects.project_metrics
                   WHERE run_id=%s AND metric_key=ANY(%s) AND week_start=ANY(%s)""",
                (project_run.run_id, list(ACTIVITY_METRICS),
                 [latest_week, latest_week - timedelta(days=7)])).fetchall():
            metrics.setdefault(pk, {})[(week, key)] = value
        rows = []
        for pk, state in current.items():
            for change in compute_project_changes(
                    current=state, baseline=baseline,
                    baseline_state=baseline.projects.get(pk) if baseline else None,
                    run_week=run_week, latest_complete_week=latest_week, metrics=metrics.get(pk, {}),
                    semester_over=term is not None and term.is_over(today)):
                rows.append((project_run.run_id, pk, *(Jsonb(change[c]) if c == "evidence" else change[c]
                                                       for c in COLUMNS)))
        connection.execute("DELETE FROM horizon_projects.project_weekly_changes WHERE run_id=%s",
                           (project_run.run_id,))
        if rows:
            connection.cursor().executemany(
                f"""INSERT INTO horizon_projects.project_weekly_changes (run_id,project_pk,{",".join(COLUMNS)})
                    VALUES ({",".join(["%s"] * (len(COLUMNS) + 2))})""", rows)
    notable = sum(1 for row in rows if row[2 + COLUMNS.index("notable")])
    context.add_output_metadata({
        "project_run_id": MetadataValue.text(project_run.run_id),
        "baseline_run_id": MetadataValue.text(baseline.run_id if baseline else "none"),
        "projects": MetadataValue.int(len(current)), "rows": MetadataValue.int(len(rows)),
        "notable_rows": MetadataValue.int(notable)})
    return len(rows)


@asset_check(asset=project_weekly_changes, name="project_weekly_changes_cover_every_project",
             additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"])})
def project_weekly_changes_cover_every_project(context: AssetCheckExecutionContext, project_weekly_changes: int,
                                               project_run: ProjectRun,
                                               postgres: PostgresResource) -> AssetCheckResult:
    del context, project_weekly_changes
    with postgres.connect() as connection:
        missing = connection.execute("""SELECT h.project_pk FROM horizon_projects.project_health h
            WHERE h.run_id=%s AND NOT EXISTS (SELECT 1 FROM horizon_projects.project_weekly_changes c
              WHERE c.run_id=h.run_id AND c.project_pk=h.project_pk AND c.change_key='baseline')
            ORDER BY h.project_pk""", (project_run.run_id,)).fetchall()
    passed = not missing
    return AssetCheckResult(passed=passed,
                            description=("Every project in the run has its weekly comparison rows." if passed else
                                         f"{len(missing)} projects have no weekly comparison rows."))
