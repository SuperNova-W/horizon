"""Tell Horizon when it judged a SOW task wrongly, and see how often it is right.

An answer given here decides that task from the next signals run on. It is also shown to the model as a
reviewed example whenever a similar task comes up, in any project or semester, so write a reason that
explains what counts as proof for that kind of task.

Commands (projects are matched by name, Gitea org or key; tasks by key or full title):

    list     tasks of the latest published run that Horizon could not confirm and nobody has answered
    set      record the right answer:  set "Agroecology Lab" task-10 done --by yash --reason "..."
             Agreeing with Horizon is useful too: it adds to the score.
             Add --outside when the work happened but the repository cannot show it (a demo, a paper, user
             testing). The task is then done, but the answer is not an example and not scored: Horizon was
             right that there was no evidence.
    finish   the whole project was delivered:  finish "Agroecology Lab" --by yash --reason "..."
             Marks every task Horizon could not confirm as done outside the repository (see --outside).
             Tasks a person already answered keep their answer.
    score    compare Horizon's own answers with the ones people gave
    rejudge  forget the stored judgments of a project's unconfirmed tasks, so the next signals run asks
             again with today's documents and examples
"""
from __future__ import annotations

import argparse
import sys

import psycopg

from pipeline.config import get_pipeline_settings

ANSWERS = ("done", "partial", "not_done")
# Horizon's own answer, before any correction, by the rule in sow_matching.derive_completion.
_TASKS = """
WITH run AS (SELECT run_id,as_of FROM horizon_projects.project_runs WHERE status='published'
              ORDER BY as_of DESC,run_id DESC LIMIT 1),
links AS (
  SELECT m.task_id,m.confidence,(p.merged AND p.merged_at<=run.as_of) AS landed,
         (p.closed_at IS NULL OR p.closed_at>run.as_of) AS open
    FROM horizon_projects.sow_task_matches m JOIN run USING (run_id)
    JOIN horizon_gt_features.gitea_pull_requests p
      ON (p.organization,p.repository,p.number)=(m.organization,m.repository,m.pr_number)
  UNION ALL
  SELECT m.task_id,m.confidence,TRUE,FALSE FROM horizon_projects.sow_task_commit_matches m JOIN run USING (run_id)),
answers AS (SELECT DISTINCT ON (task_id) task_id,completion,is_example FROM horizon_projects.sow_task_overrides
             WHERE completion IS NOT NULL ORDER BY task_id,set_at DESC,override_id DESC)
SELECT p.friendly_name,p.gitea_org,t.project_pk,t.task_key,t.title,t.task_id,
       CASE WHEN bool_or(l.confidence='high' AND l.landed) THEN 'done'
            WHEN bool_or(l.landed OR l.open) THEN 'partial' ELSE 'not_done' END,
       a.completion,a.is_example
  FROM run JOIN horizon_projects.sow_task_status s USING (run_id)
  JOIN horizon_projects.sow_tasks t ON t.task_id=s.task_id
  JOIN horizon_gt_features.projects p ON p.project_pk=t.project_pk
  LEFT JOIN links l ON l.task_id=t.task_id LEFT JOIN answers a ON a.task_id=t.task_id
 GROUP BY 1,2,3,4,5,6,a.completion,a.is_example,t.sort_order ORDER BY p.friendly_name,t.sort_order"""


def tasks(connection, project: str | None = None) -> list[dict]:
    keys = ("project", "org", "project_pk", "task_key", "title", "task_id", "horizon", "person", "example")
    rows = [dict(zip(keys, row)) for row in connection.execute(_TASKS).fetchall()]
    wanted = (project or "").casefold()
    return [r for r in rows if not wanted or wanted in ((r["project"] or "").casefold(), (r["org"] or "").casefold(),
                                                        r["project_pk"].casefold())]


def record(connection, project: str, task_key: str, completion: str, reason: str, by: str,
           outside: bool = False) -> str:
    wanted = task_key.strip().casefold()
    found = [r for r in tasks(connection, project) if wanted in (r["task_key"].casefold(), r["title"].casefold())]
    if len(found) != 1:
        raise ValueError(f"No single task {task_key!r} in {project!r} in the latest published run; see `list`.")
    if len(reason.split()) < 4:
        raise ValueError("Give a reason of at least a few words: it teaches later judgments.")
    connection.execute("""INSERT INTO horizon_projects.sow_task_overrides (task_id,completion,reason,set_by_pk,is_example,set_at)
        VALUES (%s,%s,%s,%s,%s,clock_timestamp())""", (found[0]["task_id"], completion, reason.strip(), by, not outside))
    return f'{found[0]["project"]}: {found[0]["title"]}: {found[0]["horizon"]} -> {completion}'


def finish(connection, project: str, reason: str, by: str) -> list[str]:
    rows = tasks(connection, project)
    if len({r["project_pk"] for r in rows}) != 1:
        raise ValueError(f"No single project {project!r} in the latest published run; see `list`.")
    return [record(connection, project, r["task_key"], "done", reason, by, outside=True)
            for r in rows if r["horizon"] != "done" and not r["person"]]


def score(rows: list[dict]) -> list[str]:
    """Agreement per project. Credit for unfinished work is worse than asking about finished work."""
    lines, answered = [], [r for r in rows if r["person"] and r.get("example", True)]
    for project in dict.fromkeys(r["project"] for r in answered):
        mine = [r for r in answered if r["project"] == project]
        right = sum(r["horizon"] == r["person"] for r in mine)
        lines.append(f"{project}: {right} of {len(mine)} right")
        for r in mine:
            if r["horizon"] != r["person"]:
                kind = "too generous" if ANSWERS.index(r["horizon"]) < ANSWERS.index(r["person"]) else "missed"
                lines.append(f'  {kind}: {r["task_key"]} {r["title"]} (Horizon {r["horizon"]}, person {r["person"]})')
    if not answered:
        return ["Nobody has answered any task yet. Use `set`, also for tasks Horizon got right."]
    right = sum(r["horizon"] == r["person"] for r in answered)
    return [*lines, f"All projects: {right} of {len(answered)} right ({right / len(answered):.0%})"]


def rejudge(connection, project: str) -> int:
    """Drop stored judgments for tasks Horizon has not confirmed. Confirmed tasks keep theirs, so asking
    again cannot take finished work away."""
    from pipeline.projects.assets import _selected_tasks
    from pipeline.projects.sow_matching import task_sha256
    from types import SimpleNamespace
    unsure = {str(r["task_id"]) for r in tasks(connection, project) if r["horizon"] != "done"}
    if not unsure:
        return 0
    season, year, as_of = connection.execute("""SELECT season_type,season_year,as_of FROM horizon_projects.project_runs
        WHERE status='published' ORDER BY as_of DESC,run_id DESC LIMIT 1""").fetchone()
    selected = _selected_tasks(connection, SimpleNamespace(season_type=season, season_year=year, as_of=as_of))
    shas = [task_sha256(t) for t in selected if str(t["task_id"]) in unsure]
    return connection.execute("DELETE FROM horizon_projects.sow_match_judgments WHERE task_sha256=ANY(%s)",
                              (shas,)).rowcount


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list").add_argument("project", nargs="?")
    commands.add_parser("score").add_argument("project", nargs="?")
    commands.add_parser("rejudge").add_argument("project")
    finisher = commands.add_parser("finish")
    finisher.add_argument("project")
    finisher.add_argument("--reason", required=True)
    finisher.add_argument("--by", required=True, help="who decided")
    setter = commands.add_parser("set")
    setter.add_argument("project")
    setter.add_argument("task")
    setter.add_argument("completion", choices=ANSWERS)
    setter.add_argument("--reason", required=True)
    setter.add_argument("--by", required=True, help="who decided")
    setter.add_argument("--outside", action="store_true", help="done outside the repository: not an example, not scored")
    options = parser.parse_args(argv)
    database_url = (get_pipeline_settings().database_url or "").strip()
    if not database_url:
        print("HORIZON_DATABASE_URL is not set.", file=sys.stderr)
        return 1
    with psycopg.connect(database_url, connect_timeout=10) as connection:
        print(f"Database: {connection.info.dbname} on {connection.info.host}", file=sys.stderr)
        if options.command == "set":
            try:
                print(record(connection, options.project, options.task, options.completion, options.reason, options.by,
                             options.outside))
            except ValueError as error:
                print(error, file=sys.stderr)
                return 1
            return 0
        if options.command == "finish":
            try:
                print("\n".join(finish(connection, options.project, options.reason, options.by))
                      or "Every task was already confirmed.")
            except ValueError as error:
                print(error, file=sys.stderr)
                return 1
            return 0
        if options.command == "rejudge":
            print(f"{rejudge(connection, options.project)} stored judgments dropped; the next signals run asks again.")
            return 0
        rows = tasks(connection, options.project)
        if options.command == "score":
            print("\n".join(score(rows)))
            return 0
        for r in rows:
            if r["horizon"] != "done" and not r["person"]:
                print(f'{r["project"]} | {r["task_key"]} | {r["horizon"]} | {r["title"]}')
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
