"""Registered T5.9 findings stage over real T5.3/T5.4 inputs.

The only test-time stand-in is the typed T5.8 risk snapshot boundary. This
module never manufactures risk rows, findings completion, or public documents.
"""
import threading
import time
from datetime import timedelta
from typing import Any

from dagster import (AssetCheckExecutionContext, AssetCheckResult, AssetIn,
                     AssetKey, AssetExecutionContext, Failure, MetadataValue,
                     asset, asset_check)
from psycopg.types.json import Jsonb

from ..monitoring import is_fresh
from ..resources import SowBreakdownClient
from ..storage import PostgresResource
from .analysis_contracts import (CONTRACT_VERSION, ProjectRiskSnapshot,
                                 SowFindingsSnapshot, canonical_sha256,
                                 findings_rows_digest, risk_rows_digest)
from .assets import (ProjectRun, _lock_project_run, _selected_tasks)
from .sow_breakdown import PROMPT_VERSION as SOW_BREAKDOWN_PROMPT_VERSION
from ..academic_calendar import semester as academic_semester
from .project_prompts import load_project_prompts
from .risk import local_today
from .sow_findings import (MAX_FINDINGS, PROMPT_VERSION, build_messages, structured_call,
                           validate_tool_output)


MAX_CONCURRENT_PROVIDER_CALLS = 4
MAX_PROVIDER_ATTEMPTS = 2
RETRY_BACKOFF_SECONDS = 0.25
MAX_RETRY_BACKOFF_SECONDS = 1.0
_PROVIDER_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENT_PROVIDER_CALLS)


def _fail(message: str) -> None:
    raise Failure(description=message)


def _scope_row(connection, expected: ProjectRun, risk: ProjectRiskSnapshot) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    row = connection.execute(
        """SELECT season_type,season_year,as_of,source_runs,status,
                  health_baseline_run_id,health_baseline_frozen_at,
                  analysis_input_sha256,findings_manifest
             FROM horizon_projects.project_runs WHERE run_id=%s FOR UPDATE""",
        (expected.run_id,),
    ).fetchone()
    if row is None or (row[0], row[1], row[2], dict(row[3])) != (
        expected.season_type, expected.season_year, expected.as_of, expected.source_runs
    ):
        _fail("T5.9 ProjectRun scope/provenance is missing or changed.")
    if row[4] not in {"running", "computed", "published"}:
        _fail("T5.9 findings require a verifiable nonfailed business snapshot.")
    if row[6] is None:
        _fail("T5.9 requires T5.8 to freeze the same-season baseline before analysis.")
    if row[7] != risk.input_sha256:
        _fail("T5.9 risk completion fingerprint does not match the persisted analysis input.")
    if (risk.run_id, risk.season_type, risk.season_year, risk.as_of, risk.source_runs) != (
        expected.run_id, expected.season_type, expected.season_year,
        expected.as_of.astimezone(risk.as_of.tzinfo), expected.source_runs
    ):
        _fail("T5.9 risk completion belongs to a different business run or source scope.")

    projects = [dict(project_pk=item[0], window_start=item[1], window_end=item[2])
                for item in connection.execute(
        """SELECT project_pk,window_start,window_end FROM horizon_gt_features.projects
             WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",
        (expected.season_type, expected.season_year),
    ).fetchall()]
    if tuple(item["project_pk"] for item in projects) != risk.project_pks:
        _fail("T5.9 risk completion project roster does not match the nonarchived season roster.")
    return {"baseline_run_id": row[5], "baseline_frozen_at": row[6],
            "input_sha256": row[7], "findings_manifest": row[8],
            "status": row[4]}, projects


def _risk_rows(connection, expected: ProjectRun, project_pks: tuple[str, ...],
               risk: ProjectRiskSnapshot) -> list[dict[str, Any]]:
    if not connection.execute(
        "SELECT to_regclass('horizon_projects.project_risk_flags') IS NOT NULL"
    ).fetchone()[0]:
        _fail("T5.9 required T5.8 project_risk_flags SQL boundary is unavailable.")
    rows = connection.execute(
        """SELECT project_pk,flag_key,severity,message,evidence
             FROM horizon_projects.project_risk_flags WHERE run_id=%s
             ORDER BY project_pk,flag_key""", (expected.run_id,),
    ).fetchall()
    facts = [dict(project_pk=r[0], flag_key=r[1], severity=r[2], message=r[3], evidence=r[4])
             for r in rows]
    if any(item["project_pk"] not in project_pks for item in facts):
        _fail("T5.9 risk SQL contains a project outside the frozen season roster.")
    if risk_rows_digest(facts) != risk.risk_rows_sha256:
        _fail("T5.9 risk completion digest does not match persisted T5.8 SQL rows.")
    return facts


def _source_snapshot(connection, expected: ProjectRun, projects: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    proof = connection.execute(
        """SELECT dagster_run_id,retrieved_at,completed_at,row_counts,source_version
             FROM horizon_gt_features.source_fetch_runs
             WHERE source_key='sows' AND season_type=%s AND season_year=%s AND status='complete'
               AND retrieved_at<=%s
             ORDER BY retrieved_at DESC,completed_at DESC,dagster_run_id DESC LIMIT 1""",
        (expected.season_type, expected.season_year, expected.as_of),
    ).fetchone()
    if proof is None or not is_fresh(proof[1], expected.as_of):
        _fail("T5.9 SOW source has no fresh successful T5.3 fetch proof for this run.")
    later_fetch = connection.execute(
        """SELECT 1 FROM horizon_gt_features.source_fetch_runs
             WHERE source_key='sows' AND season_type=%s AND season_year=%s AND status='complete'
               AND retrieved_at>%s LIMIT 1""",
        (expected.season_type, expected.season_year, expected.as_of),
    ).fetchone()
    if later_fetch:
        _fail("T5.9 cannot reconstruct an older SOW snapshot after a newer successful source fetch.")
    fetch_run, retrieved_at, completed_at, counts, source_version = proof
    if not isinstance(counts, dict) or set(counts) != {"sow_documents"}:
        _fail("T5.9 T5.3 SOW fetch proof has malformed row counts.")
    expected_rows = counts["sow_documents"]
    if type(expected_rows) is not int or expected_rows < 0:
        _fail("T5.9 T5.3 SOW fetch proof has invalid row counts.")
    fetched_rows = connection.execute(
        """SELECT sow_id,project_pk,season_type,season_year,sha256,uploaded_at,
                  file_name,last_seen_fetch_run_id,is_current
             FROM horizon_projects.sow_documents WHERE last_seen_fetch_run_id=%s
             ORDER BY project_pk,sow_id""", (fetch_run,),
    ).fetchall()
    if len(fetched_rows) != expected_rows:
        _fail("T5.9 T5.3 SOW fetch count does not reconcile with persisted source rows.")
    project_ids = {item["project_pk"] for item in projects}
    selected: dict[str, dict[str, Any]] = {}
    for item in fetched_rows:
        (sow_id, project_pk, season_type, season_year, sha256, uploaded_at,
         file_name, marker, is_current) = item
        if (project_pk not in project_ids or season_type != expected.season_type
                or season_year != expected.season_year or uploaded_at > expected.as_of
                or marker != fetch_run):
            _fail("T5.9 T5.3 SOW rows do not match the fetched season/project/as-of scope.")
        if is_current:
            if project_pk in selected:
                _fail("T5.9 T5.3 SOW proof selected more than one current SOW for a project.")
            selected[project_pk] = dict(sow_id=sow_id, project_pk=project_pk, sha256=sha256,
                                        uploaded_at=uploaded_at, file_name=file_name)
    # The fetch proof must describe all current documents for the season. A
    # current row omitted from the successful export is unavailable evidence.
    current_mismatch = connection.execute(
        """SELECT count(*) FROM horizon_projects.sow_documents d
             JOIN horizon_gt_features.projects p ON p.project_pk=d.project_pk
            WHERE p.season_type=%s AND p.season_year=%s AND p.archived=FALSE
              AND d.season_type=%s AND d.season_year=%s AND d.is_current
              AND d.last_seen_fetch_run_id<>%s""",
        (expected.season_type, expected.season_year, expected.season_type,
         expected.season_year, fetch_run),
    ).fetchone()[0]
    if current_mismatch:
        _fail("T5.9 current SOW documents do not reconcile with the fresh successful T5.3 export.")
    snapshot = {"fetch_run_id": fetch_run, "retrieved_at": retrieved_at,
                "completed_at": completed_at, "row_counts": counts,
                "source_version": source_version}
    return snapshot, selected


def _selected_breakdowns(connection, expected: ProjectRun,
                         selected_sows: dict[str, dict[str, Any]]) -> dict[str, str]:
    if not selected_sows:
        return {}
    sow_ids = [doc["sow_id"] for doc in selected_sows.values()]
    rows = connection.execute(
        """SELECT d.project_pk,d.sow_id,b.breakdown_id,b.sha256,b.prompt_version,b.status
             FROM horizon_projects.sow_documents d
             JOIN horizon_projects.sow_breakdowns b USING (sow_id)
            WHERE d.sow_id=ANY(%s) AND d.is_current AND d.uploaded_at<=%s
              AND d.season_type=%s AND d.season_year=%s
              AND b.sha256=d.sha256 AND b.prompt_version=horizon_projects.breakdown_prompt_version(d.season_type,d.season_year,%s)
              AND b.status='complete'
            ORDER BY d.project_pk,b.created_at DESC,b.breakdown_id DESC""",
        (sow_ids, expected.as_of, expected.season_type, expected.season_year,
         SOW_BREAKDOWN_PROMPT_VERSION),
    ).fetchall()
    result: dict[str, str] = {}
    for project_pk, sow_id, breakdown_id, sha256, prompt_version, status in rows:
        if (selected_sows.get(project_pk, {}).get("sow_id") != sow_id
                or selected_sows[project_pk]["sha256"] != sha256
                or prompt_version != SOW_BREAKDOWN_PROMPT_VERSION or status != "complete"):
            _fail("T5.9 T5.3 breakdown does not match the selected current SOW.")
        if project_pk in result:
            _fail("T5.9 T5.3 selected more than one completed SOW breakdown for a project.")
        result[project_pk] = str(breakdown_id)
    if set(result) != set(selected_sows):
        _fail("T5.9 selected SOW has no completed parsed T5.3 breakdown.")
    return result


def _task_and_status_rows(connection, expected: ProjectRun, tasks: list[dict[str, Any]],
                          breakdowns: dict[str, str]) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]], list[dict[str, Any]]]:
    for task in tasks:
        if breakdowns.get(task["project_pk"]) != str(task["breakdown_id"]):
            _fail("T5.9 selected T5.3 task belongs to an unselected SOW or breakdown.")
    ids = [str(task["task_id"]) for task in tasks]
    rows = connection.execute(
        """SELECT task_id,as_of,completion,evidence_state,owner_pks
             FROM horizon_projects.sow_task_status WHERE run_id=%s ORDER BY task_id""",
        (expected.run_id,),
    ).fetchall()
    statuses = [dict(task_id=str(row[0]), as_of=row[1], completion=row[2],
                      evidence_state=row[3], owner_pks=list(row[4] or [])) for row in rows]
    status_ids = [item["task_id"] for item in statuses]
    if len(status_ids) != len(set(status_ids)) or set(status_ids) != set(ids):
        _fail("T5.9 actual T5.4 status rows do not exactly cover selected T5.3 tasks.")
    if any(item["as_of"] != expected.as_of or item["completion"] not in {"done", "partial", "not_done"}
           or item["evidence_state"] not in {"supported", "uncertain", "none"}
           for item in statuses):
        _fail("T5.9 T5.4 status rows are stale or malformed.")
    overrides = connection.execute(
        """SELECT DISTINCT ON (o.task_id) o.task_id,o.completion,o.owner_pks,o.reason,o.override_id,o.set_at
             FROM horizon_projects.sow_task_overrides o
             JOIN horizon_projects.sow_tasks t USING (task_id)
            WHERE t.task_id=ANY(%s) AND o.set_at<=%s
            ORDER BY o.task_id,o.set_at DESC,o.override_id DESC""",
        (ids, expected.as_of),
    ).fetchall() if ids else []
    override_facts = [dict(task_id=str(row[0]), completion=row[1],
        owner_pks=list(row[2]) if row[2] is not None else None, reason=row[3],
        override_id=str(row[4]), set_at=row[5]) for row in overrides]
    status_by_id = {item["task_id"]: item for item in statuses}
    date_sources = {str(row[0]): row[1] for row in connection.execute(
        "SELECT task_id,due_date_source FROM horizon_projects.sow_tasks WHERE task_id=ANY(%s)", (ids,)).fetchall()}
    by_project: dict[str, list[dict[str, Any]]] = {pk: [] for pk in set(breakdowns)}
    for task in tasks:
        task_id = str(task["task_id"])
        status = status_by_id[task_id]
        by_project.setdefault(task["project_pk"], []).append({
            "task_id": task_id, "project_pk": task["project_pk"],
            "task_key": task["task_key"], "title": task["title"],
            "description": task["description"],
            "acceptance_criteria": task["acceptance_criteria"], "due_date": task["due_date"],
            "due_date_source": date_sources.get(task_id, "none"),
            "breakdown_id": str(task["breakdown_id"]), "completion": status["completion"],
            "evidence_state": status["evidence_state"], "owner_pks": status["owner_pks"],
        })
    return by_project, statuses, override_facts


def _matched_and_unmatched_prs(connection, expected: ProjectRun,
                               projects: list[dict[str, Any]],
                               tasks_by_project: dict[str, list[dict[str, Any]]]) -> tuple[dict[str, list[dict[str, Any]]], set[tuple[str, str, int]]]:
    project_ids = [item["project_pk"] for item in projects]
    repos = connection.execute(
        """SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories
             WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository""",
        (project_ids,),
    ).fetchall() if project_ids else []
    by_project: dict[str, list[dict[str, Any]]] = {pk: [] for pk in project_ids}
    for project_pk, organization, repository in repos:
        slug = f"{organization}/{repository}"
        if slug in expected.source_runs:
            by_project[project_pk].append({"organization": organization, "repository": repository})
    # Every pin must refer to a repository in this season's live roster.
    known_pins = {f"{org}/{repo}" for _, org, repo in repos}
    if set(expected.source_runs) - known_pins:
        _fail("T5.9 ProjectRun source pins contain a repository outside the current season roster.")
    matches = connection.execute(
        """SELECT m.task_id,m.organization,m.repository,m.pr_number,t.project_pk
             FROM horizon_projects.sow_task_matches m
             JOIN horizon_projects.sow_tasks t USING (task_id)
            WHERE m.run_id=%s ORDER BY t.project_pk,m.organization,m.repository,m.pr_number""",
        (expected.run_id,),
    ).fetchall()
    matched_by_project: dict[str, set[tuple[str, str, int]]] = {pk: set() for pk in project_ids}
    allowed_repo_by_project = {
        pk: {(item["organization"], item["repository"]) for item in values}
        for pk, values in by_project.items()
    }
    selected_task_projects = {
        task["task_id"]: project_pk
        for project_pk, project_tasks in tasks_by_project.items()
        for task in project_tasks
    }
    for task_id, organization, repository, number, project_pk in matches:
        identity = (organization, repository, number)
        if (project_pk not in matched_by_project
                or str(task_id) not in selected_task_projects
                or selected_task_projects[str(task_id)] != project_pk
                or identity[:2] not in allowed_repo_by_project[project_pk]):
            _fail("T5.9 T5.4 matched PR facts point outside the exact selected task/project or pinned repository scope.")
        matched_by_project[project_pk].add(identity)
    boundary = expected.as_of - timedelta(days=14)
    output: dict[str, list[dict[str, Any]]] = {pk: [] for pk in project_ids}
    allowed: set[tuple[str, str, int]] = set()
    for project_pk, project_repos in by_project.items():
        for repository in project_repos:
            org, repo = repository["organization"], repository["repository"]
            rows = connection.execute(
                """SELECT organization,repository,number,title,merged_at
                     FROM horizon_gt_features.gitea_pull_requests
                    WHERE organization=%s AND repository=%s AND merged=TRUE
                      AND merged_at>%s AND merged_at<=%s
                    ORDER BY organization,repository,number""",
                (org, repo, boundary, expected.as_of),
            ).fetchall()
            for row_org, row_repo, number, title, merged_at in rows:
                identity = (row_org, row_repo, number)
                if identity in matched_by_project[project_pk]:
                    continue
                pr = {"organization": row_org, "repository": row_repo,
                      "number": int(number), "title": title, "merged_at": merged_at}
                output[project_pk].append(pr)
                allowed.add(identity)
    for rows in output.values():
        rows.sort(key=lambda pr: (pr["organization"], pr["repository"], pr["number"]))
    return output, allowed


def _load_inputs(connection, expected: ProjectRun, risk: ProjectRiskSnapshot,
                 *, require_running: bool = False) -> dict[str, Any]:
    if require_running:
        _lock_project_run(connection, expected)
    run_meta, projects = _scope_row(connection, expected, risk)
    project_pks = tuple(project["project_pk"] for project in projects)
    risks = _risk_rows(connection, expected, project_pks, risk)
    fetch, sows = _source_snapshot(connection, expected, projects)
    breakdowns = _selected_breakdowns(connection, expected, sows)
    tasks = _selected_tasks(connection, expected)
    tasks_by_project, statuses, overrides = _task_and_status_rows(connection, expected, tasks, breakdowns)
    prs_by_project, allowed_pr_refs = _matched_and_unmatched_prs(
        connection, expected, projects, tasks_by_project)
    risk_by_project = {pk: [] for pk in project_pks}
    for row in risks:
        risk_by_project[row["project_pk"]].append(row)
    input_hashes: dict[str, str] = {}
    for project_pk in project_pks:
        project_sows = [sows[project_pk]] if project_pk in sows else []
        project_tasks = sorted(tasks_by_project.get(project_pk, []), key=lambda item: item["task_key"])
        project_statuses = [item for item in statuses
                            if any(item["task_id"] == task["task_id"] for task in project_tasks)]
        project_task_ids = {task["task_id"] for task in project_tasks}
        project_overrides = [item for item in overrides if item["task_id"] in project_task_ids]
        input_hashes[project_pk] = canonical_sha256({
            "contract_version": CONTRACT_VERSION,
            "run_id": expected.run_id,
            "season_type": expected.season_type,
            "season_year": expected.season_year,
            "as_of": expected.as_of,
            "source_runs": expected.source_runs,
            "analysis_input_sha256": run_meta["input_sha256"],
            "health_baseline_run_id": run_meta["baseline_run_id"],
            "health_baseline_frozen_at": run_meta["baseline_frozen_at"],
            "sow_fetch": fetch,
            "selected_sows": project_sows,
            "tasks": project_tasks,
            "statuses": project_statuses,
            "overrides": project_overrides,
            "risk_flags": risk_by_project[project_pk],
            "unmatched_merged_prs": prs_by_project[project_pk],
        })
    return {"run_meta": run_meta, "projects": projects, "project_pks": project_pks,
            "risk_rows": risks, "risk_by_project": risk_by_project,
            "sow_fetch": fetch, "selected_sows": sows, "breakdowns": breakdowns,
            "tasks_by_project": tasks_by_project, "statuses": statuses,
            "overrides": overrides,
            "prs_by_project": prs_by_project, "allowed_pr_refs": allowed_pr_refs,
            "project_input_sha256": input_hashes}


def _sql_findings(connection, run_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        """SELECT finding_id,run_id,project_pk,finding_type,severity,summary,task_ids,
                  pr_refs,model,prompt_version,review_status,reviewed_by,reviewed_at
             FROM horizon_projects.sow_findings WHERE run_id=%s
             ORDER BY project_pk,finding_id""", (run_id,),
    ).fetchall()
    names = ("finding_id", "run_id", "project_pk", "finding_type", "severity", "summary",
             "task_ids", "pr_refs", "model", "prompt_version", "review_status", "reviewed_by", "reviewed_at")
    return [dict(zip(names, row)) for row in rows]


def _validate_rows(rows: list[dict[str, Any]], inputs: dict[str, Any], expected: ProjectRun,
                   model: str | None) -> None:
    tasks_by_id = {task["task_id"]: task for project_tasks in inputs["tasks_by_project"].values()
                   for task in project_tasks}
    counts = {project_pk: 0 for project_pk in inputs["project_input_sha256"]}
    for row in rows:
        if (row["run_id"] != expected.run_id or row["project_pk"] not in inputs["project_input_sha256"]
                or row["finding_type"] not in {"milestone_risk", "uncovered_scope", "unplanned_work", "evidence_gap", "other"}
                or row["severity"] not in {"info", "warning", "critical"}
                or row["prompt_version"] != PROMPT_VERSION
                or (model is not None and row["model"] != model)
                or row["review_status"] != "open" or row["reviewed_by"] is not None
                or row["reviewed_at"] is not None
                or not isinstance(row["summary"], str) or not row["summary"].strip()
                or len(row["summary"].split()) > 50):
            _fail("T5.9 persisted findings violate the private result contract.")
        project_task_ids = {task_id for task_id, task in tasks_by_id.items()
                            if task["project_pk"] == row["project_pk"]}
        task_ids = [str(value) for value in (row["task_ids"] or [])]
        if len(task_ids) != len(set(task_ids)) or any(task_id not in project_task_ids for task_id in task_ids):
            _fail("T5.9 finding references a task outside its selected project's SOW.")
        refs = row["pr_refs"]
        if not isinstance(refs, list):
            _fail("T5.9 persisted PR references are malformed.")
        normalized_refs: set[tuple[str, str, int]] = set()
        for ref in refs:
            if (not isinstance(ref, dict) or set(ref) != {"organization", "repository", "number"}
                    or not isinstance(ref["organization"], str) or not isinstance(ref["repository"], str)
                    or type(ref["number"]) is not int or ref["number"] <= 0):
                _fail("T5.9 persisted PR references are malformed.")
            identity = (ref["organization"], ref["repository"], ref["number"])
            if identity not in inputs["allowed_pr_refs"]:
                _fail("T5.9 finding references a PR outside the exact allowed unmatched input set.")
            normalized_refs.add(identity)
        if not task_ids and not normalized_refs:
            _fail("T5.9 persisted findings must retain at least one validated citation.")
        if len(normalized_refs) != len(refs):
            _fail("T5.9 persisted finding contains duplicate PR references.")
        counts[row["project_pk"]] += 1
        if counts[row["project_pk"]] > MAX_FINDINGS:
            _fail("T5.9 persisted project findings exceed the five-row contract.")


def _manifest_from_rows(rows: list[dict[str, Any]], inputs: dict[str, Any], model: str | None,
                        run_id: str, season_type: str, season_year: int, as_of,
                        source_runs: dict[str, str]) -> dict[str, Any]:
    counts = {pk: 0 for pk in inputs["project_pks"]}
    per_project: dict[str, list[dict[str, Any]]] = {pk: [] for pk in inputs["project_pks"]}
    for row in rows:
        counts[row["project_pk"]] += 1
        per_project[row["project_pk"]].append(row)
    projects: dict[str, Any] = {}
    for pk in inputs["project_pks"]:
        state = "complete" if pk in inputs["selected_sows"] else "no_sow"
        project_model = model if state == "complete" else None
        projects[pk] = {
            "state": state,
            "input_sha256": inputs["project_input_sha256"][pk],
            "finding_count": counts[pk],
            "rows_sha256": findings_rows_digest(per_project[pk]),
            "model": project_model,
            "prompt_version": PROMPT_VERSION,
        }
    return {"contract_version": CONTRACT_VERSION,
            "input_sha256": inputs["run_meta"]["input_sha256"],
            "projects": projects}


def _validate_existing_manifest(manifest: Any, rows: list[dict[str, Any]], inputs: dict[str, Any],
                                expected: ProjectRun) -> SowFindingsSnapshot | None:
    if manifest == {} or manifest is None:
        if rows:
            _fail("T5.9 SQL contains findings without completion provenance.")
        return None
    if (not isinstance(manifest, dict) or set(manifest) != {"contract_version", "input_sha256", "projects"}
            or manifest.get("contract_version") != CONTRACT_VERSION
            or manifest.get("input_sha256") != inputs["run_meta"]["input_sha256"]
            or not isinstance(manifest.get("projects"), dict)
            or set(manifest["projects"]) != set(inputs["project_pks"])):
        _fail("T5.9 existing findings manifest is missing or belongs to another input snapshot.")
    for item in manifest["projects"].values():
        if (not isinstance(item, dict) or item.get("state") not in {"complete", "no_sow"}
                or item.get("prompt_version") != PROMPT_VERSION
                or (item["state"] == "complete" and
                    (not isinstance(item.get("model"), str) or not item["model"].strip()))
                or (item["state"] == "no_sow" and item.get("model") is not None)):
            _fail("T5.9 existing findings manifest contains invalid model/state provenance.")
    _validate_rows(rows, inputs, expected, None)
    expected_manifest = _manifest_from_rows(rows, inputs,
        next((value.get("model") for value in manifest["projects"].values()
              if isinstance(value, dict) and value.get("state") == "complete"), None),
        expected.run_id, expected.season_type, expected.season_year, expected.as_of,
        expected.source_runs)
    if manifest != expected_manifest:
        _fail("T5.9 existing findings rows do not reconcile to their immutable manifest.")
    counts = {pk: int(manifest["projects"][pk]["finding_count"]) for pk in inputs["project_pks"]}
    states = {pk: manifest["projects"][pk]["state"] for pk in inputs["project_pks"]}
    return SowFindingsSnapshot(expected.run_id, expected.season_type, expected.season_year,
        expected.as_of, expected.source_runs, manifest["input_sha256"], findings_rows_digest(rows),
        counts, states)


def _load_immutable_replay(connection, expected: ProjectRun,
                           risk: ProjectRiskSnapshot) -> SowFindingsSnapshot | None:
    """Verify a prior completion without reselecting mutable current sources."""
    run = connection.execute(
        """SELECT season_type,season_year,as_of,source_runs,status,
                  health_baseline_frozen_at,analysis_input_sha256,findings_manifest
             FROM horizon_projects.project_runs WHERE run_id=%s""", (expected.run_id,),
    ).fetchone()
    if run is None or (run[0], run[1], run[2], dict(run[3])) != (
        expected.season_type, expected.season_year, expected.as_of, expected.source_runs):
        _fail("T5.9 replay business scope/provenance is missing or changed.")
    if run[4] not in {"running", "computed", "published"} or run[5] is None:
        _fail("T5.9 replay requires a nonfailed run with a frozen baseline marker.")
    if run[6] != risk.input_sha256:
        _fail("T5.9 replay risk completion fingerprint does not match the persisted analysis input.")
    manifest = run[7]
    if manifest in ({}, None):
        return None
    if (not isinstance(manifest, dict)
            or set(manifest) != {"contract_version", "input_sha256", "projects"}
            or manifest.get("contract_version") != CONTRACT_VERSION
            or manifest.get("input_sha256") != risk.input_sha256
            or not isinstance(manifest.get("projects"), dict)):
        _fail("T5.9 replay manifest is malformed or belongs to another input fingerprint.")
    project_pks = tuple(sorted(manifest["projects"]))
    if project_pks != risk.project_pks:
        _fail("T5.9 replay manifest roster does not match the typed risk completion scope.")
    if (risk.run_id, risk.season_type, risk.season_year, risk.as_of,
        risk.source_runs) != (expected.run_id, expected.season_type, expected.season_year,
                               expected.as_of.astimezone(risk.as_of.tzinfo), expected.source_runs):
        _fail("T5.9 replay typed risk completion belongs to another business run.")
    risk_facts = _risk_rows(connection, expected, project_pks, risk)
    del risk_facts
    rows = _sql_findings(connection, expected.run_id)
    if len(manifest["projects"]) != len(project_pks):
        _fail("T5.9 replay manifest project keys are malformed.")
    project_rows: dict[str, list[dict[str, Any]]] = {pk: [] for pk in project_pks}
    for row in rows:
        if row["project_pk"] not in project_rows:
            _fail("T5.9 replay rows contain an unmanifested project.")
        project_rows[row["project_pk"]].append(row)
    status_rows = connection.execute(
        """SELECT s.task_id::text,t.project_pk FROM horizon_projects.sow_task_status s
             JOIN horizon_projects.sow_tasks t USING (task_id) WHERE s.run_id=%s""",
        (expected.run_id,),
    ).fetchall()
    status_by_project: dict[str, set[str]] = {pk: set() for pk in project_pks}
    for task_id, project_pk in status_rows:
        if project_pk in status_by_project:
            status_by_project[project_pk].add(task_id)
    project_counts: dict[str, int] = {}
    project_states: dict[str, str] = {}
    for project_pk in project_pks:
        item = manifest["projects"][project_pk]
        if (not isinstance(item, dict)
                or set(item) != {"state", "input_sha256", "finding_count", "rows_sha256", "model", "prompt_version"}
                or item.get("state") not in {"complete", "no_sow"}
                or item.get("prompt_version") != PROMPT_VERSION
                or not isinstance(item.get("input_sha256"), str)
                or len(item["input_sha256"]) != 64
                or any(ch not in "0123456789abcdef" for ch in item["input_sha256"])
                or type(item.get("finding_count")) is not int
                or item["finding_count"] < 0 or item["finding_count"] > MAX_FINDINGS
                or not isinstance(item.get("rows_sha256"), str)
                or len(item["rows_sha256"]) != 64
                or any(ch not in "0123456789abcdef" for ch in item["rows_sha256"])
                or (item["state"] == "complete" and
                    (not isinstance(item.get("model"), str) or not item["model"].strip()))
                or (item["state"] == "no_sow" and item.get("model") is not None)):
            _fail("T5.9 replay manifest project entry is malformed.")
        selected_rows = project_rows[project_pk]
        if (item["finding_count"] != len(selected_rows)
                or item["rows_sha256"] != findings_rows_digest(selected_rows)
                or (item["state"] == "no_sow" and selected_rows)):
            _fail("T5.9 replay manifest count or digest does not match immutable SQL rows.")
        if item["state"] == "no_sow" and item["finding_count"] != 0:
            _fail("T5.9 replay no-SOW project contains persisted findings.")
        for row in selected_rows:
            if (row["run_id"] != expected.run_id or row["model"] != item["model"]
                    or row["finding_type"] not in {"milestone_risk", "uncovered_scope", "unplanned_work", "evidence_gap", "other"}
                    or row["severity"] not in {"info", "warning", "critical"}
                    or row["prompt_version"] != PROMPT_VERSION
                    or row["review_status"] != "open" or row["reviewed_by"] is not None
                    or row["reviewed_at"] is not None
                    or not isinstance(row["summary"], str) or not row["summary"].strip()
                    or len(row["summary"].split()) > 50):
                _fail("T5.9 replay finding row violates its stored private contract.")
            task_ids = [str(value) for value in (row["task_ids"] or [])]
            if len(task_ids) != len(set(task_ids)) or any(
                task_id not in status_by_project[project_pk] for task_id in task_ids
            ):
                _fail("T5.9 replay finding task reference is outside this run/project status set.")
            pr_refs = row["pr_refs"]
            if not isinstance(pr_refs, list):
                _fail("T5.9 replay PR references are malformed.")
            seen_refs: set[tuple[str, str, int]] = set()
            for reference in pr_refs:
                if (not isinstance(reference, dict)
                        or set(reference) != {"organization", "repository", "number"}
                        or not isinstance(reference["organization"], str)
                        or not reference["organization"]
                        or not isinstance(reference["repository"], str)
                        or not reference["repository"]
                        or type(reference["number"]) is not int or reference["number"] <= 0
                        or f"{reference['organization']}/{reference['repository']}" not in expected.source_runs):
                    _fail("T5.9 replay PR reference is outside this run's pinned repository scope.")
                identity = (reference["organization"], reference["repository"], reference["number"])
                if identity in seen_refs:
                    _fail("T5.9 replay finding contains duplicate PR references.")
                seen_refs.add(identity)
            if not task_ids and not pr_refs:
                _fail("T5.9 replay finding has no persisted valid citation.")
        project_counts[project_pk] = len(selected_rows)
        project_states[project_pk] = item["state"]
    return SowFindingsSnapshot(expected.run_id, expected.season_type, expected.season_year,
        expected.as_of, expected.source_runs, risk.input_sha256,
        findings_rows_digest(rows), project_counts, project_states)


def _tool_call(breakdown_client: SowBreakdownClient, model: str, *,
               expected: ProjectRun, tasks: list[dict[str, Any]], risks: list[dict[str, Any]],
               prs: list[dict[str, Any]], allowed_pr_refs: set[tuple[str, str, int]],
               project_note: str = "") -> list[dict[str, Any]]:
    term = academic_semester(expected.season_type, expected.season_year)
    if term is not None and term.is_over(local_today(expected.as_of)):
        return []  # suggestions are for a project that is still running
    system, messages = build_messages(as_of=expected.as_of.isoformat(),
        tasks=tasks, risk_flags=risks, unmatched_merged_prs=prs, project_note=project_note)
    task_keys = {task["task_key"] for task in tasks}
    client = breakdown_client.client()
    for attempt in range(MAX_PROVIDER_ATTEMPTS):
        if not _PROVIDER_SEMAPHORE.acquire(timeout=breakdown_client.timeout_seconds):
            _fail("T5.9 provider capacity was unavailable before its bounded wait expired.")
        request_failed = False
        try:
            raw = structured_call(client, model=model, messages=messages, system=system)
        except Exception:
            request_failed = True
        finally:
            # Cancellation and other BaseException exits release the slot but
            # still propagate; only ordinary provider errors enter the retry path.
            _PROVIDER_SEMAPHORE.release()
        if request_failed:
            if attempt + 1 == MAX_PROVIDER_ATTEMPTS:
                _fail("T5.9 model request failed after two bounded attempts; no findings were completed.")
            time.sleep(min(RETRY_BACKOFF_SECONDS * (2 ** attempt), MAX_RETRY_BACKOFF_SECONDS))
            messages = [*messages, {"role": "assistant", "content":
                "The prior request did not return a usable result. Retry once using only the supplied evidence."}]
            continue
        try:
            return validate_tool_output(raw, allowed_task_keys=task_keys,
                                        allowed_pr_refs=allowed_pr_refs,
                                        drop_overlong=attempt + 1 == MAX_PROVIDER_ATTEMPTS)
        except ValueError as exc:
            if attempt + 1 == MAX_PROVIDER_ATTEMPTS:
                break
            time.sleep(min(RETRY_BACKOFF_SECONDS * (2 ** attempt), MAX_RETRY_BACKOFF_SECONDS))
            messages = [*messages, {"role": "assistant", "content":
                f"The prior tool result was invalid: {exc}. Retry once and correct its schema, references, caps, and citations."}]
    _fail("T5.9 model returned invalid findings twice; no completion manifest was written.")


@asset(
    key=AssetKey(["horizon_projects", "sow_findings"]),
    ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
         "sow_tasks": AssetIn(["horizon_projects", "sow_tasks"]),
         "sow_task_matches": AssetIn(["horizon_projects", "sow_task_matches"]),
         "sow_task_status": AssetIn(["horizon_projects", "sow_task_status"]),
         "project_risk_flags": AssetIn(["horizon_projects", "project_risk_flags"])},
    group_name="13_sow_findings", kinds={"anthropic", "postgres", "python"},
    owners=["team:innovateshah"], tags={"spec": "T5.9"},
    description=("Generate up to five private cited SOW observations per project after validating "
                 "the real risk, SOW, task/status, source-fetch, and business-run fingerprints."),
    metadata={"table": "horizon_projects.sow_findings", "prompt_version": PROMPT_VERSION,
              "privacy": "private", "zero_output_proof": "project_runs.findings_manifest"},
)
def sow_findings(context: AssetExecutionContext, project_run: ProjectRun,
                 sow_tasks: dict[str, int], sow_task_matches: dict[str, Any],
                 sow_task_status: dict[str, int], project_risk_flags: ProjectRiskSnapshot,
                 breakdown_client: SowBreakdownClient,
                 postgres: PostgresResource) -> SowFindingsSnapshot:
    # Upstream outputs make the actual T5.3/T5.4 dependency explicit. SQL is
    # authoritative and is independently checked below, not inferred from
    # counts reported by those materializations.
    del sow_tasks, sow_task_matches, sow_task_status
    try:
        risk = ProjectRiskSnapshot.from_mapping(project_risk_flags)
    except Exception:
        _fail("T5.9 did not receive the exact typed T5.8 risk completion boundary.")
    # Short read/lock transaction. Missing risk completion or unavailable source
    # fails before an SDK client is constructed or any call/write occurs.
    with postgres.connect() as connection:
        replay = _load_immutable_replay(connection, project_run, risk)
        if replay is None:
            inputs = _load_inputs(connection, project_run, risk)
            notes = load_project_prompts(connection, project_run.season_type, project_run.season_year)
        else:
            inputs = None
    if replay is not None:
        context.add_output_metadata({"run_id": MetadataValue.text(project_run.run_id),
            "project_count": MetadataValue.int(len(replay.project_counts)),
            "finding_count": MetadataValue.int(sum(replay.project_counts.values())),
            "replay": MetadataValue.text("read-only verified complete manifest"),
            "input_sha256": MetadataValue.text(replay.input_sha256)})
        return replay
    if inputs["run_meta"]["status"] != "running":
        _fail("T5.9 cannot recalculate or call the provider for a terminal project run.")

    model: str | None = None
    outputs: dict[str, list[dict[str, Any]]] = {}
    task_by_project_and_key = {
        (project_pk, task["task_key"]): task
        for project_pk, values in inputs["tasks_by_project"].items()
        for task in values
    }
    for project_pk in inputs["project_pks"]:
        if project_pk not in inputs["selected_sows"]:
            outputs[project_pk] = []
            continue
        if model is None:
            try:
                model = breakdown_client.require_model()
            except Exception:
                _fail("T5.9 model configuration is unavailable for a project with a current SOW.")
        allowed_for_project = {(pr["organization"], pr["repository"], pr["number"])
                               for pr in inputs["prs_by_project"][project_pk]}
        outputs[project_pk] = _tool_call(breakdown_client, model,
            expected=project_run,
            tasks=inputs["tasks_by_project"].get(project_pk, []),
            risks=inputs["risk_by_project"][project_pk],
            prs=inputs["prs_by_project"][project_pk], allowed_pr_refs=allowed_for_project,
            project_note=notes.get(project_pk, ""))

    # All provider calls have finished. Re-lock and re-read every input used by
    # the model before committing rows and the exact-roster manifest together.
    with postgres.connect() as connection:
        current = _load_inputs(connection, project_run, risk, require_running=True)
        if current["project_input_sha256"] != inputs["project_input_sha256"]:
            _fail("T5.9 SOW/task/status/risk/PR input changed during model calls; no rows were written.")
        if current["run_meta"]["findings_manifest"] not in ({}, None):
            _fail("T5.9 concurrent execution already wrote a findings completion manifest.")
        if connection.execute("SELECT count(*) FROM horizon_projects.sow_findings WHERE run_id=%s",
                              (project_run.run_id,)).fetchone()[0]:
            _fail("T5.9 findings rows exist without completion provenance; refusing replacement.")
        for project_pk in current["project_pks"]:
            for finding in outputs[project_pk]:
                task_ids = [task_by_project_and_key[(project_pk, key)]["task_id"]
                            for key in finding["task_keys"]]
                pr_refs = [{"organization": ref["organization"],
                            "repository": ref["repository"], "number": ref["number"]}
                           for ref in finding["pr_refs"]]
                cursor = connection.execute(
                    """INSERT INTO horizon_projects.sow_findings
                       (run_id,project_pk,finding_type,severity,summary,task_ids,pr_refs,model,prompt_version)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING finding_id""",
                    (project_run.run_id, project_pk, finding["finding_type"], finding["severity"],
                     finding["summary"], task_ids, Jsonb(pr_refs), model, PROMPT_VERSION),
                )
                cursor.fetchone()
        persisted = _sql_findings(connection, project_run.run_id)
        _validate_rows(persisted, current, project_run, model)
        manifest = _manifest_from_rows(persisted, current, model, project_run.run_id,
            project_run.season_type, project_run.season_year, project_run.as_of,
            project_run.source_runs)
        changed = connection.execute(
            """UPDATE horizon_projects.project_runs SET findings_manifest=%s
                 WHERE run_id=%s AND status='running' AND findings_manifest='{}'::jsonb
                   AND analysis_input_sha256=%s""",
            (Jsonb(manifest), project_run.run_id, risk.input_sha256),
        ).rowcount
        if changed != 1:
            _fail("T5.9 could not atomically publish its completion manifest for this business run.")
        # Re-read through SQL and reconcile count/digest before transaction exit.
        committed_rows = _sql_findings(connection, project_run.run_id)
        if findings_rows_digest(committed_rows) != findings_rows_digest(persisted):
            _fail("T5.9 persisted finding rows failed transactional digest reconciliation.")

    counts = {pk: manifest["projects"][pk]["finding_count"] for pk in current["project_pks"]}
    states = {pk: manifest["projects"][pk]["state"] for pk in current["project_pks"]}
    result = SowFindingsSnapshot(project_run.run_id, project_run.season_type,
        project_run.season_year, project_run.as_of, project_run.source_runs,
        risk.input_sha256, findings_rows_digest(committed_rows), counts, states)
    context.add_output_metadata({"run_id": MetadataValue.text(project_run.run_id),
        "project_count": MetadataValue.int(len(counts)),
        "finding_count": MetadataValue.int(sum(counts.values())),
        "completed_projects": MetadataValue.int(sum(state == "complete" for state in states.values())),
        "no_sow_projects": MetadataValue.int(sum(state == "no_sow" for state in states.values())),
        "input_sha256": MetadataValue.text(risk.input_sha256),
        "rows_sha256": MetadataValue.text(result.findings_rows_sha256),
        "model": MetadataValue.text(model or "none; no SOW projects required a call"),
        "prompt_version": MetadataValue.text(PROMPT_VERSION)})
    return result


@asset_check(asset=sow_findings, name="sow_findings_integrity", blocking=True,
             description="Reconciles findings rows and zero/no-SOW completion states to the exact T5.8 risk and T5.3/T5.4 run inputs.",
             additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
                             "project_risk_flags": AssetIn(["horizon_projects", "project_risk_flags"])})
def sow_findings_integrity(context: AssetCheckExecutionContext,
                           sow_findings: SowFindingsSnapshot, project_run: ProjectRun,
                           project_risk_flags: ProjectRiskSnapshot,
                           postgres: PostgresResource) -> AssetCheckResult:
    del context
    try:
        risk = ProjectRiskSnapshot.from_mapping(project_risk_flags)
        with postgres.connect() as connection:
            expected = _load_immutable_replay(connection, project_run, risk)
            if expected is None:
                inputs = _load_inputs(connection, project_run, risk)
                rows = _sql_findings(connection, project_run.run_id)
                expected = _validate_existing_manifest(
                    inputs["run_meta"]["findings_manifest"], rows, inputs, project_run)
                if expected is None:
                    raise ValueError("findings completion manifest is absent")
                _validate_rows(rows, inputs, project_run, None)
            if expected != sow_findings:
                raise ValueError("returned findings snapshot does not match the SQL manifest")
        return AssetCheckResult(passed=True,
            description="Private findings rows, references, fingerprint, and completion manifest reconcile to the exact project run.",
            metadata={"project_run_id": project_run.run_id,
                      "projects": len(expected.project_counts),
                      "findings": sum(expected.project_counts.values()),
                      "rows_sha256": expected.findings_rows_sha256,
                      "analysis_input_sha256": expected.input_sha256})
    except Exception:
        return AssetCheckResult(passed=False,
            description="T5.9 findings completion or persisted SQL evidence failed integrity validation.",
            metadata={"project_run_id": getattr(project_run, "run_id", "unknown")})
