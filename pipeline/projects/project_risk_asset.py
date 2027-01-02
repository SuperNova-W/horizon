"""Registered, source scoped T5.8 risk producer and SQL reconciliation."""
import json
from datetime import date, datetime, timedelta, timezone

from dagster import (AssetCheckExecutionContext, AssetCheckResult, AssetIn, AssetKey,
                     AssetExecutionContext, Failure, MetadataValue, asset, asset_check)
from psycopg.types.json import Jsonb

from ..project_settings import projects_without_progress_list
from ..storage import PostgresResource
from .analysis_contracts import ProjectRiskSnapshot, canonical_json, canonical_sha256, risk_rows_digest
from .assets import ProjectRun, _selected_tasks
from .read_models import ProjectDetailDocument
from .activity import freeze_project_activity
from ..academic_calendar import semester as academic_semester
from ..health_rubric import quiet_period_reason
from .risk import RISK_RULES, RULES_VERSION, calculate_flags, latest_complete_review_medians, local_today
from .sow_breakdown import PROMPT_VERSION as SOW_BREAKDOWN_PROMPT_VERSION
from .run_metrics import FLOW_METRIC_KEYS, REVIEW_METRIC_KEYS, weeks_for
from .metrics_ownership import OWNERSHIP_METRIC_KEYS, _week_start


def frozen_timeline_task_facts(connection, project_run: ProjectRun) -> list[list]:
    """Capture every selected SOW task field later rendered in the public timeline."""
    rows=connection.execute("""SELECT t.task_id,t.project_pk,t.milestone,t.due_date_source,t.source_ref,t.sort_order
        FROM horizon_projects.sow_tasks t JOIN horizon_projects.sow_breakdowns b USING(breakdown_id)
        JOIN horizon_projects.sow_documents d USING(sow_id)
        WHERE d.is_current AND d.uploaded_at<=%s AND d.season_type=%s AND d.season_year=%s
          AND b.sha256=d.sha256 AND b.prompt_version=horizon_projects.breakdown_prompt_version(d.season_type,d.season_year,%s) AND b.status='complete'
        ORDER BY t.project_pk,t.sort_order,t.task_key""",
        (project_run.as_of,project_run.season_type,project_run.season_year,SOW_BREAKDOWN_PROMPT_VERSION)).fetchall()
    return [[str(task_id),project_pk,milestone,due_date_source,source_ref,sort_order]
        for task_id,project_pk,milestone,due_date_source,source_ref,sort_order in rows]


def latest_asof_override_attributions(connection, task_ids, as_of) -> dict:
    if not task_ids: return {}
    result={}
    for task_id,completion,owner_pks,override_id,set_at,reason in connection.execute("""SELECT DISTINCT ON (task_id)
        task_id,completion,owner_pks,override_id,set_at,reason FROM horizon_projects.sow_task_overrides
        WHERE task_id=ANY(%s) AND set_at<=%s ORDER BY task_id,set_at DESC,override_id DESC""",
        (list(task_ids),as_of)).fetchall():
        result[str(task_id)]={"completion":completion,"owner_pks":list(owner_pks) if owner_pks is not None else None,
            "override_id":str(override_id),"set_at":set_at,"reason":reason}
    return result


def validate_metric_coverage(connection, project_run: ProjectRun, project_rows) -> None:
    """Require the exact upstream T5.5–T5.7 key set, including present NULL rows."""
    expected={}
    for project_pk,window_start in project_rows:
        if isinstance(window_start,str): window_start=date.fromisoformat(window_start)
        for week in weeks_for(window_start,project_run.as_of):
            expected[(project_pk,week.start.date())]=set(FLOW_METRIC_KEYS)|set(REVIEW_METRIC_KEYS)
        expected.setdefault((project_pk,_week_start(project_run.as_of)),set()).update(OWNERSHIP_METRIC_KEYS)
    actual={}
    for project_pk,week_start,key,value,missing_reason in connection.execute("""SELECT project_pk,week_start,metric_key,value,missing_reason
        FROM horizon_projects.project_metrics WHERE run_id=%s ORDER BY project_pk,week_start,metric_key""",
        (project_run.run_id,)).fetchall():
        actual.setdefault((project_pk,week_start),{})[key]=(value,missing_reason)
    if set(actual)!=set(expected):
        raise Failure(description="T5.8 upstream metric project/week coverage is incomplete or out of scope.")
    for identity,keys in expected.items():
        values=actual[identity]
        if set(values)!=keys:
            raise Failure(description=f"T5.8 upstream metric keys are incomplete for {identity[0]} {identity[1]}.")
        if any(value is None and not reason for value,reason in values.values()):
            raise Failure(description=f"T5.8 upstream metric NULL lacks a declared missing reason for {identity[0]} {identity[1]}.")


@asset(key=AssetKey(["horizon_projects", "project_risk_flags"]),
       ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
            "sow_task_status": AssetIn(["horizon_projects", "sow_task_status"]),
            "project_flow_metrics": AssetIn(["horizon_projects", "project_flow_metrics"]),
            "project_review_metrics": AssetIn(["horizon_projects", "project_review_metrics"]),
            "project_ownership_metrics": AssetIn(["horizon_projects", "project_ownership_metrics"])},
       group_name="08_project_health", kinds={"python", "postgres"},
       owners=["team:innovateshah"], tags={"spec": "T5.8"},
       description="Computes deterministic risk flags and freezes the same-season health baseline.",
       metadata={"table": "horizon_projects.project_risk_flags", "privacy": "private"})
def project_risk_flags(context: AssetExecutionContext, project_run: ProjectRun,
                       sow_task_status: dict, project_flow_metrics: int,
                       project_review_metrics: int, project_ownership_metrics: int,
                       postgres: PostgresResource) -> ProjectRiskSnapshot:
    del sow_task_status, project_flow_metrics, project_review_metrics, project_ownership_metrics
    today = local_today(project_run.as_of)
    rows_out: list[dict] = []
    with postgres.connect() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
                           (f"project-publication:{project_run.season_type}:{project_run.season_year}",))
        run = connection.execute("""SELECT season_type,season_year,as_of,source_runs,status,
             health_baseline_run_id,health_baseline_frozen_at,analysis_input_sha256,analysis_payload
             FROM horizon_projects.project_runs WHERE run_id=%s FOR UPDATE""", (project_run.run_id,)).fetchone()
        if run is None or (run[0],run[1],run[2],dict(run[3])) != (
            project_run.season_type,project_run.season_year,project_run.as_of,project_run.source_runs):
            raise Failure(description="T5.8 risk input does not match the persisted project-run snapshot.")
        if run[4] not in {"running", "computed", "published"}:
            raise Failure(description="T5.8 cannot analyze a failed project run.")
        baseline_id, baseline_frozen = run[5], run[6]
        if run[4] != "running":
            if run[7] is None or baseline_frozen is None or not isinstance(run[8],dict):
                raise Failure(description="T5.8 terminal run is missing its frozen risk proof.")
            payload=run[8]
            if (payload.get("version")!="t58-analysis-v1" or canonical_sha256(payload.get("input"))!=run[7]
                or payload.get("input",{}).get("baseline_run_id")!=baseline_id
                or canonical_sha256(payload.get("input",{}).get("baseline_frozen_at"))!=canonical_sha256(baseline_frozen)):
                raise Failure(description="T5.8 terminal frozen input payload failed its fingerprint.")
            validate_metric_coverage(connection,project_run,[(row[0],row[1]) for row in payload["input"].get("projects",[])])
            project_pks=tuple(payload["input"].get("project_pks",()))
            rows=connection.execute("""SELECT project_pk,flag_key,severity,message,evidence FROM horizon_projects.project_risk_flags
                WHERE run_id=%s ORDER BY project_pk,flag_key""",(project_run.run_id,)).fetchall()
            facts=[dict(project_pk=r[0],flag_key=r[1],severity=r[2],message=r[3],evidence=r[4]) for r in rows]
            digest=risk_rows_digest(facts)
            if payload.get("outputs",{}).get("risk_rows_sha256")!=digest:
                raise Failure(description="T5.8 terminal risk rows changed from their frozen digest.")
            snapshot=ProjectRiskSnapshot(project_run.run_id,project_run.season_type,project_run.season_year,
                project_run.as_of,project_run.source_runs,run[7],project_pks,digest)
            if any(fact["project_pk"] not in project_pks for fact in facts):
                raise Failure(description="T5.8 terminal risk rows contain a project outside the frozen roster.")
            context.add_output_metadata({"project_run_id":MetadataValue.text(project_run.run_id),
                "risk_flags":MetadataValue.int(len(facts)),"analysis_input_sha256":MetadataValue.text(run[7]),
                "risk_rows_sha256":MetadataValue.text(digest),"replay":MetadataValue.text("read-only")})
            return snapshot
        projects = connection.execute("""SELECT project_pk,window_start,window_end FROM horizon_gt_features.projects
            WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",
            (project_run.season_type,project_run.season_year)).fetchall()
        validate_metric_coverage(connection,project_run,[(pk,start) for pk,start,_end in projects])
        project_pks = tuple(row[0] for row in projects)
        project_roster=connection.execute("""SELECT project_pk,season_type,season_year,name,friendly_name,window_start,window_end
            FROM horizon_gt_features.projects WHERE project_pk=ANY(%s) ORDER BY project_pk""",(list(project_pks),)).fetchall() if project_pks else []
        members=connection.execute("""SELECT project_pk,authentik_user_pk,username,display_name,roles
            FROM horizon_gt_features.project_members WHERE project_pk=ANY(%s)
            ORDER BY project_pk,authentik_user_pk""",(list(project_pks),)).fetchall() if project_pks else []
        if baseline_frozen is None:
            prior = connection.execute("""SELECT run_id FROM horizon_api.publications
                WHERE domain='projects' AND season_type=%s AND season_year=%s""",
                (project_run.season_type,project_run.season_year)).fetchone()
            baseline_id = prior[0] if prior else None
            baseline_frozen = datetime.now(timezone.utc)
            connection.execute("""UPDATE horizon_projects.project_runs
                SET health_baseline_run_id=%s,health_baseline_frozen_at=%s WHERE run_id=%s""",
                (baseline_id,baseline_frozen,project_run.run_id))
        tasks = _selected_tasks(connection, project_run)
        statuses = {str(r[0]): dict(completion=r[1],timeline_status=r[2],evidence_state=r[3],
                completion_value=float(r[4]),completed_at=r[5],owner_pks=list(r[6]))
            for r in connection.execute("""SELECT task_id,completion,timeline_status,evidence_state,completion_value,completed_at,owner_pks
                FROM horizon_projects.sow_task_status WHERE run_id=%s""",(project_run.run_id,)).fetchall()}
        if set(statuses) != {str(t["task_id"]) for t in tasks}:
            raise Failure(description="T5.8 requires complete T5.4 status coverage for selected SOW tasks.")
        override_attributions=latest_asof_override_attributions(connection,[t["task_id"] for t in tasks],project_run.as_of)
        match_inputs=connection.execute("""SELECT task_id,organization,repository,pr_number,confidence,reason
            FROM horizon_projects.sow_task_matches WHERE run_id=%s ORDER BY task_id,organization,repository,pr_number""",
            (project_run.run_id,)).fetchall()
        matched_pr_refs=sorted({(r[1],r[2],r[3]) for r in match_inputs})
        matched_pr_facts=[]
        for org,repo,number in matched_pr_refs:
            fact=connection.execute("""SELECT organization,repository,number,title,html_url,merged,merged_at,created_at
                FROM horizon_gt_features.gitea_pull_requests WHERE organization=%s AND repository=%s AND number=%s
                  AND retrieved_at<=%s""",(org,repo,number,project_run.as_of)).fetchone()
            if fact is None:
                raise Failure(description="T5.8 matched PR identity is missing from frozen source facts.")
            matched_pr_facts.append(fact)
        sow_docs=connection.execute("""SELECT sow_id,project_pk,file_name,content_type,sha256,uploaded_at
            FROM horizon_projects.sow_documents WHERE season_type=%s AND season_year=%s AND is_current AND uploaded_at<=%s
            ORDER BY project_pk,sow_id""",(project_run.season_type,project_run.season_year,project_run.as_of)).fetchall()
        metrics = connection.execute("""SELECT project_pk,week_start,metric_key,value,missing_reason
            FROM horizon_projects.project_metrics WHERE run_id=%s
            ORDER BY project_pk,week_start,metric_key""",(project_run.run_id,)).fetchall()
        grouped_metrics: dict[str, dict] = {}
        metric_inputs = []
        for pk,week,key,value,reason in metrics:
            grouped_metrics.setdefault(pk,{})[(week,key)] = value
            metric_inputs.append([pk,week.isoformat(),key,value,reason])
        repo_rows = connection.execute("""SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories
            WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository""",(list(project_pks),)).fetchall() if project_pks else []
        merge_by_project: dict[str,list] = {pk:[] for pk in project_pks}
        for pk,org,repo in repo_rows:
            if f"{org}/{repo}" not in project_run.source_runs:
                continue
            merge_by_project[pk].extend(row[0] for row in connection.execute("""SELECT merged_at FROM horizon_gt_features.gitea_pull_requests
                WHERE organization=%s AND repository=%s AND merged AND merged_at IS NOT NULL
                  AND merged_at<=%s AND retrieved_at<=%s
                ORDER BY merged_at""",(org,repo,project_run.as_of,project_run.as_of)).fetchall())
        source_proof=connection.execute("""SELECT dagster_run_id,retrieved_at,row_counts,source_version FROM horizon_gt_features.source_fetch_runs
            WHERE source_key='sows' AND season_type=%s AND season_year=%s AND status='complete'
              AND retrieved_at<=%s ORDER BY retrieved_at DESC,completed_at DESC LIMIT 1""",
            (project_run.season_type,project_run.season_year,project_run.as_of)).fetchone()
        sow_rows = connection.execute("""SELECT project_pk FROM horizon_projects.sow_documents
            WHERE season_type=%s AND season_year=%s AND is_current AND uploaded_at<=%s""",
            (project_run.season_type,project_run.season_year,project_run.as_of)).fetchall()
        has_sow_by_project = {row[0] for row in sow_rows}
        no_list = projects_without_progress_list(connection,project_run.season_type,project_run.season_year)
        tasks_by_project = {pk:[] for pk in project_pks}
        for task in tasks:
            tasks_by_project[task["project_pk"]].append({**task,**statuses[str(task["task_id"])],"today":today})
        roster = dict(connection.execute("""SELECT project_pk,count(*) FROM horizon_gt_features.project_members
            WHERE project_pk=ANY(%s) AND roles && ARRAY['engineer','tech_lead']::text[] GROUP BY project_pk""",
            (list(project_pks),)).fetchall()) if project_pks else {}
        stated_dates={str(r[0]) for r in connection.execute("""SELECT task_id FROM horizon_projects.sow_tasks
            WHERE task_id=ANY(%s) AND due_date_source<>'none'""",([t["task_id"] for t in tasks],)).fetchall()} if tasks else set()
        term=academic_semester(project_run.season_type,project_run.season_year)
        semester_over=term is not None and term.is_over(today)
        quiet_period=quiet_period_reason(term,
            today-timedelta(days=RISK_RULES["no_recent_merges_days"]-1),today) is not None
        for pk,start,end in projects:
            task_rows=tasks_by_project[pk]
            due_count=sum(t.get("due_date") is not None and t["due_date"]<today for t in task_rows)
            overdue_count=sum(t.get("due_date") is not None and t["due_date"]<today and
                              t["timeline_status"]=="overdue" for t in task_rows)
            deadline_overdue_count=sum(t.get("due_date") is not None and t["due_date"]<today and
                              t["timeline_status"]=="overdue" and str(t["task_id"]) in stated_dates for t in task_rows)
            project_metric=grouped_metrics.get(pk,{})
            # A week is eligible only once its Sunday has passed. On Sunday,
            # the current week is still in progress and must not enter this rule.
            review_rows=[(week,value) for (week,key),value in project_metric.items()
                         if key=="median_time_to_first_review_hours"]
            last_two=latest_complete_review_medians(review_rows,today)
            project_repos=[r for r in repo_rows if r[0]==pk]
            missing_repo=(not project_repos or any(f"{r[1]}/{r[2]}" not in project_run.source_runs for r in project_repos))
            merged_values=None if missing_repo else merge_by_project[pk]
            ownership_week=sorted({week for (week,key) in project_metric if key=="bus_factor_50"})
            metric_week=ownership_week[-1] if ownership_week else None
            bus=project_metric.get((metric_week,"bus_factor_50")) if metric_week else None
            identity=project_metric.get((metric_week,"unresolved_identity_share")) if metric_week else None
            flags=calculate_flags(as_of=project_run.as_of,window_start=start,
                has_sow=(pk in has_sow_by_project) if source_proof and pk not in no_list else None,due_count=due_count,
                overdue_count=overdue_count,merged_at=merged_values,last_two_complete_review_medians=last_two,
                bus_factor_50=bus,team_size_engineering=int(roster.get(pk,0)),
                unresolved_identity_share=identity,deadline_overdue_count=deadline_overdue_count,
                quiet_period=quiet_period,semester_over=semester_over)
            for flag in flags:
                rows_out.append({"project_pk":pk,**flag})
        analysis_input={"run_id":project_run.run_id,"season_type":project_run.season_type,
            "season_year":project_run.season_year,"as_of":project_run.as_of,"source_runs":project_run.source_runs,
            "project_pks":project_pks,
            "projects":[[pk,start,end] for pk,start,end in projects],
            "project_roster":[list(row) for row in project_roster],
            "members":[list(row) for row in members],
            "tasks":[[str(t["task_id"]),t["project_pk"],t["due_date"],statuses[str(t["task_id"])]] for t in tasks],
            "selected_task_facts":[{key:t[key] for key in ("task_id","project_pk","task_key","title","description",
                "acceptance_criteria","due_date","assignee_pks","breakdown_id")} for t in tasks],
            "timeline_task_facts":frozen_timeline_task_facts(connection,project_run),
            "override_attributions":override_attributions,
            "project_repositories":[list(row) for row in repo_rows],
            "project_activity":freeze_project_activity(connection,project_pks,repo_rows,
                project_run.season_type,project_run.season_year,project_run.as_of),
            "selected_matches":[list(row) for row in match_inputs],
            "matched_pr_facts":[list(row) for row in matched_pr_facts],
            "current_sow_documents":[list(row) for row in sow_docs],
            "metrics":metric_inputs,"repository_pins":project_run.source_runs,
            "merge_facts":{pk:merge_by_project[pk] for pk in sorted(merge_by_project)},
            "missing_repository_pins":[[r[0],r[1],r[2]] for r in repo_rows if f"{r[1]}/{r[2]}" not in project_run.source_runs],
            "sow_source_proof":list(source_proof) if source_proof else None,
            "sow_project_presence":sorted(has_sow_by_project),"engineering_roster_counts":dict(sorted(roster.items())),
            "baseline_run_id":baseline_id,"baseline_frozen_at":baseline_frozen,
            "rules_version":RULES_VERSION}
        analysis_input["availability_gaps"]={pk:{
            "sow_state":"unavailable" if source_proof is None else "present" if pk in has_sow_by_project else "no_sow",
            "missing_repository_pins":[f"{r[1]}/{r[2]}" for r in repo_rows if r[0]==pk and f"{r[1]}/{r[2]}" not in project_run.source_runs],
            "metric_gaps":[[week,key,reason] for metric_pk,week,key,_value,reason in metric_inputs
                if metric_pk==pk and reason is not None],
            "has_engineering_roster":int(roster.get(pk,0))>0,
        } for pk in project_pks}
        if baseline_id:
            ledger=connection.execute("""SELECT season_type,season_year,as_of,published_at FROM horizon_api.publication_runs
                WHERE domain='projects' AND run_id=%s""",(baseline_id,)).fetchone()
            prior_docs=connection.execute("SELECT project_pk,document FROM horizon_api.project_detail WHERE run_id=%s ORDER BY project_pk",(baseline_id,)).fetchall()
            if ledger is None or ledger[0:2]!=(project_run.season_type,project_run.season_year) or not ledger[3]:
                raise Failure(description="T5.8 baseline is missing a validated prior project publication ledger.")
            try:
                for _pk,document in prior_docs: ProjectDetailDocument.model_validate(document)
            except Exception as exc:
                raise Failure(description="T5.8 prior public project detail failed strict validation.") from exc
            analysis_input["baseline_detail_documents"]=[[pk,document] for pk,document in prior_docs]
        else:
            analysis_input["baseline_detail_documents"]=[]
        fingerprint=canonical_sha256(analysis_input)
        if run[7] is not None and run[7]!=fingerprint:
            raise Failure(description="T5.8 immutable analysis inputs changed after risk completion.")
        connection.execute("DELETE FROM horizon_projects.project_risk_flags WHERE run_id=%s",(project_run.run_id,))
        for row in rows_out:
            connection.execute("""INSERT INTO horizon_projects.project_risk_flags
                (run_id,project_pk,flag_key,severity,message,evidence) VALUES (%s,%s,%s,%s,%s,%s)""",
                (project_run.run_id,row["project_pk"],row["flag_key"],row["severity"],row["message"],Jsonb(row["evidence"])) )
        persisted=connection.execute("""SELECT project_pk,flag_key,severity,message,evidence FROM horizon_projects.project_risk_flags
            WHERE run_id=%s ORDER BY project_pk,flag_key""",(project_run.run_id,)).fetchall()
        persisted_rows=[dict(project_pk=r[0],flag_key=r[1],severity=r[2],message=r[3],evidence=r[4]) for r in persisted]
        digest=risk_rows_digest(persisted_rows)
        frozen_payload={"version":"t58-analysis-v1","input":analysis_input,
            "outputs":{"risk_rows_sha256":digest,"health_rows_sha256":None}}
        connection.execute("UPDATE horizon_projects.project_runs SET analysis_input_sha256=%s,analysis_payload=%s WHERE run_id=%s",
                           (fingerprint,Jsonb(json.loads(canonical_json(frozen_payload))),project_run.run_id))
    context.add_output_metadata({"project_run_id":MetadataValue.text(project_run.run_id),
        "projects":MetadataValue.int(len(project_pks)),"risk_flags":MetadataValue.int(len(rows_out)),
        "analysis_input_sha256":MetadataValue.text(fingerprint),"risk_rows_sha256":MetadataValue.text(digest),
        "rules_version":MetadataValue.text(RULES_VERSION),"baseline_run_id":MetadataValue.text(baseline_id or "none")})
    return ProjectRiskSnapshot(project_run.run_id,project_run.season_type,project_run.season_year,
        project_run.as_of,project_run.source_runs,fingerprint,project_pks,digest)


@asset_check(asset=project_risk_flags,name="project_risk_flags_integrity",
             additional_ins={"project_run":AssetIn(["horizon_projects","project_run"])})
def project_risk_flags_integrity(context: AssetCheckExecutionContext, project_risk_flags: ProjectRiskSnapshot,
                                 project_run: ProjectRun, postgres: PostgresResource) -> AssetCheckResult:
    try:
        snapshot=ProjectRiskSnapshot.from_mapping(project_risk_flags)
        with postgres.connect() as connection:
            scope=connection.execute("""SELECT season_type,season_year,as_of,source_runs,analysis_input_sha256,status
                FROM horizon_projects.project_runs WHERE run_id=%s""",(project_run.run_id,)).fetchone()
            rows=connection.execute("""SELECT project_pk,flag_key,severity,message,evidence FROM horizon_projects.project_risk_flags
                WHERE run_id=%s ORDER BY project_pk,flag_key""",(project_run.run_id,)).fetchall()
            payload=connection.execute("SELECT analysis_payload FROM horizon_projects.project_runs WHERE run_id=%s",
                (project_run.run_id,)).fetchone()
            frozen_input=payload[0].get("input",{}) if payload and isinstance(payload[0],dict) else {}
            validate_metric_coverage(connection,project_run,[(row[0],row[1]) for row in frozen_input.get("projects",[])])
        facts=[dict(project_pk=r[0],flag_key=r[1],severity=r[2],message=r[3],evidence=r[4]) for r in rows]
        frozen_pks=payload[0].get("input",{}).get("project_pks") if payload and isinstance(payload[0],dict) else None
        frozen_digest=payload[0].get("outputs",{}).get("risk_rows_sha256") if payload and isinstance(payload[0],dict) else None
        passed=(scope is not None and scope[0:3]==(project_run.season_type,project_run.season_year,project_run.as_of)
            and dict(scope[3])==project_run.source_runs and scope[4]==snapshot.input_sha256
            and scope[5] in {"running","computed","published"}
            and frozen_pks==list(snapshot.project_pks)
            and frozen_digest==snapshot.risk_rows_sha256
            and all(r["project_pk"] in snapshot.project_pks for r in facts)
            and risk_rows_digest(facts)==snapshot.risk_rows_sha256)
        return AssetCheckResult(passed=passed,description="T5.8 risk snapshot reconciles to run-scoped SQL." if passed else "T5.8 risk SQL/provenance mismatch.",
            metadata={"project_run_id":MetadataValue.text(project_run.run_id),"rows":MetadataValue.int(len(facts))})
    except Exception as exc:
        return AssetCheckResult(passed=False,description=f"T5.8 risk integrity validation failed: {type(exc).__name__}.")
