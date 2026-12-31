"""Registered T5.8 project-health calculation stage."""
from datetime import timedelta
import json
from dagster import AssetCheckExecutionContext, AssetCheckResult, AssetIn, AssetKey, AssetExecutionContext, Failure, MetadataValue, asset, asset_check
from psycopg.types.json import Jsonb

from ..storage import PostgresResource
from .analysis_contracts import ProjectRiskSnapshot, SowFindingsSnapshot, canonical_json, canonical_sha256
from .assets import ProjectRun, _selected_tasks
from ..health_rubric import (RUBRIC_VERSION, RUBRIC_VERSIONS, TRAILING_WEEKS, combine_dimensions, compute_delivery,
                            compute_flow, compute_ownership, compute_quality, compute_risk,
                            latest_complete_week_anchor, quiet_period_reason, teaching_days_between,
                            trailing_window_inputs, WEIGHTS)
from ..academic_calendar import semester as academic_semester
from .read_models import ProjectDetailDocument
from .run_metrics import NEW_YORK
from .sow_breakdown import PROMPT_VERSION as SOW_BREAKDOWN_PROMPT_VERSION
from .project_risk_asset import (frozen_timeline_task_facts, latest_asof_override_attributions,
                                validate_metric_coverage)


@asset(key=AssetKey(["horizon_projects","project_health"]),
       ins={"project_run":AssetIn(["horizon_projects","project_run"]),
            "project_risk_flags":AssetIn(["horizon_projects","project_risk_flags"]),
            "sow_findings":AssetIn(["horizon_projects","sow_findings"])},
       group_name="14_project_health",kinds={"python","postgres"},owners=["team:innovateshah"],
       tags={"spec":"T5.8"},description=f"Computes project health (rubric {RUBRIC_VERSION}) from the run snapshot, risk findings, and prior public project state.",
       metadata={"table":"horizon_projects.project_health","privacy":"private"})
def project_health(context:AssetExecutionContext,project_run:ProjectRun,project_risk_flags:ProjectRiskSnapshot,
                   sow_findings:SowFindingsSnapshot,postgres:PostgresResource)->int:
    risk=ProjectRiskSnapshot.from_mapping(project_risk_flags)
    findings=sow_findings
    if not isinstance(findings,SowFindingsSnapshot):
        raise Failure(description="T5.8 health requires the typed T5.9 findings snapshot.")
    if (findings.run_id!=project_run.run_id or findings.input_sha256!=risk.input_sha256
        or findings.source_runs!=project_run.source_runs):
        raise Failure(description="T5.8 health findings proof does not match the frozen risk input.")
    if risk.run_id!=project_run.run_id or risk.source_runs!=project_run.source_runs:
        raise Failure(description="T5.8 health inputs do not match the risk run snapshot.")
    today=project_run.as_of.astimezone(NEW_YORK).date()
    with postgres.connect() as connection:
        run=connection.execute("""SELECT season_type,season_year,as_of,source_runs,status,health_baseline_run_id,
            health_baseline_frozen_at,analysis_input_sha256,findings_manifest,analysis_payload FROM horizon_projects.project_runs
            WHERE run_id=%s FOR UPDATE""",(project_run.run_id,)).fetchone()
        if run is None or (run[0],run[1],run[2],dict(run[3]))!=(project_run.season_type,project_run.season_year,project_run.as_of,project_run.source_runs):
            raise Failure(description="T5.8 health run provenance mismatch.")
        if run[4] not in {"running","computed","published"} or run[6] is None or run[7]!=risk.input_sha256:
            raise Failure(description="T5.8 health requires a complete real risk stage and frozen baseline.")
        payload=run[9]
        if (not isinstance(payload,dict) or payload.get("version")!="t58-analysis-v1"
            or canonical_sha256(payload.get("input"))!=run[7]
            or payload.get("input",{}).get("baseline_run_id")!=run[5]
            or canonical_sha256(payload.get("input",{}).get("baseline_frozen_at"))!=canonical_sha256(run[6])
            or payload.get("outputs",{}).get("risk_rows_sha256")!=risk.risk_rows_sha256):
            raise Failure(description="T5.8 health input payload failed its frozen risk proof.")
        validate_metric_coverage(connection,project_run,[(row[0],row[1]) for row in payload["input"].get("projects",[])])
        if run[4] in {"computed","published"}:
            frozen_rows=connection.execute("""SELECT project_pk,rubric_version,reporting_week,health_score,health_status,coverage,dimensions
                FROM horizon_projects.project_health WHERE run_id=%s ORDER BY project_pk""",(project_run.run_id,)).fetchall()
            frozen_project_pks=tuple(row[0] for row in payload["input"].get("project_roster",[]))
            if (tuple(r[0] for r in frozen_rows)!=frozen_project_pks or any(
                r[1] not in RUBRIC_VERSIONS or not isinstance(r[6],list) or
                {d.get("key") for d in r[6] if isinstance(d,dict)}!=set(WEIGHTS) or not 0<=r[5]<=1 or
                (r[3] is not None and not 0<=r[3]<=100) for r in frozen_rows)):
                raise Failure(description="T5.8 terminal health SQL does not match its frozen roster or rubric.")
            frozen_digest=canonical_sha256([dict(project_pk=r[0],rubric_version=r[1],reporting_week=r[2],
                health_score=r[3],health_status=r[4],coverage=r[5],dimensions=r[6]) for r in frozen_rows])
            if payload.get("outputs",{}).get("health_rows_sha256")!=frozen_digest:
                raise Failure(description="T5.8 terminal health SQL differs from its frozen digest.")
            context.add_output_metadata({"project_run_id":MetadataValue.text(project_run.run_id),
                "projects":MetadataValue.int(len(frozen_rows)),"replay":MetadataValue.text("read-only")})
            return len(frozen_rows)
        projects=connection.execute("""SELECT project_pk,window_start,window_end,friendly_name FROM horizon_gt_features.projects
            WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",(run[0],run[1])).fetchall()
        frozen_project_rows=payload["input"].get("project_roster",[])
        current_project_rows=connection.execute("""SELECT project_pk,season_type,season_year,name,friendly_name,window_start,window_end
            FROM horizon_gt_features.projects WHERE project_pk=ANY(%s) ORDER BY project_pk""",([r[0] for r in projects],)).fetchall() if projects else []
        if canonical_sha256([list(r) for r in current_project_rows])!=canonical_sha256(frozen_project_rows):
            raise Failure(description="T5.8 project roster changed after the risk input was frozen.")
        current_member_facts=connection.execute("""SELECT project_pk,authentik_user_pk,username,display_name,roles
            FROM horizon_gt_features.project_members WHERE project_pk=ANY(%s)
            ORDER BY project_pk,authentik_user_pk""",([r[0] for r in projects],)).fetchall() if projects else []
        if canonical_sha256([list(r) for r in current_member_facts])!=canonical_sha256(payload["input"].get("members",[])):
            raise Failure(description="T5.8 member roster changed after the risk input was frozen.")
        selected_tasks=_selected_tasks(connection,project_run)
        selected_task_facts=[{key:t[key] for key in ("task_id","project_pk","task_key","title","description",
            "acceptance_criteria","due_date","assignee_pks","breakdown_id")} for t in selected_tasks]
        if canonical_sha256(selected_task_facts)!=canonical_sha256(payload["input"].get("selected_task_facts",[])):
            raise Failure(description="T5.8 selected SOW task facts changed after risk analysis.")
        task_status_rows=connection.execute("""SELECT task_id,completion,timeline_status,evidence_state,completion_value,completed_at,owner_pks
            FROM horizon_projects.sow_task_status WHERE run_id=%s ORDER BY task_id""",(project_run.run_id,)).fetchall()
        current_statuses={str(r[0]):dict(completion=r[1],timeline_status=r[2],evidence_state=r[3],completion_value=float(r[4]),
            completed_at=r[5],owner_pks=list(r[6]))
            for r in task_status_rows}
        current_task_run_facts=[[str(t["task_id"]),t["project_pk"],t["due_date"],current_statuses.get(str(t["task_id"]))]
            for t in selected_tasks]
        if canonical_sha256(current_task_run_facts)!=canonical_sha256(payload["input"].get("tasks",[])):
            raise Failure(description="T5.4 completion facts changed after risk analysis.")
        if canonical_sha256(frozen_timeline_task_facts(connection,project_run))!=canonical_sha256(
            payload["input"].get("timeline_task_facts",[])):
            raise Failure(description="T5.4 timeline task fields changed after risk analysis.")
        current_overrides=latest_asof_override_attributions(connection,[t["task_id"] for t in selected_tasks],project_run.as_of)
        if canonical_sha256(current_overrides)!=canonical_sha256(payload["input"].get("override_attributions",{})):
            raise Failure(description="T5.4 applied override attribution changed after risk analysis.")
        current_sow_facts=connection.execute("""SELECT sow_id,project_pk,file_name,content_type,sha256,uploaded_at
            FROM horizon_projects.sow_documents WHERE season_type=%s AND season_year=%s AND is_current AND uploaded_at<=%s
            ORDER BY project_pk,sow_id""",(run[0],run[1],project_run.as_of)).fetchall()
        if canonical_sha256([list(r) for r in current_sow_facts])!=canonical_sha256(payload["input"].get("current_sow_documents",[])):
            raise Failure(description="T5.3 SOW document selection changed after risk analysis.")
        current_matches=connection.execute("""SELECT task_id,organization,repository,pr_number,confidence,reason
            FROM horizon_projects.sow_task_matches WHERE run_id=%s ORDER BY task_id,organization,repository,pr_number""",
            (project_run.run_id,)).fetchall()
        if canonical_sha256([list(r) for r in current_matches])!=canonical_sha256(payload["input"].get("selected_matches",[])):
            raise Failure(description="T5.4 task-to-PR matches changed after risk analysis.")
        flow_week_rows=connection.execute("""SELECT DISTINCT week_start FROM horizon_projects.project_metrics
            WHERE run_id=%s AND metric_key='prs_touched' AND week_start+6<=%s ORDER BY week_start DESC""",
            (project_run.run_id,today)).fetchall()
        no_reporting_week=not bool(flow_week_rows)
        reporting_week=flow_week_rows[0][0] if flow_week_rows else latest_complete_week_anchor(today)
        metrics=connection.execute("""SELECT project_pk,week_start,metric_key,value,missing_reason FROM horizon_projects.project_metrics
            WHERE run_id=%s ORDER BY project_pk,week_start,metric_key""",(project_run.run_id,)).fetchall()
        current_metric_facts=[[pk,week.isoformat(),key,value,reason] for pk,week,key,value,reason in metrics]
        if canonical_sha256(current_metric_facts)!=canonical_sha256(payload["input"].get("metrics",[])):
            raise Failure(description="T5.8 health metrics changed after the risk input was frozen.")
        by_metric={}
        for pk,week,key,value,reason in metrics: by_metric[(pk,week,key)]=(value,reason)
        # v2: Flow and Quality read the trailing complete weeks (newest first), with each week's counts.
        window_weeks=[r[0] for r in flow_week_rows[:TRAILING_WEEKS]]
        # v3: activity is judged against teaching days. The Flow window is the trailing weeks;
        # the active-engineer window is the 14 days the ownership metric counts activity in.
        term=academic_semester(run[0],run[1])
        flow_start,flow_end=(min(window_weeks),max(window_weeks)+timedelta(days=6)) if window_weeks else (None,None)
        flow_teaching_days=(teaching_days_between(term,flow_start,flow_end)[0] if term and window_weeks else None)
        flow_quiet=quiet_period_reason(term,flow_start,flow_end) if window_weeks else None
        activity_quiet=quiet_period_reason(term,today-timedelta(days=13),today)
        metric_evidence={(pk,week,key):ev for pk,week,key,ev in connection.execute("""SELECT project_pk,week_start,metric_key,evidence
            FROM horizon_projects.project_metrics WHERE run_id=%s AND week_start=ANY(%s)""",
            (project_run.run_id,window_weeks)).fetchall()} if window_weeks else {}
        if run[8] is None or set(findings.project_counts)!=set(risk.project_pks):
            raise Failure(description="T5.8 requires T5.9 project completion proof for the exact season roster.")
        tasks=connection.execute("""SELECT t.project_pk,t.task_id,t.due_date,s.completion,s.completion_value,s.evidence_state,t.due_date_source
            FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING(task_id)
            JOIN horizon_projects.sow_breakdowns b USING(breakdown_id) JOIN horizon_projects.sow_documents d USING(sow_id)
            WHERE s.run_id=%s AND d.is_current AND d.uploaded_at<=%s AND d.season_type=%s AND d.season_year=%s
              AND b.sha256=d.sha256 AND b.prompt_version=horizon_projects.breakdown_prompt_version(d.season_type,d.season_year,%s) AND b.status='complete'
            ORDER BY t.project_pk,t.due_date NULLS LAST,t.sort_order""",
            (project_run.run_id,project_run.as_of,run[0],run[1],SOW_BREAKDOWN_PROMPT_VERSION)).fetchall()
        task_by_project={pk:[] for pk,_,_,_ in projects}
        frozen_overrides=payload["input"].get("override_attributions",{})
        for pk,task_id,due,completion,value,evidence,date_source in tasks:
            override_done=frozen_overrides.get(str(task_id),{}).get("completion")=="done"
            task_by_project.setdefault(pk,[]).append({"today":today,"due_date":due,"completion":completion,
                "completion_value":float(value),"evidence_state":evidence,"override_done":override_done is True,
                "due_date_source":date_source})
        no_sow_projects={pk for pk,state in findings.project_states.items() if state=="no_sow"}
        members={r[0] for r in connection.execute("SELECT DISTINCT project_pk FROM horizon_gt_features.project_members WHERE project_pk=ANY(%s)",([p[0] for p in projects],)).fetchall()} if projects else set()
        repo_rows=connection.execute("""SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories
            WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository""",([p[0] for p in projects],)).fetchall() if projects else []
        flags=connection.execute("SELECT project_pk,flag_key,severity,message,evidence FROM horizon_projects.project_risk_flags WHERE run_id=%s ORDER BY project_pk,flag_key",(project_run.run_id,)).fetchall()
        prior_docs=dict(payload["input"].get("baseline_detail_documents",[]))
        output=[]
        for pk,start,end,_name in projects:
            project_metrics={(week,key):value for (p,week,key),(value,_) in by_metric.items() if p==pk}
            due_tasks=[{**t,"today":today} for t in task_by_project.get(pk,[])]
            delivery=compute_delivery(tasks=due_tasks,has_sow=(pk not in no_sow_projects))
            f=trailing_window_inputs(window_weeks,lambda week,key,pk=pk:(
                (by_metric[(pk,week,key)][0],metric_evidence.get((pk,week,key))) if (pk,week,key) in by_metric else None),
                teaching_days=flow_teaching_days)
            own_week=today-timedelta(days=today.weekday())
            own={key:project_metrics.get((own_week,key)) for key in ("active_contributors","team_size_engineering","active_engineers","top_owner_share","former_member_line_share")}
            project_repo_slugs={f"{r[1]}/{r[2]}" for r in repo_rows if r[0]==pk}
            no_code="no_repository" if not project_repo_slugs else None
            window_reason=no_code or ("no_reporting_week" if no_reporting_week else None)
            flow=compute_flow(values=f,prs_touched=f["prs_touched"],active_contributors=own["active_contributors"],
                missing_reason=window_reason,quiet_reason=flow_quiet)
            quality=compute_quality(merged=f["merged_total"],approved_share=f["merged_prs_approved_share"],
                changes_requested_share=f["changes_requested_share"],missing_reason=window_reason)
            complete=bool(project_repo_slugs) and all(slug in project_run.source_runs for slug in project_repo_slugs)
            ownership=compute_ownership(top_owner_share=own["top_owner_share"],former_member_line_share=own["former_member_line_share"],
                active_engineers=own["active_engineers"],team_size_engineering=own["team_size_engineering"],
                complete_source=complete,has_members=pk in members,missing_reason=no_code,quiet_reason=activity_quiet)
            baseline_doc=prior_docs.get(pk)
            prev_count=None
            if baseline_doc is not None:
                validated_prior=ProjectDetailDocument.model_validate(baseline_doc)
                prev_count=sum(x.severity in {"warning","critical"} for x in validated_prior.risk_flags)+sum(
                    x.type=="evidence_gap" and x.review_status=="open" for x in validated_prior.findings)
            current_n=sum(row[0]==pk and row[2] in {"warning","critical"} for row in flags)+connection.execute("""SELECT count(*) FROM horizon_projects.sow_findings
                WHERE run_id=%s AND project_pk=%s AND finding_type='evidence_gap' AND review_status='open'""",(project_run.run_id,pk)).fetchone()[0]
            current_rows_exist=findings.project_counts.get(pk,0)>0
            risk_dim=compute_risk(delta=(current_n-prev_count if prev_count is not None else None),
                current_finding_rows_exist=current_rows_exist,previous_published_count_exists=prev_count is not None,
                current_finding_state=findings.project_states[pk])
            dimensions=[delivery,flow,quality,ownership,risk_dim]
            combined=combine_dimensions(dimensions)
            output.append((pk,combined))
        connection.execute("DELETE FROM horizon_projects.project_health WHERE run_id=%s",(project_run.run_id,))
        for pk,health in output:
            connection.execute("""INSERT INTO horizon_projects.project_health(run_id,project_pk,rubric_version,reporting_week,health_score,health_status,coverage,dimensions)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s)""",(project_run.run_id,pk,RUBRIC_VERSION,reporting_week,health["score"],health["status"],health["coverage"],Jsonb(health["dimensions"])))
        actual=connection.execute("SELECT count(*) FROM horizon_projects.project_health WHERE run_id=%s",(project_run.run_id,)).fetchone()[0]
        if actual!=len(projects): raise Failure(description="T5.8 health SQL row count does not match the season roster.")
        persisted=connection.execute("""SELECT project_pk,rubric_version,reporting_week,health_score,health_status,coverage,dimensions
            FROM horizon_projects.project_health WHERE run_id=%s ORDER BY project_pk""",(project_run.run_id,)).fetchall()
        health_digest=canonical_sha256([dict(project_pk=r[0],rubric_version=r[1],reporting_week=r[2],
            health_score=r[3],health_status=r[4],coverage=r[5],dimensions=r[6]) for r in persisted])
        payload["outputs"]["health_rows_sha256"]=health_digest
        connection.execute("UPDATE horizon_projects.project_runs SET analysis_payload=%s WHERE run_id=%s",
            (Jsonb(json.loads(canonical_json(payload))),project_run.run_id))
    context.add_output_metadata({"project_run_id":MetadataValue.text(project_run.run_id),"projects":MetadataValue.int(actual),"reporting_week":MetadataValue.text(reporting_week.isoformat()),"rubric_version":MetadataValue.text(RUBRIC_VERSION)})
    return actual


@asset_check(asset=project_health,name="project_health_integrity",additional_ins={"project_run":AssetIn(["horizon_projects","project_run"])})
def project_health_integrity(context:AssetCheckExecutionContext,project_health:int,project_run:ProjectRun,postgres:PostgresResource)->AssetCheckResult:
    del context,project_health
    with postgres.connect() as connection:
        payload=connection.execute("SELECT analysis_payload FROM horizon_projects.project_runs WHERE run_id=%s",(project_run.run_id,)).fetchone()
        rows=connection.execute("""SELECT project_pk,rubric_version,reporting_week,health_score,health_status,coverage,dimensions
            FROM horizon_projects.project_health WHERE run_id=%s ORDER BY project_pk""",(project_run.run_id,)).fetchall()
    frozen_pks=payload[0].get("input",{}).get("project_pks") if payload and isinstance(payload[0],dict) else None
    frozen_projects=payload[0].get("input",{}).get("projects",[]) if payload and isinstance(payload[0],dict) else []
    try:
        with postgres.connect() as connection:
            validate_metric_coverage(connection,project_run,[(row[0],row[1]) for row in frozen_projects])
    except Exception:
        return AssetCheckResult(passed=False,description="Health metric source coverage is incomplete.")
    digest=canonical_sha256([dict(project_pk=r[0],rubric_version=r[1],reporting_week=r[2],health_score=r[3],
        health_status=r[4],coverage=r[5],dimensions=r[6]) for r in rows])
    expected_digest=payload[0].get("outputs",{}).get("health_rows_sha256") if payload and isinstance(payload[0],dict) else None
    passed=(isinstance(frozen_pks,list) and tuple(r[0] for r in rows)==tuple(frozen_pks)
        and all(r[1] in RUBRIC_VERSIONS for r in rows) and digest==expected_digest)
    return AssetCheckResult(passed=passed,description="One project-health row exists per frozen season project." if passed else "Health rows do not reconcile to the frozen project roster.")
