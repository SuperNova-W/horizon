"""Atomic T5.8 project read-model publisher."""
import json
from datetime import date, datetime, timezone
from decimal import Decimal
from math import isfinite
from urllib.parse import urlsplit

from dagster import (AssetCheckExecutionContext, AssetCheckResult, AssetIn, AssetKey,
                     AssetExecutionContext, Failure, MetadataValue, asset, asset_check)
from psycopg.types.json import Jsonb

from ..storage import PostgresResource
from .analysis_contracts import (ProjectRiskSnapshot, SowFindingsSnapshot,
                                  risk_rows_digest, findings_rows_digest, canonical_json, canonical_sha256)
from ..academic_calendar import work_window
from .assets import ProjectRun, _selected_tasks
from ..health_rubric import RUBRIC_VERSION
from .run_metrics import NEW_YORK
from .sow_breakdown import PROMPT_VERSION as SOW_BREAKDOWN_PROMPT_VERSION
from .read_models import ProjectDetailDocument, ProjectTimelineDocument
from .project_risk_asset import (frozen_timeline_task_facts, latest_asof_override_attributions,
                                validate_metric_coverage)
from .progress_summary import summarize_project_progress


SERIES_LABELS = {
    "prs_opened": ("PRs opened", "PRs"), "prs_merged": ("PRs merged", "PRs"),
    "open_prs_end_of_week": ("Open PRs at week end", "PRs"),
    "median_open_pr_age_days": ("Median open PR age", "days"),
    "median_time_to_first_review_hours": ("Median time to first review", "hours"),
    "median_time_to_merge_hours": ("Median time to merge", "hours"),
    "prs_touched": ("PRs touched", "PRs"),
    "merged_prs_approved_share": ("Merged PRs approved", "share"),
    "changes_requested_share": ("Changes requested", "share"),
    "active_contributors": ("Active contributors", "people"),
    "team_size_engineering": ("Engineering team size", "people"),
    "active_engineers": ("Active engineers", "people"),
    "bus_factor_50": ("Bus factor at 50%", "people"),
    "top_owner_share": ("Top owner share", "share"),
    "former_member_line_share": ("Former member line share", "share"),
    "unresolved_identity_share": ("Unresolved identity share", "share"),
}


def _json_value(value):
    return value.isoformat() if hasattr(value,"isoformat") else value


def _exact_count(value, field: str, *, nullable: bool = False):
    """Normalize PostgreSQL integral NUMERIC counts without coercing bad values."""
    if value is None:
        if nullable:
            return None
        raise Failure(description=f"T5.8 {field} is unavailable.")
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise Failure(description=f"T5.8 {field} is not an integer count.")
    if isinstance(value, Decimal) and value != value.to_integral_value():
        raise Failure(description=f"T5.8 {field} is not an integer count.")
    if isinstance(value,float) and (not isfinite(value) or not value.is_integer()):
        raise Failure(description=f"T5.8 {field} is not an integer count.")
    result = int(value)
    if result < 0:
        raise Failure(description=f"T5.8 {field} is negative.")
    return result


_RISK_EVIDENCE_FIELDS = {
    "overdue_tasks": {"overdue_count", "due_count"},
    "no_sow": {"window_start", "days_since_window_start"},
    "no_recent_merges": {"lookback_days", "eligible_merge_count"},
    "review_bottleneck": {"complete_week_medians_hours", "threshold_hours"},
    "single_owner": {"bus_factor_50", "team_size_engineering"},
    "unresolved_identities": {"unresolved_identity_share", "threshold"},
}


def _public_risk_evidence(key: str, raw):
    """Keep only the named, numeric/date evidence supported by risk-v1."""
    allowed = _RISK_EVIDENCE_FIELDS.get(key)
    if allowed is None or not isinstance(raw, dict):
        raise Failure(description="T5.8 risk evidence uses an unsupported public schema.")
    result = {field: raw[field] for field in allowed if field in raw}
    if set(result) != allowed:
        raise Failure(description="T5.8 risk evidence is incomplete.")
    numeric_fields={"days_since_window_start","lookback_days","eligible_merge_count","threshold_hours",
        "bus_factor_50","team_size_engineering","threshold","unresolved_identity_share","overdue_count","due_count"}
    integer_fields={"days_since_window_start","lookback_days","eligible_merge_count","bus_factor_50",
        "team_size_engineering","overdue_count","due_count"}
    for field,value in result.items():
        if field=="complete_week_medians_hours":
            if (not isinstance(value,list) or len(value)!=2 or any(
                isinstance(number,bool) or not isinstance(number,(int,float,Decimal))
                or not isfinite(float(number)) for number in value)):
                raise Failure(description="T5.8 risk evidence has invalid complete-week medians.")
            result[field]=[float(number) for number in value]
        elif field in numeric_fields:
            if isinstance(value,bool) or not isinstance(value,(int,float,Decimal)) or not isfinite(float(value)):
                raise Failure(description="T5.8 risk evidence has an invalid numeric value.")
            if field in integer_fields and type(value) is not int:
                raise Failure(description="T5.8 risk evidence has an invalid integer count.")
        elif field=="window_start":
            if not isinstance(value,str):
                raise Failure(description="T5.8 risk evidence has an invalid window date.")
            try: date.fromisoformat(value)
            except ValueError as exc: raise Failure(description="T5.8 risk evidence has an invalid window date.") from exc
        elif isinstance(value,(dict,list,tuple,set)):
            raise Failure(description="T5.8 risk evidence contains unsupported nested data.")
    return result


def _assert_frozen_source_facts(connection, project_run: ProjectRun, payload: dict) -> None:
    """Fail if mutable source SQL changed after risk/findings/health froze it."""
    frozen=payload["input"]
    project_pks=frozen["project_pks"]
    checks=[
        ("project_members", """SELECT project_pk,authentik_user_pk,username,display_name,roles
            FROM horizon_gt_features.project_members WHERE project_pk=ANY(%s)
            ORDER BY project_pk,authentik_user_pk""",(project_pks,),"members"),
        ("project_repositories", """SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories
            WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository""",(project_pks,),"project_repositories"),
        ("project_metrics", """SELECT project_pk,week_start,metric_key,value,missing_reason FROM horizon_projects.project_metrics
            WHERE run_id=%s ORDER BY project_pk,week_start,metric_key""",(project_run.run_id,),"metrics"),
        ("current_sow_documents", """SELECT sow_id,project_pk,file_name,content_type,sha256,uploaded_at
            FROM horizon_projects.sow_documents WHERE season_type=%s AND season_year=%s AND is_current AND uploaded_at<=%s
            ORDER BY project_pk,sow_id""",(project_run.season_type,project_run.season_year,project_run.as_of),"current_sow_documents"),
        ("selected_matches", """SELECT task_id,organization,repository,pr_number,confidence,reason
            FROM horizon_projects.sow_task_matches WHERE run_id=%s ORDER BY task_id,organization,repository,pr_number""",
            (project_run.run_id,),"selected_matches"),
    ]
    for label,query,params,key in checks:
        rows=connection.execute(query,params).fetchall()
        if label=="project_metrics":
            current=[[pk,week.isoformat(),metric,value,reason] for pk,week,metric,value,reason in rows]
        else:
            current=[list(row) for row in rows]
        if canonical_sha256(current)!=canonical_sha256(frozen.get(key,[])):
            raise Failure(description=f"T5.8 {label} changed after the immutable input snapshot.")
    selected_tasks=_selected_tasks(connection,project_run)
    task_facts=[{key:t[key] for key in ("task_id","project_pk","task_key","title","description",
        "acceptance_criteria","due_date","assignee_pks","breakdown_id")} for t in selected_tasks]
    if canonical_sha256(task_facts)!=canonical_sha256(frozen.get("selected_task_facts",[])):
        raise Failure(description="T5.8 selected task content changed after the immutable input snapshot.")
    current_overrides=latest_asof_override_attributions(connection,[t["task_id"] for t in selected_tasks],project_run.as_of)
    if canonical_sha256(current_overrides)!=canonical_sha256(frozen.get("override_attributions",{})):
        raise Failure(description="T5.4 as-of override attribution changed after the immutable input snapshot.")
    if canonical_sha256(frozen_timeline_task_facts(connection,project_run))!=canonical_sha256(frozen.get("timeline_task_facts",[])):
        raise Failure(description="T5.4 timeline task fields changed after the immutable input snapshot.")
    status_rows=connection.execute("""SELECT task_id,completion,timeline_status,evidence_state,completion_value,completed_at,owner_pks
        FROM horizon_projects.sow_task_status WHERE run_id=%s ORDER BY task_id""",(project_run.run_id,)).fetchall()
    status_map={str(r[0]):dict(completion=r[1],timeline_status=r[2],evidence_state=r[3],completion_value=float(r[4]),
        completed_at=r[5],owner_pks=list(r[6]))
        for r in status_rows}
    task_runs=[[str(t["task_id"]),t["project_pk"],t["due_date"],status_map.get(str(t["task_id"]))] for t in selected_tasks]
    if canonical_sha256(task_runs)!=canonical_sha256(frozen.get("tasks",[])):
        raise Failure(description="T5.4 status facts changed after the immutable input snapshot.")
    matched_refs=sorted({(row[1],row[2],row[3]) for row in connection.execute(
        "SELECT task_id,organization,repository,pr_number FROM horizon_projects.sow_task_matches WHERE run_id=%s",
        (project_run.run_id,)).fetchall()})
    pr_facts=[]
    for organization,repository,number in matched_refs:
        row=connection.execute("""SELECT organization,repository,number,title,html_url,merged,merged_at,created_at
            FROM horizon_gt_features.gitea_pull_requests WHERE organization=%s AND repository=%s AND number=%s
              AND retrieved_at<=%s""",(organization,repository,number,project_run.as_of)).fetchone()
        if row is None: raise Failure(description="T5.8 matched PR disappeared after the immutable input snapshot.")
        pr_facts.append(list(row))
    if canonical_sha256(pr_facts)!=canonical_sha256(frozen.get("matched_pr_facts",[])):
        raise Failure(description="T5.8 matched PR facts changed after the immutable input snapshot.")
    source_proof=connection.execute("""SELECT dagster_run_id,retrieved_at,row_counts,source_version FROM horizon_gt_features.source_fetch_runs
        WHERE source_key='sows' AND season_type=%s AND season_year=%s AND status='complete' AND retrieved_at<=%s
        ORDER BY retrieved_at DESC,completed_at DESC LIMIT 1""",
        (project_run.season_type,project_run.season_year,project_run.as_of)).fetchone()
    if canonical_sha256(list(source_proof) if source_proof else None)!=canonical_sha256(frozen.get("sow_source_proof")):
        raise Failure(description="T5.3 source-fetch proof changed after the immutable input snapshot.")


@asset(key=AssetKey(["horizon_projects","publish_projects"]),
       ins={"project_run":AssetIn(["horizon_projects","project_run"]),
            "project_risk_flags":AssetIn(["horizon_projects","project_risk_flags"]),
            "sow_findings":AssetIn(["horizon_projects","sow_findings"]),
            "project_health":AssetIn(["horizon_projects","project_health"])},
       deps=[AssetKey(["horizon_projects","project_weekly_changes"])],
       group_name="15_project_publication",kinds={"python","postgres"},owners=["team:innovateshah"],
       tags={"spec":"T5.8"},description="Validates project read models and atomically publishes one immutable project snapshot.",
       metadata={"tables":"horizon_api.project_summaries,project_detail,project_sow_timeline,project_weekly_changes","privacy":"public"})
def publish_projects(context:AssetExecutionContext,project_run:ProjectRun,project_risk_flags:ProjectRiskSnapshot,
                     sow_findings:SowFindingsSnapshot,project_health:int,postgres:PostgresResource)->dict:
    risk=ProjectRiskSnapshot.from_mapping(project_risk_flags)
    findings=sow_findings
    if not isinstance(findings,SowFindingsSnapshot):
        raise Failure(description="T5.8 publication requires the typed T5.9 findings snapshot.")
    if (risk.run_id!=project_run.run_id or findings.run_id!=project_run.run_id
        or findings.input_sha256!=risk.input_sha256):
        raise Failure(description="T5.8 publisher inputs do not match one immutable analysis run.")
    published_at=None
    try:
        with postgres.connect() as connection:
            connection.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
                (f"project-publication:{project_run.season_type}:{project_run.season_year}",))
            run=connection.execute("""SELECT season_type,season_year,as_of,source_runs,status,health_baseline_run_id,
                health_baseline_frozen_at,analysis_input_sha256,findings_manifest,published_at,analysis_payload
                FROM horizon_projects.project_runs WHERE run_id=%s FOR UPDATE""",(project_run.run_id,)).fetchone()
            if run is None or (run[0],run[1],run[2],dict(run[3]))!=(project_run.season_type,project_run.season_year,project_run.as_of,project_run.source_runs):
                raise Failure(description="T5.8 publication run scope changed.")
            if run[7]!=risk.input_sha256 or run[8] in ({},None):
                raise Failure(description="T5.8 publication requires complete risk and findings SQL proof.")
            payload=run[10]
            if (not isinstance(payload,dict) or payload.get("version")!="t58-analysis-v1"
                or canonical_sha256(payload.get("input"))!=run[7]
                or payload.get("input",{}).get("baseline_run_id")!=run[5]
                or canonical_sha256(payload.get("input",{}).get("baseline_frozen_at"))!=canonical_sha256(run[6])
                or payload.get("outputs",{}).get("risk_rows_sha256")!=risk.risk_rows_sha256
                or payload.get("outputs",{}).get("health_rows_sha256") is None):
                raise Failure(description="T5.8 publication frozen analysis payload is missing or invalid.")
            frozen_projects=payload["input"].get("projects",[])
            validate_metric_coverage(connection,project_run,[(row[0],row[1]) for row in frozen_projects])
            risk_rows=connection.execute("SELECT project_pk,flag_key,severity,message,evidence FROM horizon_projects.project_risk_flags WHERE run_id=%s ORDER BY project_pk,flag_key",(project_run.run_id,)).fetchall()
            risk_facts=[dict(project_pk=r[0],flag_key=r[1],severity=r[2],message=r[3],evidence=r[4]) for r in risk_rows]
            if risk_rows_digest(risk_facts)!=risk.risk_rows_sha256 or any(r["project_pk"] not in risk.project_pks for r in risk_facts):
                raise Failure(description="T5.8 risk SQL does not match its typed digest or frozen roster.")
            finding_sql=connection.execute("""SELECT finding_id,run_id,project_pk,finding_type,severity,summary,task_ids,pr_refs,model,prompt_version,review_status,reviewed_by,reviewed_at
                FROM horizon_projects.sow_findings WHERE run_id=%s ORDER BY project_pk,finding_id""",(project_run.run_id,)).fetchall()
            finding_facts=[dict(zip(("finding_id","run_id","project_pk","finding_type","severity","summary","task_ids","pr_refs","model","prompt_version","review_status","reviewed_by","reviewed_at"),r)) for r in finding_sql]
            if findings_rows_digest(finding_facts)!=findings.findings_rows_sha256:
                raise Failure(description="T5.8 findings SQL does not match its typed digest.")
            current=connection.execute("""SELECT run_id FROM horizon_api.publications
                WHERE domain='projects' AND season_type=%s AND season_year=%s""",(run[0],run[1])).fetchone()
            current_id=current[0] if current else None
            if run[4]=="published":
                ledger=connection.execute("""SELECT published_at FROM horizon_api.publication_runs
                    WHERE domain='projects' AND run_id=%s AND season_type=%s AND season_year=%s""",
                    (project_run.run_id,run[0],run[1])).fetchone()
                count=connection.execute("SELECT count(*) FROM horizon_api.project_summaries WHERE run_id=%s",(project_run.run_id,)).fetchone()[0]
                persisted=connection.execute("""SELECT
                    (SELECT jsonb_agg(to_jsonb(s) ORDER BY s.project_pk) FROM horizon_api.project_summaries s WHERE s.run_id=%s),
                    (SELECT jsonb_agg(jsonb_build_array(d.project_pk,d.document) ORDER BY d.project_pk) FROM horizon_api.project_detail d WHERE d.run_id=%s),
                    (SELECT jsonb_agg(jsonb_build_array(t.project_pk,t.document) ORDER BY t.project_pk) FROM horizon_api.project_sow_timeline t WHERE t.run_id=%s)""",
                    (project_run.run_id,project_run.run_id,project_run.run_id)).fetchone()
                publication_digest=canonical_sha256(list(persisted))
                if (ledger is None or count!=len(risk.project_pks)
                    or any(connection.execute(f"SELECT count(*) FROM horizon_api.{table} WHERE run_id=%s",(project_run.run_id,)).fetchone()[0]!=count
                        for table in ("project_detail","project_sow_timeline"))
                    or payload.get("outputs",{}).get("publication_rows_sha256")!=publication_digest):
                    raise Failure(description="T5.8 published replay rows or frozen publication digest are incomplete or changed.")
                published_at=ledger[0]
                context.add_output_metadata({"project_run_id":MetadataValue.text(project_run.run_id),"replay":MetadataValue.text("read-only"),"current_run_id":MetadataValue.text(current_id or "none"),"projects":MetadataValue.int(count),"published_at":MetadataValue.text(published_at.isoformat())})
                return {"run_id":project_run.run_id,"published_at":published_at.isoformat(),"projects":count,"replay":True}
            if run[4] not in {"running","computed"}:
                raise Failure(description="T5.8 cannot publish a failed project run.")
            if current_id!=run[5]:
                raise Failure(description="T5.8 baseline is stale; current projects publication changed after analysis.")
            projects=connection.execute("""SELECT project_pk,season_type,season_year,name,friendly_name,window_start,window_end
                FROM horizon_gt_features.projects WHERE season_type=%s AND season_year=%s AND archived=FALSE ORDER BY project_pk""",(run[0],run[1])).fetchall()
            if tuple(p[0] for p in projects)!=risk.project_pks:
                raise Failure(description="T5.8 project roster changed after risk analysis.")
            if canonical_sha256([list(p) for p in projects])!=canonical_sha256(payload["input"].get("project_roster",[])):
                raise Failure(description="T5.8 public project roster changed after risk analysis.")
            _assert_frozen_source_facts(connection,project_run,payload)
            health=connection.execute("""SELECT project_pk,rubric_version,reporting_week,health_score,health_status,coverage,dimensions
                FROM horizon_projects.project_health WHERE run_id=%s ORDER BY project_pk""",(project_run.run_id,)).fetchall()
            if tuple(r[0] for r in health)!=risk.project_pks or len(health)!=project_health:
                raise Failure(description="T5.8 project health SQL coverage is incomplete.")
            health_digest=canonical_sha256([dict(project_pk=r[0],rubric_version=r[1],reporting_week=r[2],
                health_score=r[3],health_status=r[4],coverage=r[5],dimensions=r[6]) for r in health])
            if health_digest!=payload["outputs"]["health_rows_sha256"]:
                raise Failure(description="T5.8 health SQL differs from its frozen payload digest.")
            if run[4]=="running":
                connection.execute("UPDATE horizon_projects.project_runs SET status='computed' WHERE run_id=%s AND status='running'",(project_run.run_id,))
            # Build and validate all documents before the first serving write.
            docs=[]
            for project in projects:
                pk,season_type,season_year,name,friendly,start,end=project
                hrow=next(item for item in health if item[0]==pk)
                dimensions=hrow[6]
                measures=connection.execute("""SELECT week_start,metric_key,value FROM horizon_projects.project_metrics
                    WHERE run_id=%s AND project_pk=%s ORDER BY week_start,metric_key""",(project_run.run_id,pk)).fetchall()
                weeks=sorted({row[0] for row in measures})
                series={key:[] for key in SERIES_LABELS}
                for week in weeks:
                    keyed={r[1]:r[2] for r in measures if r[0]==week}
                    for key in SERIES_LABELS: series[key].append(keyed.get(key))
                metrics_doc={"weeks":weeks,"series":series,"labels":{k:v[0] for k,v in SERIES_LABELS.items()},"units":{k:v[1] for k,v in SERIES_LABELS.items()}}
                ownership_week=hrow[2]
                own=dict(connection.execute("""SELECT metric_key,value FROM horizon_projects.project_metrics
                    WHERE run_id=%s AND project_pk=%s AND week_start=%s AND metric_key IN
                    ('bus_factor_50','top_owner_share','active_contributors','team_size_engineering','unresolved_identity_share')""",
                    (project_run.run_id,pk,ownership_week)).fetchall())
                ownership_doc={"busFactor50":_exact_count(own.get("bus_factor_50"),"busFactor50",nullable=True),"topOwnerShare":own.get("top_owner_share"),
                    "activeContributors":_exact_count(own.get("active_contributors"),"activeContributors",nullable=True),"teamSizeEngineering":_exact_count(
                        connection.execute("""SELECT count(*) FROM horizon_gt_features.project_members
                            WHERE project_pk=%s AND roles && ARRAY['engineer','tech_lead']::text[]""",(pk,)).fetchone()[0],
                        "teamSizeEngineering"),
                    "unresolvedIdentityShare":own.get("unresolved_identity_share")}
                flags=connection.execute("SELECT flag_key,severity,message,evidence FROM horizon_projects.project_risk_flags WHERE run_id=%s AND project_pk=%s ORDER BY flag_key",(project_run.run_id,pk)).fetchall()
                risk_docs=[{"key":r[0],"severity":r[1],"message":r[2],"evidence":_public_risk_evidence(r[0],dict(r[3]))} for r in flags]
                finding_rows=connection.execute("""SELECT finding_id,finding_type,severity,summary,task_ids,pr_refs,review_status
                    FROM horizon_projects.sow_findings WHERE run_id=%s AND project_pk=%s ORDER BY finding_id""",(project_run.run_id,pk)).fetchall()
                task_key_by_id={str(task_id):task_key for task_id,task_key in connection.execute("""SELECT task_id,task_key FROM horizon_projects.sow_tasks
                    WHERE task_id=ANY(%s)""",([task_id for r in finding_rows for task_id in (r[4] or [])],)).fetchall()} if finding_rows and any(r[4] for r in finding_rows) else {}
                finding_docs=[]
                for r in finding_rows:
                    refs=[]
                    for ref in r[5] or []:
                        if isinstance(ref,dict) and isinstance(ref.get("organization"),str) and isinstance(ref.get("repository"),str) and type(ref.get("number")) is int and ref["number"]>0:
                            refs.append({"repository":f"{ref['organization']}/{ref['repository']}","number":ref["number"]})
                    finding_docs.append({"findingId":str(r[0]),"type":r[1],"severity":r[2],"summary":r[3],
                        "taskKeys":sorted(task_key_by_id[str(t)] for t in (r[4] or []) if str(t) in task_key_by_id),"prRefs":refs,"reviewStatus":r[6]})
                ownership_json={"busFactor50":ownership_doc["busFactor50"],"topOwnerShare":ownership_doc["topOwnerShare"],"activeContributors":ownership_doc["activeContributors"],"teamSizeEngineering":ownership_doc["teamSizeEngineering"],"unresolvedIdentityShare":ownership_doc["unresolvedIdentityShare"]}
                detail_doc={"runId":project_run.run_id,"asOf":run[2],"projectPk":pk,"friendlyName":friendly,
                    "metrics":metrics_doc,"ownership":ownership_json,"health":{"rubricVersion":hrow[1],"reportingWeek":hrow[2],"score":hrow[3],"status":hrow[4],"coverage":hrow[5],"dimensions":dimensions},
                    "riskFlags":risk_docs,"findings":finding_docs,
                    "activity":payload["input"].get("project_activity",{}).get(pk)}
                detail=ProjectDetailDocument.model_validate(detail_doc).model_dump(mode="json",by_alias=True)
                member_rows=connection.execute("""SELECT authentik_user_pk,roles FROM horizon_gt_features.project_members
                    WHERE project_pk=%s ORDER BY authentik_user_pk""",(pk,)).fetchall()
                member_pks=[r[0] for r in member_rows]
                leadership=[r[0] for r in member_rows if {str(x).casefold() for x in (r[1] or [])}&{"project_lead","tech_lead"}]
                task_rows=connection.execute("""SELECT t.task_id,t.task_key,t.title,t.description,t.acceptance_criteria,t.milestone,t.due_date,
                    t.due_date_source,t.source_ref,s.timeline_status,s.completion,s.evidence_state,s.completed_at,s.owner_pks,
                    t.schedule_basis
                    FROM horizon_projects.sow_tasks t JOIN horizon_projects.sow_task_status s USING(task_id)
                    JOIN horizon_projects.sow_breakdowns b USING(breakdown_id) JOIN horizon_projects.sow_documents d USING(sow_id)
                    WHERE s.run_id=%s AND t.project_pk=%s AND d.is_current AND d.uploaded_at<=%s
                      AND b.sha256=d.sha256 AND b.prompt_version=horizon_projects.breakdown_prompt_version(d.season_type,d.season_year,%s) AND b.status='complete'
                    ORDER BY t.due_date NULLS LAST,t.sort_order,t.task_key""",(project_run.run_id,pk,run[2],SOW_BREAKDOWN_PROMPT_VERSION)).fetchall()
                owner_ids=sorted({owner for r in task_rows for owner in (r[13] or [])})
                owner_names={owner:(display or username) for owner,display,username in connection.execute("SELECT authentik_user_pk,display_name,username FROM horizon_gt_features.project_members WHERE project_pk=%s AND authentik_user_pk=ANY(%s)",(pk,owner_ids)).fetchall()} if owner_ids else {}
                if any(not owner_names.get(owner) for owner in owner_ids):
                    raise Failure(description="T5.8 task owner is not resolvable from the project roster.")
                task_docs=[]
                for t in task_rows:
                    matches=connection.execute("""SELECT m.organization,m.repository,m.pr_number,m.confidence,m.reason,p.title,p.html_url,p.merged,p.merged_at
                        FROM horizon_projects.sow_task_matches m JOIN horizon_gt_features.gitea_pull_requests p
                          ON p.organization=m.organization AND p.repository=m.repository AND p.number=m.pr_number
                        WHERE m.run_id=%s AND m.task_id=%s AND p.created_at<=%s ORDER BY m.organization,m.repository,m.pr_number""",
                        (project_run.run_id,t[0],run[2])).fetchall()
                    matched=[]
                    for m in matches:
                        url=m[6]; parts=urlsplit(url or "")
                        expected_path=f"/{m[0]}/{m[1]}/pulls/{m[2]}"
                        try: port=parts.port
                        except ValueError: port=None
                        if (parts.scheme not in {"http","https"} or not parts.hostname or parts.username or parts.password
                            or parts.query or parts.fragment or parts.path.rstrip("/")!=expected_path
                            or (":" in parts.netloc and port is None)):
                            raise Failure(description="T5.8 found an invalid source PR URL; publication was cancelled.")
                        matched.append({"repository":m[0]+"/"+m[1],"number":m[2],"title":m[5],"url":url,"merged":bool(m[7]),"mergedAt":m[8],"confidence":m[3],"reason":m[4]})
                    override=payload["input"].get("override_attributions",{}).get(str(t[0]))
                    task_docs.append({"taskId":str(t[0]),"taskKey":t[1],"title":t[2],"description":t[3],"acceptanceCriteria":t[4],"milestone":t[5],"dueDate":t[6],"dueDateSource":"recommended" if t[14]=="recommended_pace" else t[7],"sourceRef":t[8],"timelineStatus":t[9],"completion":t[10],"evidenceState":t[11],"completedAt":t[12],"owners":[{"userPk":owner,"name":owner_names.get(owner) or owner} for owner in sorted(set(t[13] or []))],"matchedPrs":matched,"override":{"completion":override["completion"],"reason":override["reason"],"setBy":None,"setAt":override["set_at"]} if override else None})
                sow=connection.execute("""SELECT sow_id,file_name,uploaded_at FROM horizon_projects.sow_documents
                    WHERE project_pk=%s AND season_type=%s AND season_year=%s AND is_current AND uploaded_at<=%s""",(pk,run[0],run[1],run[2])).fetchone()
                local_today=run[2].astimezone(NEW_YORK).date()
                progress=summarize_project_progress(
                    ({"due_date":t[6],"timeline_status":t[9],"completion":t[10]} for t in task_rows),
                    (r[1] for r in flags),local_today=local_today)
                total=progress["tasks_total"]; done=progress["tasks_done"]
                partial=progress["tasks_partial"]; overdue=progress["tasks_overdue"]
                summary_doc={"run_id":project_run.run_id,"season_type":run[0],"season_year":run[1],"as_of":run[2],"project_pk":pk,"friendly_name":friendly,"window_start":start,"window_end":work_window(season_type,season_year,start,end)[1],"has_sow":bool(sow),**progress,"member_pks":member_pks,"leadership_pks":leadership,"health_score":hrow[3],"health_status":hrow[4],"health_coverage":hrow[5],"rubric_version":hrow[1]}
                if (any(type(summary_doc[key]) is not int or summary_doc[key] < 0 for key in
                        ("tasks_total","tasks_due","tasks_done","tasks_partial","tasks_overdue"))
                    or summary_doc["tasks_done"]+summary_doc["tasks_partial"]>summary_doc["tasks_total"]
                    or not 0<=summary_doc["percent_complete"]<=1
                    or set(summary_doc["risk_counts"])!={"info","warning","critical"}
                    or any(type(v) is not int or v<0 for v in summary_doc["risk_counts"].values())
                    or len(member_pks)!=len(set(member_pks)) or not set(leadership)<=set(member_pks)):
                    raise Failure(description="T5.8 summary failed strict count, range, or roster validation.")
                summary=summary_doc
                timeline_doc={"runId":project_run.run_id,"asOf":run[2],"projectPk":pk,"sow":{"sowId":sow[0],"fileName":sow[1],"uploadedAt":sow[2]} if sow else None,"progress":{"total":total,"done":done,"partial":partial,"notStarted":total-done-partial,"overdue":overdue,"percentComplete":progress["percent_complete"]},"tasks":task_docs}
                timeline=ProjectTimelineDocument.model_validate(timeline_doc).model_dump(mode="json",by_alias=True)
                docs.append((summary,detail,timeline))
            # Reconcile exact roster and protect the immutable previous snapshot before writes.
            if len(docs)!=len(risk.project_pks): raise Failure(description="T5.8 read-model build did not cover the exact project roster.")
            for table in ("project_summaries","project_detail","project_sow_timeline"):
                connection.execute(f"DELETE FROM horizon_api.{table} WHERE run_id=%s",(project_run.run_id,))
            summary_sql="""INSERT INTO horizon_api.project_summaries
                    (run_id,season_type,season_year,as_of,project_pk,friendly_name,window_start,window_end,has_sow,tasks_total,tasks_due,tasks_done,tasks_partial,tasks_overdue,percent_complete,risk_counts,member_pks,leadership_pks,health_score,health_status,health_coverage,rubric_version)
                    VALUES(%(run_id)s,%(season_type)s,%(season_year)s,%(as_of)s,%(project_pk)s,%(friendly_name)s,%(window_start)s,%(window_end)s,%(has_sow)s,%(tasks_total)s,%(tasks_due)s,%(tasks_done)s,%(tasks_partial)s,%(tasks_overdue)s,%(percent_complete)s,%(risk_counts)s,%(member_pks)s,%(leadership_pks)s,%(health_score)s,%(health_status)s,%(health_coverage)s,%(rubric_version)s)"""
            for offset in range(0,len(docs),500):
                batch=docs[offset:offset+500]
                summary_rows=[{**summary,"risk_counts":Jsonb(summary["risk_counts"])} for summary,_,_ in batch]
                detail_rows=[(project_run.run_id,summary["project_pk"],Jsonb(detail)) for summary,detail,_ in batch]
                timeline_rows=[(project_run.run_id,summary["project_pk"],Jsonb(timeline)) for summary,_,timeline in batch]
                connection.cursor().executemany(summary_sql,summary_rows)
                connection.cursor().executemany("INSERT INTO horizon_api.project_detail(run_id,project_pk,document) VALUES(%s,%s,%s)",detail_rows)
                connection.cursor().executemany("INSERT INTO horizon_api.project_sow_timeline(run_id,project_pk,document) VALUES(%s,%s,%s)",timeline_rows)
            # Week-over-week changes (stored before publication) become public with this snapshot.
            connection.execute("DELETE FROM horizon_api.project_weekly_changes WHERE run_id=%s",(project_run.run_id,))
            connection.execute("""INSERT INTO horizon_api.project_weekly_changes
                (run_id,project_pk,change_key,category,direction,week_start,baseline_run_id,previous_value,
                 current_value,delta,notable,priority,message,evidence)
                SELECT run_id,project_pk,change_key,category,direction,week_start,baseline_run_id,previous_value,
                       current_value,delta,notable,priority,message,evidence
                FROM horizon_projects.project_weekly_changes WHERE run_id=%s AND project_pk=ANY(%s)""",
                (project_run.run_id,list(risk.project_pks)))
            persisted_publication=connection.execute("""SELECT
                (SELECT jsonb_agg(to_jsonb(s) ORDER BY s.project_pk) FROM horizon_api.project_summaries s WHERE s.run_id=%s),
                (SELECT jsonb_agg(jsonb_build_array(d.project_pk,d.document) ORDER BY d.project_pk) FROM horizon_api.project_detail d WHERE d.run_id=%s),
                (SELECT jsonb_agg(jsonb_build_array(t.project_pk,t.document) ORDER BY t.project_pk) FROM horizon_api.project_sow_timeline t WHERE t.run_id=%s)""",
                (project_run.run_id,project_run.run_id,project_run.run_id)).fetchone()
            payload["outputs"]["publication_rows_sha256"]=canonical_sha256(list(persisted_publication))
            connection.execute("UPDATE horizon_projects.project_runs SET analysis_payload=%s WHERE run_id=%s",
                (Jsonb(json.loads(canonical_json(payload))),project_run.run_id))
            published_at=datetime.now(timezone.utc)
            connection.execute("""INSERT INTO horizon_api.publication_runs(domain,run_id,season_type,season_year,as_of,published_at)
                VALUES('projects',%s,%s,%s,%s,%s) ON CONFLICT(domain,run_id) DO NOTHING""",(project_run.run_id,run[0],run[1],run[2],published_at))
            prior_run=run[5] if current_id!=project_run.run_id else None
            connection.execute("""INSERT INTO horizon_api.publications(domain,season_type,season_year,run_id,as_of,published_at,previous_run_id)
                VALUES('projects',%s,%s,%s,%s,%s,%s) ON CONFLICT(domain,season_type,season_year) DO UPDATE SET
                run_id=EXCLUDED.run_id,as_of=EXCLUDED.as_of,published_at=EXCLUDED.published_at,previous_run_id=EXCLUDED.previous_run_id""",
                (run[0],run[1],project_run.run_id,run[2],published_at,prior_run))
            connection.execute("UPDATE horizon_projects.project_runs SET status='published',published_at=%s,failure_reason=NULL WHERE run_id=%s",(published_at,project_run.run_id))
    except Exception as exc:
        # The serving transaction has rolled back; retain the predecessor and only update mutable failure state.
        with postgres.connect() as connection:
            connection.execute("UPDATE horizon_projects.project_runs SET status='failed',failure_reason=%s WHERE run_id=%s AND status IN ('running','computed')",
                (f"T5.8 publication failed: {type(exc).__name__}",project_run.run_id))
        if isinstance(exc,Failure): raise
        raise Failure(description=f"T5.8 atomic publication failed: {type(exc).__name__}.") from exc
    context.add_output_metadata({"project_run_id":MetadataValue.text(project_run.run_id),"published_at":MetadataValue.text(published_at.isoformat()),"projects":MetadataValue.int(len(docs)),"read_models":MetadataValue.text("summary/detail/timeline; atomic")})
    return {"run_id":project_run.run_id,"published_at":published_at.isoformat(),"projects":len(docs),"replay":False}


@asset_check(asset=publish_projects,name="project_publication_integrity",
             additional_ins={"project_run":AssetIn(["horizon_projects","project_run"])})
def project_publication_integrity(context:AssetCheckExecutionContext,publish_projects:dict,
                                  project_run:ProjectRun,postgres:PostgresResource)->AssetCheckResult:
    del context,publish_projects
    try:
        with postgres.connect() as connection:
            run=connection.execute("SELECT season_type,season_year,as_of,status,published_at,analysis_payload FROM horizon_projects.project_runs WHERE run_id=%s",(project_run.run_id,)).fetchone()
            ledger=connection.execute("SELECT season_type,season_year,as_of,published_at FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(project_run.run_id,)).fetchone()
            counts=connection.execute("""SELECT
                (SELECT count(*) FROM horizon_api.project_summaries WHERE run_id=%s),
                (SELECT count(*) FROM horizon_api.project_detail WHERE run_id=%s),
                (SELECT count(*) FROM horizon_api.project_sow_timeline WHERE run_id=%s)""",
                (project_run.run_id,project_run.run_id,project_run.run_id)).fetchone()
            details=connection.execute("SELECT project_pk,document FROM horizon_api.project_detail WHERE run_id=%s ORDER BY project_pk",(project_run.run_id,)).fetchall()
            timelines=connection.execute("SELECT project_pk,document FROM horizon_api.project_sow_timeline WHERE run_id=%s ORDER BY project_pk",(project_run.run_id,)).fetchall()
            if run is not None and isinstance(run[5],dict):
                frozen_projects=run[5].get("input",{}).get("projects",[])
                validate_metric_coverage(connection,project_run,[(row[0],row[1]) for row in frozen_projects])
        problems=[]
        if run is None or run[:4]!=(project_run.season_type,project_run.season_year,project_run.as_of,"published"):
            problems.append("project-run state/scope is not published")
        payload=run[5] if run is not None else None
        expected_pks=payload.get("input",{}).get("project_pks") if isinstance(payload,dict) else None
        if (not isinstance(expected_pks,list) or any(not isinstance(pk,str) for pk in expected_pks)
            or len(expected_pks)!=len(set(expected_pks))):
            problems.append("frozen project roster is missing or invalid")
        if ledger is None or ledger[:3]!=(project_run.season_type,project_run.season_year,project_run.as_of) or run is None or ledger[3]!=run[4]:
            problems.append("immutable publication ledger does not reconcile")
        if expected_pks is not None and counts!=(len(expected_pks),)*3:
            problems.append("public row counts do not match the frozen season roster")
        if expected_pks is not None and ([row[0] for row in details]!=expected_pks
            or [row[0] for row in timelines]!=expected_pks):
            problems.append("public detail/timeline keys do not match the frozen season roster")
        try:
            for pk,document in details:
                parsed=ProjectDetailDocument.model_validate(document)
                if parsed.run_id!=project_run.run_id or parsed.project_pk!=pk or parsed.as_of!=project_run.as_of:
                    problems.append(f"detail scope mismatch for {pk}")
            for pk,document in timelines:
                parsed=ProjectTimelineDocument.model_validate(document)
                if parsed.run_id!=project_run.run_id or parsed.project_pk!=pk or parsed.as_of!=project_run.as_of:
                    problems.append(f"timeline scope mismatch for {pk}")
        except Exception:
            problems.append("a serving document failed strict read-model validation")
        return AssetCheckResult(passed=not problems,description="Project serving rows, documents, and immutable ledger reconcile." if not problems else "; ".join(problems[:5]),metadata={"project_run_id":MetadataValue.text(project_run.run_id),"summary_rows":MetadataValue.int(counts[0]),"detail_rows":MetadataValue.int(counts[1]),"timeline_rows":MetadataValue.int(counts[2])})
    except Exception as exc:
        return AssetCheckResult(passed=False,description=f"T5.8 publication integrity failed: {type(exc).__name__}.")
