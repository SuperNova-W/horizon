"""T4.4 SQL acceptance against the explicit future T5.8 manifest boundary.

The project summary/timeline rows in this test are contract fixtures, not a
publisher. All metric numbers come from actual-schema private T5.3/T5.4 tables.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from dagster import AssetKey, DagsterInstance, Definitions, SourceAsset, materialize
from psycopg.types.json import Jsonb

from pipeline.assets.ranking_delivery import delivery_metric_integrity, delivery_metrics
from pipeline.projects.read_models import ProjectTimelineDocument
from pipeline.ranking.rubric import load_rubric
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.getenv("HORIZON_TEST_DATABASE_URL"), reason="requires registered local Postgres")
AS_OF = datetime(2099, 11, 8, 18, tzinfo=timezone.utc)


def _job_result(url: str, dagster_id: str, *, persistent: bool = False, check_only: bool = False):
    sources = [SourceAsset(AssetKey(["horizon_ranking", "ranked_members"])),
        SourceAsset(AssetKey(["horizon_projects", "sow_task_status"]))]
    resources = {"postgres":PostgresResource(database_url=url)}
    defs = Definitions(assets=[*sources,delivery_metrics],asset_checks=[delivery_metric_integrity],resources=resources)
    instance=DagsterInstance.get() if persistent else DagsterInstance.ephemeral()
    if persistent:
        print(f"T44 persistent Dagster run: {dagster_id}")
    selected=["horizon_ranking__delivery_metrics_delivery_metric_integrity"] if check_only else [
        "horizon_ranking__delivery_metrics","horizon_ranking__delivery_metrics_delivery_metric_integrity"]
    return defs.resolve_implicit_global_asset_job_def().execute_in_process(
        op_selection=selected,
        resources=resources,instance=instance,run_id=dagster_id,raise_on_error=False)


def _timeline(project_run_id, project_pk, as_of, sow_id, tasks):
    task_documents=[]
    done=sum(task["completion"]=="done" for task in tasks)
    partial=sum(task["completion"]=="partial" for task in tasks)
    not_started=len(tasks)-done-partial
    for task in tasks:
        completion=task["completion"]
        matched=[] if not task.get("pr_number") else [{
            "repository":"repo","number":task["pr_number"],"title":"fixture delivery","url":f"https://gitea.example/org/repo/pulls/{task['pr_number']}",
            "merged":True,"mergedAt":task["completed_at"].isoformat(),"confidence":"high","reason":"matched fixture"}]
        task_documents.append({
            "taskId":task["task_id"],"taskKey":task["task_key"],"title":task["task_key"],"description":None,
            "acceptanceCriteria":"Fixture criterion","milestone":None,"dueDate":task["due_date"].isoformat() if task["due_date"] else None,
            "dueDateSource":"stated" if task["due_date"] else "none","sourceRef":"Section fixture",
            "timelineStatus":{"done":"done","partial":"in_progress","not_done":"not_started"}[completion],
            "completion":completion,"evidenceState":"supported" if completion=="done" else "none",
            "completedAt":task["completed_at"].isoformat() if task["completed_at"] else None,
            "owners":[{"userPk":pk,"name":pk} for pk in task["owner_pks"]],"matchedPrs":matched,"override":None})
    model=ProjectTimelineDocument.model_validate({
        "runId":project_run_id,"asOf":as_of.isoformat(),"projectPk":project_pk,
        "sow":{"sowId":sow_id,"fileName":"historical.pdf","uploadedAt":(as_of-timedelta(days=20)).isoformat()},
        "progress":{"total":len(tasks),"done":done,"partial":partial,"notStarted":not_started,"overdue":0,
                    "percentComplete":done/len(tasks) if tasks else 0},"tasks":task_documents})
    return model.model_dump(mode="json",by_alias=True)


def _seed(url: str, *, scenario: str="healthy"):
    postgres=PostgresResource(database_url=url)
    postgres.ensure_schema()
    dagster_id=str(uuid4()); project_pk=f"t44-project-{uuid4()}"; project_run_id=f"t44-project-run-{uuid4()}"
    with psycopg.connect(url) as db:
        fixture=(Path(__file__).parent/"fixtures"/"t44_project_publication_contract.sql").read_text()
        db.execute(fixture)
        rubric=load_rubric("v1")
        db.execute("""INSERT INTO horizon_ranking.rubric_versions(rubric_version,definition,definition_sha256)
            VALUES (%s,%s,%s) ON CONFLICT (rubric_version) DO NOTHING""",(rubric.version,Jsonb(rubric.definition),rubric.sha256))
        run_as_of=AS_OF
        project_as_of=AS_OF+timedelta(days=1) if scenario=="future_project" else AS_OF
        project_season="SPRING" if scenario=="wrong_season" else "FALL"
        ranking_id=db.execute("""INSERT INTO horizon_ranking.ranking_runs
            (dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,source_runs,
             selection_evidence,status,snapshot_complete,project_run_id)
            VALUES (%s,'FALL',2099,%s,%s,'fixture-v1','{}','{}','running',true,%s) RETURNING ranking_run_id::text""",
            (dagster_id,run_as_of,rubric.version,project_run_id)).fetchone()[0]
        db.execute("""INSERT INTO horizon_projects.project_runs(run_id,season_type,season_year,as_of,status)
            VALUES (%s,%s,2099,%s,'published')""",(project_run_id,project_season,project_as_of))
        if scenario!="missing_ledger":
            ledger_season="SPRING" if scenario=="wrong_ledger_season" else project_season
            ledger_as_of=project_as_of+timedelta(days=1) if scenario=="wrong_ledger_asof" else project_as_of
            db.execute("""INSERT INTO horizon_api.publication_runs(domain,run_id,season_type,season_year,as_of,published_at)
                VALUES ('projects',%s,%s,2099,%s,%s)""",(project_run_id,ledger_season,ledger_as_of,project_as_of+timedelta(hours=1)))
        for user,role in (("A","engineer"),("TL","tech_lead"),("B","engineer")):
            group="club:tech_lead" if role=="tech_lead" else f"project:{project_pk}:engineer"
            db.execute("""INSERT INTO horizon_ranking.ranked_members
                (ranking_run_id,authentik_user_pk,project_pk,role,display_name,project_name,comparison_group,
                 tenure_semesters,window_start,window_end)
                VALUES (%s,%s,%s,%s,%s,%s,%s,1,'2099-08-31','2099-12-11')""",
                (ranking_id,user,project_pk,role,user,project_pk,group))
        old_sow=f"t44-old-sow-{uuid4()}"; old_breakdown=str(uuid4())
        db.execute("""INSERT INTO horizon_projects.sow_documents
            (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,uploaded_at,retrieved_at,is_current)
            VALUES (%s,%s,'FALL',2099,'old.pdf','application/pdf',%s,'uploader',%s,%s,false)""",
            (old_sow,project_pk,"a"*64,AS_OF-timedelta(days=20),AS_OF-timedelta(days=1)))
        db.execute("""INSERT INTO horizon_projects.sow_breakdowns(breakdown_id,sow_id,sha256,model,prompt_version,raw_output,status)
            VALUES (%s,%s,%s,'fixture-model','fixture-v1','{}','complete')""",(old_breakdown,old_sow,"a"*64))
        raw_tasks=[
            {"task_key":"T1","due_date":date(2099,10,1),"completion":"done","value":1.0,"owners":["A"],"completed_at":datetime(2099,9,28,12,tzinfo=timezone.utc),"prs":[101]},
            {"task_key":"T2","due_date":date(2099,10,15),"completion":"done","value":1.0,"owners":["A","B"],"completed_at":datetime(2099,10,20,12,tzinfo=timezone.utc),"prs":[102]},
            {"task_key":"T3","due_date":date(2099,11,1),"completion":"partial","value":.5,"owners":["B"],"completed_at":None,"prs":[]},
            {"task_key":"T4","due_date":date(2099,11,5),"completion":"not_done","value":0.0,"owners":[],"completed_at":None,"prs":[]},
        ]
        if scenario in {"empty_sow","no_sow"}: raw_tasks=[]
        task_records=[]
        for raw in raw_tasks:
            task_id=str(uuid4())
            db.execute("""INSERT INTO horizon_projects.sow_tasks(task_id,breakdown_id,project_pk,task_key,title,description,
                acceptance_criteria,deliverable_type,due_date,due_date_source,source_ref,sort_order)
                VALUES (%s,%s,%s,%s,%s,'fixture','criterion','documentation',%s,'stated','fixture',1)""",
                (task_id,old_breakdown,project_pk,raw["task_key"],raw["task_key"],raw["due_date"]))
            record={"task_id":task_id,"task_key":raw["task_key"],"due_date":raw["due_date"],
                "completion":raw["completion"],"completion_value":raw["value"],"owner_pks":raw["owners"],
                "completed_at":raw["completed_at"],"pr_numbers":raw["prs"]}
            task_records.append(record)
            timeline_status={"done":"done","partial":"in_progress","not_done":"not_started"}[raw["completion"]]
            db.execute("""INSERT INTO horizon_projects.sow_task_status
                (run_id,task_id,as_of,completion,completion_value,timeline_status,evidence_state,completed_at,owner_pks,rationale)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'fixture evidence')""",
                (project_run_id,task_id,project_as_of,raw["completion"],raw["value"],timeline_status,
                 "supported" if raw["completion"]=="done" else "none",raw["completed_at"],raw["owners"]))
            for pr_number in raw["prs"]:
                db.execute("""INSERT INTO horizon_projects.sow_task_matches(run_id,task_id,organization,repository,pr_number,confidence,reason)
                    VALUES (%s,%s,'org','repo',%s,'high','fixture')""",(project_run_id,task_id,pr_number))
        if scenario=="wrong_status_asof" and task_records:
            db.execute("UPDATE horizon_projects.sow_task_status SET as_of=%s WHERE run_id=%s AND task_id=%s",
                (project_as_of+timedelta(seconds=1),project_run_id,task_records[0]["task_id"]))
        if scenario=="healthy":
            # Current SOW replacement reuses T1's task_key; the pinned historical
            # manifest must continue to resolve the old task UUID and values.
            replacement_sow=f"t44-replacement-sow-{uuid4()}"; replacement_breakdown=str(uuid4())
            db.execute("""INSERT INTO horizon_projects.sow_documents
                (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,uploaded_at,retrieved_at,is_current)
                VALUES (%s,%s,'FALL',2099,'replacement.pdf','application/pdf',%s,'uploader',%s,%s,true)""",
                (replacement_sow,project_pk,"c"*64,AS_OF-timedelta(days=3),AS_OF-timedelta(days=1)))
            db.execute("""INSERT INTO horizon_projects.sow_breakdowns(breakdown_id,sow_id,sha256,model,prompt_version,raw_output,status)
                VALUES (%s,%s,%s,'fixture-model','fixture-v1','{}','complete')""",(replacement_breakdown,replacement_sow,"c"*64))
            db.execute("""INSERT INTO horizon_projects.sow_tasks(breakdown_id,project_pk,task_key,title,description,
                acceptance_criteria,deliverable_type,due_date,due_date_source,source_ref,sort_order)
                VALUES (%s,%s,'T1','Replacement T1','fixture','criterion','documentation','2099-10-01','stated','fixture',1)""",
                (replacement_breakdown,project_pk))
        if scenario in {"empty_sow","no_sow"}:
            has_sow=scenario!="no_sow"
            db.execute("""INSERT INTO horizon_api.project_summaries
                (run_id,as_of,season_type,season_year,project_pk,friendly_name,window_start,window_end,has_sow,
                 tasks_total,tasks_due,tasks_done,tasks_partial,tasks_overdue,percent_complete,risk_counts,member_pks,
                 leadership_pks,health_score,health_status,health_coverage,rubric_version)
                VALUES (%s,%s,'FALL',2099,%s,'Fixture project','2099-08-31','2099-12-11',%s,
                        0,0,0,0,0,0,'{}'::jsonb,ARRAY[]::text[],ARRAY[]::text[],NULL,'insufficient_data',0,'project-health-v1')""",
                (project_run_id,project_as_of,project_pk,has_sow))
            if has_sow:
                doc=_timeline(project_run_id,project_pk,project_as_of,old_sow,[])
                db.execute("INSERT INTO horizon_api.project_sow_timeline(run_id,project_pk,document) VALUES (%s,%s,%s)",
                    (project_run_id,project_pk,Jsonb(doc)))
        else:
            db.execute("""INSERT INTO horizon_api.project_summaries
                (run_id,as_of,season_type,season_year,project_pk,friendly_name,window_start,window_end,has_sow,
                 tasks_total,tasks_due,tasks_done,tasks_partial,tasks_overdue,percent_complete,risk_counts,member_pks,
                 leadership_pks,health_score,health_status,health_coverage,rubric_version)
                VALUES (%s,%s,'FALL',2099,%s,'Fixture project','2099-08-31','2099-12-11',true,
                        0,0,0,0,0,0,'{}'::jsonb,ARRAY[]::text[],ARRAY[]::text[],NULL,'insufficient_data',0,'project-health-v1')""",
                (project_run_id,project_as_of,project_pk))
            doc_tasks=task_records
            if scenario=="cross_sow":
                new_sow=f"t44-new-sow-{uuid4()}"; new_breakdown=str(uuid4())
                db.execute("""INSERT INTO horizon_projects.sow_documents
                    (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,uploaded_at,retrieved_at,is_current)
                    VALUES (%s,%s,'FALL',2099,'new.pdf','application/pdf',%s,'uploader',%s,%s,true)""",
                    (new_sow,project_pk,"b"*64,AS_OF-timedelta(days=5),AS_OF-timedelta(days=1)))
                db.execute("""INSERT INTO horizon_projects.sow_breakdowns(breakdown_id,sow_id,sha256,model,prompt_version,raw_output,status)
                    VALUES (%s,%s,%s,'fixture-model','fixture-v1','{}','complete')""",(new_breakdown,new_sow,"b"*64))
                extra_id=str(uuid4())
                db.execute("""INSERT INTO horizon_projects.sow_tasks(task_id,breakdown_id,project_pk,task_key,title,description,
                    acceptance_criteria,deliverable_type,due_date,due_date_source,source_ref,sort_order)
                    VALUES (%s,%s,%s,'T-new','T-new','fixture','criterion','documentation','2099-10-01','stated','fixture',1)""",
                    (extra_id,new_breakdown,project_pk))
                doc_tasks=task_records[:1]+[{"task_id":extra_id,"task_key":"T-new","due_date":date(2099,10,1),
                    "completion":"not_done","completed_at":None,"owner_pks":[],"pr_numbers":[]}]
                # The private selected set is also cross-SOW; fail before computing or writing.
                db.execute("""INSERT INTO horizon_projects.sow_task_status
                    (run_id,task_id,as_of,completion,completion_value,timeline_status,evidence_state,completed_at,owner_pks,rationale)
                    VALUES (%s,%s,%s,'not_done',0,'not_started','none',NULL,'{}','fixture')""",
                    (project_run_id,extra_id,project_as_of))
            if scenario=="extra_status":
                extra_id=str(uuid4())
                db.execute("""INSERT INTO horizon_projects.sow_tasks(task_id,breakdown_id,project_pk,task_key,title,description,
                    acceptance_criteria,deliverable_type,due_date,due_date_source,source_ref,sort_order)
                    VALUES (%s,%s,%s,'EXTRA','EXTRA','fixture','criterion','documentation','2099-10-01','stated','fixture',9)""",
                    (extra_id,old_breakdown,project_pk))
                db.execute("""INSERT INTO horizon_projects.sow_task_status
                    (run_id,task_id,as_of,completion,completion_value,timeline_status,evidence_state,completed_at,owner_pks,rationale)
                    VALUES (%s,%s,%s,'not_done',0,'not_started','none',NULL,'{}','fixture')""",
                    (project_run_id,extra_id,project_as_of))
            timeline_sow=f"unknown-sow-{uuid4()}" if scenario=="wrong_sow_manifest" else old_sow
            timeline_as_of=project_as_of+timedelta(seconds=1) if scenario=="wrong_timeline_asof" else project_as_of
            doc=_timeline(project_run_id,project_pk,timeline_as_of,timeline_sow,doc_tasks)
            if scenario!="missing_timeline":
                db.execute("INSERT INTO horizon_api.project_sow_timeline(run_id,project_pk,document) VALUES (%s,%s,%s)",
                    (project_run_id,project_pk,Jsonb(doc)))
        if scenario=="missing_status":
            db.execute("DELETE FROM horizon_projects.sow_task_status WHERE run_id=%s AND task_id=%s",(project_run_id,task_records[-1]["task_id"]))
        elif scenario=="all_status_deleted":
            db.execute("DELETE FROM horizon_projects.sow_task_status WHERE run_id=%s",(project_run_id,))
        elif scenario=="missing_summary":
            db.execute("DELETE FROM horizon_api.project_summaries WHERE run_id=%s AND project_pk=%s",(project_run_id,project_pk))
        if scenario not in {"healthy","empty_sow","no_sow"}:
            db.execute("""INSERT INTO horizon_ranking.metric_values
                (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
                VALUES (%s,'A',%s,'delivery','verified_completion',.123,NULL,'{}')""",(ranking_id,project_pk))
        return {"dagster_id":dagster_id,"ranking_id":ranking_id,"project_run_id":project_run_id,
                "project_pk":project_pk,"task_records":task_records,"scenario":scenario}


def _cleanup(url: str, fixture: dict):
    with psycopg.connect(url) as db:
        run=fixture["project_run_id"]; ranking=fixture["ranking_id"]
        db.execute("DELETE FROM horizon_ranking.metric_values WHERE ranking_run_id=%s",(ranking,))
        db.execute("DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",(ranking,))
        db.execute("DELETE FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s",(ranking,))
        db.execute("DELETE FROM horizon_api.project_sow_timeline WHERE run_id=%s",(run,))
        db.execute("DELETE FROM horizon_api.project_summaries WHERE run_id=%s",(run,))
        db.execute("DELETE FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(run,))
        db.execute("DELETE FROM horizon_projects.sow_task_status WHERE run_id=%s",(run,))
        db.execute("DELETE FROM horizon_projects.sow_task_matches WHERE run_id=%s",(run,))
        task_ids=[row[0] for row in db.execute("SELECT task_id FROM horizon_projects.sow_tasks WHERE project_pk=%s",(fixture["project_pk"],)).fetchall()]
        if task_ids:
            db.execute("DELETE FROM horizon_projects.sow_tasks WHERE task_id=ANY(%s::uuid[])",(task_ids,))
        db.execute("DELETE FROM horizon_projects.sow_breakdowns WHERE sow_id IN (SELECT sow_id FROM horizon_projects.sow_documents WHERE project_pk=%s)",(fixture["project_pk"],))
        db.execute("DELETE FROM horizon_projects.sow_documents WHERE project_pk=%s",(fixture["project_pk"],))
        db.execute("DELETE FROM horizon_projects.project_runs WHERE run_id=%s",(run,))


def _check_passed(result):
    evaluations=[event.asset_check_evaluation_data for event in result.all_events
                 if event.event_type_value=="ASSET_CHECK_EVALUATION"]
    assert len(evaluations)==1
    return evaluations[0].passed


@pytest.mark.parametrize("scenario, succeeds", [
    ("healthy",True),("missing_ledger",False),("wrong_ledger_season",False),("wrong_ledger_asof",False),
    ("wrong_season",False),("future_project",False),("missing_status",False),
    ("wrong_status_asof",False),("all_status_deleted",False),("extra_status",False),
    ("cross_sow",False),("missing_summary",False),
    ("missing_timeline",False),("wrong_timeline_asof",False),("wrong_sow_manifest",False),
    ("empty_sow",True),("no_sow",True),
])
def test_frozen_manifest_boundary_and_exact_private_status_set(scenario, succeeds):
    url=os.environ["HORIZON_TEST_DATABASE_URL"]
    fixture=_seed(url,scenario=scenario)
    persistent=scenario=="healthy" and bool(os.getenv("T44_PERSISTENT_DAGSTER"))
    try:
        if persistent:
            print(f"T44 fixture project run: {fixture['project_run_id']}; ranking snapshot: {fixture['ranking_id']}")
        result=_job_result(url,fixture["dagster_id"],persistent=persistent)
        assert result.success is succeeds
        with psycopg.connect(url) as db:
            rows=db.execute("""SELECT authentik_user_pk,metric_key,raw_value,missing_reason,evidence
                FROM horizon_ranking.metric_values WHERE ranking_run_id=%s""",(fixture["ranking_id"],)).fetchall()
            if scenario=="healthy":
                values={(user,key):(raw,reason) for user,key,raw,reason,_ in rows}
                assert values[("A","verified_completion")] == (1.0,None)
                assert values[("A","on_time_rate")] == (.5,None)
                assert values[("B","verified_completion")] == (.75,None)
                assert values[("B","on_time_rate")] == (0.0,None)
                assert values[("TL","team_verified_completion")] == (.625,None)
                assert values[("TL","team_on_time_rate")] == (.5,None)
                evidence=next(e for user,key,_raw,_reason,e in rows if user=="A" and key=="verified_completion")
                assert evidence["task_keys"]==["T1","T2"]
                assert evidence["statuses"]==["done","done"]
                assert evidence["matched_pr_numbers"]==[101,102]
                db.execute("UPDATE horizon_ranking.ranking_runs SET status='scored' WHERE ranking_run_id=%s",
                    (fixture["ranking_id"],))
                db.execute("""UPDATE horizon_projects.sow_task_status SET completion='not_done',completion_value=0,
                    timeline_status='not_started',completed_at=NULL WHERE run_id=%s AND task_id=%s""",
                    (fixture["project_run_id"],fixture["task_records"][0]["task_id"]))
            elif scenario in {"empty_sow","no_sow"}:
                values={(user,key):(raw,reason) for user,key,raw,reason,_ in rows}
                reason="no_sow" if scenario=="no_sow" else "no_owned_tasks"
                assert values[("A","verified_completion")] == (None,reason)
                if scenario=="empty_sow":
                    assert values[("TL","team_verified_completion")] == (None,"no_due_tasks")
                    assert values[("TL","team_on_time_rate")] == (None,"no_done_tasks")
            else:
                assert len(rows)==1 and rows[0][2]==.123 # malformed proof fails before key replacement
        if scenario=="healthy":
            # Terminal replay must ignore the now-mutated private T5.4 status.
            assert _job_result(url,fixture["dagster_id"]).success
            with psycopg.connect(url) as db:
                assert db.execute("""SELECT raw_value FROM horizon_ranking.metric_values
                    WHERE ranking_run_id=%s AND authentik_user_pk='A' AND metric_key='verified_completion'""",
                    (fixture["ranking_id"],)).fetchone()[0]==1.0
    finally:
        if not persistent:
            _cleanup(url,fixture)


@pytest.mark.parametrize("value,reason", [
    (float("nan"),None),(float("inf"),None),(-.01,None),(1.01,None),(.5,"no_sow"),(None,"invented_reason")])
def test_persisted_integrity_check_rejects_corrupt_metric_values_and_reasons(value,reason):
    url=os.environ["HORIZON_TEST_DATABASE_URL"]
    fixture=_seed(url,scenario="healthy")
    try:
        assert _job_result(url,fixture["dagster_id"]).success
        with psycopg.connect(url) as db:
            db.execute("""UPDATE horizon_ranking.metric_values SET raw_value=%s,missing_reason=%s
                WHERE ranking_run_id=%s AND authentik_user_pk='A' AND metric_key='verified_completion'""",
                (value,reason,fixture["ranking_id"]))
        checked=_job_result(url,fixture["dagster_id"],check_only=True)
        assert not _check_passed(checked)
    finally:
        _cleanup(url,fixture)


def test_actual_t53_t54_assets_feed_t44_at_future_t58_manifest_boundary():
    """Real T5.3/T5.4 calculations feed T4.4; only publication is fixture-bound."""
    from test_t54_sow_matching_db import ASSETS as T54_ASSETS, _Claude, _Portal, _Messages, _pdf, _seed as seed_t54

    url=os.environ["HORIZON_TEST_DATABASE_URL"]
    postgres=PostgresResource(database_url=url)
    postgres.ensure_schema()
    project_pk=f"t44-real-t54-{uuid4()}"; repo=f"repo-{uuid4().hex[:8]}"; pr_number=83
    project_as_of=datetime(2026,11,14,17,tzinfo=timezone.utc)
    org,source_run=seed_t54(url,project_pk,repo,pr_number,project_as_of)
    content=_pdf("Section API: deliver dashboard @alex.")
    sow_id=f"sow-{uuid4()}"
    source_document={"sow_id":sow_id,"project_pk":project_pk,"season_type":"FALL","season_year":2026,
        "file_name":"actual-t53.pdf","content_type":"application/pdf","sha256":__import__("hashlib").sha256(content).hexdigest(),
        "size_bytes":len(content),"uploaded_by":"fixture-uploader","uploaded_at":project_as_of,
        "download_url":"https://download.fixture.invalid/actual-t53"}
    portal=_Portal(source_document,content)
    claude=_Claude(pr_number,repo)
    project_config={"ops":{
        "horizon_projects__sow_documents":{"config":{"season_type":"FALL","season_year":2026}},
        "horizon_projects__project_run":{"config":{"season_type":"FALL","season_year":2026,"as_of":project_as_of.isoformat()}}}}
    with DagsterInstance.ephemeral() as instance:
        project_result=materialize(T54_ASSETS,resources={"postgres":postgres,"peopleportal":portal,"breakdown_client":claude},
            run_config=project_config,instance=instance,raise_on_error=False)
    assert project_result.success,project_result.all_events
    project_run_id=project_result.run_id
    ranking_as_of=datetime(2026,11,21,18,tzinfo=timezone.utc)
    ranking_dagster_id=str(uuid4())
    with psycopg.connect(url) as db:
        project_run=db.execute("SELECT season_type,season_year,as_of FROM horizon_projects.project_runs WHERE run_id=%s",
            (project_run_id,)).fetchone()
        assert project_run==("FALL",2026,project_as_of)
        sow=db.execute("""SELECT d.sow_id,d.file_name,d.uploaded_at,d.project_pk FROM horizon_projects.sow_documents d
            WHERE d.project_pk=%s AND d.is_current""",(project_pk,)).fetchone()
        assert sow and sow[0]==sow_id
        source_tasks=db.execute("""SELECT t.task_id::text,t.task_key,t.due_date,s.completion,s.completion_value,
                s.completed_at,s.owner_pks
            FROM horizon_projects.sow_tasks t JOIN horizon_projects.sow_task_status s USING(task_id)
            WHERE t.project_pk=%s AND s.run_id=%s ORDER BY t.task_key""",(project_pk,project_run_id)).fetchall()
        assert [row[1] for row in source_tasks]==["API-1","DOC-2"]
        task_records=[]
        for task_id,task_key,due,completion,value,completed,owners in source_tasks:
            prs=[row[0] for row in db.execute("SELECT pr_number FROM horizon_projects.sow_task_matches WHERE run_id=%s AND task_id=%s::uuid ORDER BY pr_number",
                (project_run_id,task_id)).fetchall()]
            task_records.append({"task_id":task_id,"task_key":task_key,"due_date":due,"completion":completion,
                "completion_value":value,"completed_at":completed,"owner_pks":list(owners),"pr_numbers":prs})
        # Explicit future T5.8 boundary: publication metadata/summary/timeline
        # fixtures select the actual T5.3 task IDs but do no metric arithmetic.
        fixture=(Path(__file__).parent/"fixtures"/"t44_project_publication_contract.sql").read_text()
        db.execute(fixture)
        db.execute("UPDATE horizon_projects.project_runs SET status='published',published_at=%s WHERE run_id=%s",
            (project_as_of+timedelta(hours=1),project_run_id))
        db.execute("""INSERT INTO horizon_api.publication_runs(domain,run_id,season_type,season_year,as_of,published_at)
            VALUES ('projects',%s,'FALL',2026,%s,%s)""",(project_run_id,project_as_of,project_as_of+timedelta(hours=1)))
        window_end=db.execute("SELECT window_end FROM horizon_gt_features.projects WHERE project_pk=%s",(project_pk,)).fetchone()[0]
        db.execute("""INSERT INTO horizon_api.project_summaries
            (run_id,as_of,season_type,season_year,project_pk,friendly_name,window_start,window_end,has_sow,
             tasks_total,tasks_due,tasks_done,tasks_partial,tasks_overdue,percent_complete,risk_counts,member_pks,
             leadership_pks,health_score,health_status,health_coverage,rubric_version)
            VALUES (%s,%s,'FALL',2026,%s,'Fixture project',DATE '2026-08-31',%s,true,
                    2,2,1,1,0,.75,'{}'::jsonb,ARRAY[]::text[],ARRAY[]::text[],NULL,'insufficient_data',0,'project-health-v1')""",
            (project_run_id,project_as_of,project_pk,window_end))
        timeline=_timeline(project_run_id,project_pk,project_as_of,sow_id,task_records)
        db.execute("INSERT INTO horizon_api.project_sow_timeline(run_id,project_pk,document) VALUES (%s,%s,%s)",
            (project_run_id,project_pk,Jsonb(timeline)))
        rubric=load_rubric("v1")
        db.execute("""INSERT INTO horizon_ranking.rubric_versions(rubric_version,definition,definition_sha256)
            VALUES (%s,%s,%s) ON CONFLICT (rubric_version) DO NOTHING""",(rubric.version,Jsonb(rubric.definition),rubric.sha256))
        ranking_id=db.execute("""INSERT INTO horizon_ranking.ranking_runs
            (dagster_run_id,season_type,season_year,as_of,rubric_version,role_mapping_version,source_runs,
             selection_evidence,status,snapshot_complete,project_run_id)
            VALUES (%s,'FALL',2026,%s,%s,'fixture-v1','{}','{}','running',true,%s) RETURNING ranking_run_id::text""",
            (ranking_dagster_id,ranking_as_of,rubric.version,project_run_id)).fetchone()[0]
        for user,role in (("user-100","engineer"),("lead-t44","tech_lead")):
            db.execute("""INSERT INTO horizon_ranking.ranked_members
                (ranking_run_id,authentik_user_pk,project_pk,role,display_name,project_name,comparison_group,
                 tenure_semesters,window_start,window_end)
                VALUES (%s,%s,%s,%s,%s,%s,%s,1,'2026-08-31','2026-11-21')""",
                (ranking_id,user,project_pk,role,user,project_pk,"club:tech_lead" if role=="tech_lead" else f"project:{project_pk}:engineer"))
    persistent=bool(os.getenv("T44_PERSISTENT_DAGSTER"))
    if persistent:
        print(f"T44 real T5.3/T5.4 project run={project_run_id}; ranking={ranking_id}; project manifest is explicit T5.8 fixture boundary")
    delivery_result=_job_result(url,ranking_dagster_id,persistent=persistent)
    assert delivery_result.success,delivery_result.all_events
    with psycopg.connect(url) as db:
        values={(user,key):(raw,reason) for user,key,raw,reason in db.execute("""SELECT authentik_user_pk,metric_key,raw_value,missing_reason
            FROM horizon_ranking.metric_values WHERE ranking_run_id=%s""",(ranking_id,)).fetchall()}
        assert values[("user-100","verified_completion")] == (.5,None)
        assert values[("user-100","on_time_rate")] == (1.0,None)
        assert values[("lead-t44","team_verified_completion")] == (.5,None)
        assert values[("lead-t44","team_on_time_rate")] == (1.0,None)
        statuses=db.execute("""SELECT t.task_key,s.completion,s.completion_value,s.completed_at,s.owner_pks
            FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING(task_id)
            WHERE s.run_id=%s AND t.project_pk=%s ORDER BY t.task_key""",(project_run_id,project_pk)).fetchall()
        assert len(statuses)==2 and all(row[4]==["user-100"] for row in statuses)
        print(f"T44 real-source values project_run={project_run_id} ranking_run={ranking_id} metrics={values}")
