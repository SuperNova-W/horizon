"""Actual registered T5.3-T5.9-T5.8 producer chain on the owned fixture DB."""
from __future__ import annotations

import hashlib
import os
from datetime import datetime, time, timedelta, timezone
import json
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from dagster import DagsterInstance, Failure, materialize
from psycopg.types.json import Jsonb

from pipeline.database_target_guard import validate_local_test_database
from pipeline.storage import PostgresResource
from pipeline.projects.metrics_flow_asset import project_flow_metrics, project_flow_metric_integrity
from pipeline.projects.metrics_review_asset import project_review_metrics, project_review_metric_integrity
from pipeline.projects.metrics_ownership_asset import project_ownership_metrics, project_ownership_metric_integrity
from pipeline.projects.project_risk_asset import project_risk_flags, project_risk_flags_integrity
from pipeline.projects.project_health_asset import project_health, project_health_integrity
from pipeline.health_rubric import (combine_dimensions,compute_delivery,
    compute_flow,compute_quality,compute_ownership,compute_risk,latest_complete_week_anchor)
from pipeline.projects.run_metrics import NEW_YORK
from pipeline.projects.metrics_ownership import OWNERSHIP_METRIC_KEYS, _week_start
from pipeline.projects.project_risk_asset import latest_asof_override_attributions
from pipeline.projects.publish_projects_asset import publish_projects, project_publication_integrity
from pipeline.projects.weekly_changes_asset import project_weekly_changes, project_weekly_changes_cover_every_project
from pipeline.projects.analysis_contracts import (ProjectRiskSnapshot,SowFindingsSnapshot,canonical_json,canonical_sha256,
    findings_rows_digest,risk_rows_digest)
from pipeline.projects.assets import ProjectRun
from pipeline.projects.sow_findings_asset import sow_findings, sow_findings_integrity
from test_t54_sow_matching_db import ASSETS as T54_ASSETS, _Portal, _pdf, _seed
from test_t59_findings_registered_db import _add_no_sow_project


pytestmark = pytest.mark.skipif(not os.getenv("T58_FIXTURE_DATABASE_URL"),
    reason="requires the registered T5.8 feature fixture PostgreSQL target")


class _DualAnalysisClient:
    def __init__(self, number, repository, organization):
        from test_t54_sow_matching_db import _Messages
        from test_t59_findings_registered_db import _FindingMessages
        self.breakdown=_Messages(number,repository)
        self.findings=_FindingMessages(organization,repository)
        self.timeout_seconds=1.0
        self.messages=SimpleNamespace(create=self._create)

    def _create(self,**kwargs):
        if kwargs.get("tools",[{}])[0].get("name")=="record_sow_findings":
            return self.findings.create(**kwargs)
        return self.breakdown.create(**kwargs)

    def require_model(self): return "local-stub-model"
    def client(self): return self


def test_registered_producer_chain_publishes_real_source_and_no_sow_projects():
    url=os.environ["T58_FIXTURE_DATABASE_URL"]
    validate_local_test_database(url)
    with psycopg.connect(url) as db:
        for schema in ("horizon_api","horizon_ranking","horizon_projects","horizon_gt_features"):
            db.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    postgres=PostgresResource(database_url=url)
    postgres.ensure_schema()
    project_pk=f"t58-{uuid4()}"; repo=f"repo-{uuid4().hex[:8]}"; pr_number=83
    no_sow_pk=f"t58-empty-{uuid4()}"
    zero_pk=f"t58-zero-{uuid4()}"
    missing_ownership_repo=f"unavailable-{uuid4().hex[:8]}"
    zero_org=f"org-{zero_pk}"; zero_repo=f"repo-{uuid4().hex[:8]}"; zero_source_run=f"source-{uuid4()}"
    as_of=datetime.now(timezone.utc).replace(microsecond=0)
    org,_source_run=_seed(url,project_pk,repo,pr_number,as_of)
    local_as_of=as_of.astimezone(NEW_YORK)
    current_week=local_as_of.date()-timedelta(days=local_as_of.weekday())
    newest_complete_week=current_week-timedelta(days=7)
    older_complete_week=newest_complete_week-timedelta(days=7)
    review_week_data=[]
    for number,week_start,duration in ((86,older_complete_week,73),(87,newest_complete_week,96)):
        created_at=datetime.combine(week_start,time(12),tzinfo=NEW_YORK).astimezone(timezone.utc)
        review_at=created_at+timedelta(hours=duration)
        review_week_data.append((number,created_at,review_at))
    current_week_pr_at=datetime.combine(current_week+timedelta(days=1),time(12),tzinfo=NEW_YORK).astimezone(timezone.utc)
    with psycopg.connect(url) as db:
        # Activity source facts are frozen and published by the real registered chain.
        db.execute("""INSERT INTO horizon_gt_features.project_source_runs
            (dagster_run_id,season_type,season_year,status,started_at,completed_at,persisted_counts)
            VALUES ('activity-source','FALL',2026,'complete',%s,%s,'{}')""", (as_of,as_of))
        db.execute("""INSERT INTO horizon_gt_features.repository_activity
            (dagster_run_id,organization,repository,retrieved_at,open_prs,oldest_open_pr_at,branches_ahead,open_issues)
            VALUES ('activity-source',%s,%s,%s,3,%s,2,0)""",
            (org,repo,as_of,as_of-timedelta(days=8)))
        db.execute("UPDATE horizon_gt_features.gitea_pull_requests SET created_at=%s WHERE organization=%s AND repository=%s AND number=85",
            (current_week_pr_at,org,repo))
        db.cursor().executemany("UPDATE horizon_gt_features.gitea_pull_requests SET created_at=%s WHERE organization=%s AND repository=%s AND number=%s",
            [(created_at,org,repo,number) for number,created_at,_review_at in review_week_data])
        db.execute("""INSERT INTO horizon_gt_features.gitea_pr_reviews
            (organization,repository,pr_number,review_id,reviewer_login,reviewer_pk,state,submitted_at,retrieved_at)
            VALUES (%s,%s,%s,1,'reviewer-a','user-100','APPROVED',%s,%s),
                   (%s,%s,%s,1,'reviewer-a','user-100','APPROVED',%s,%s)""",
            (org,repo,review_week_data[0][0],review_week_data[0][2],as_of,
             org,repo,review_week_data[1][0],review_week_data[1][2],as_of))
    _add_no_sow_project(url,no_sow_pk,f"org-{no_sow_pk}",f"empty-{uuid4().hex[:8]}")
    _add_no_sow_project(url,zero_pk,zero_org,zero_repo)
    with psycopg.connect(url) as db:
        db.execute("""INSERT INTO horizon_gt_features.project_repositories
            (project_pk,organization,repository,default_branch,retrieved_at)
            VALUES(%s,%s,%s,'main',%s)""",(no_sow_pk,f"org-{no_sow_pk}",missing_ownership_repo,as_of))
        db.execute("""INSERT INTO horizon_gt_features.pipeline_runs
            (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,
             files_tracked,files_captured,files_skipped_binary,files_empty,files_failed,roster_source,
             roster_retrieved_at,completed_at)
            VALUES(%s,'complete',%s,%s,'main','sha-zero',%s,0,0,0,0,0,'fixture',%s,%s)""",
            (zero_source_run,zero_org,zero_repo,as_of,as_of,as_of))
    body="Section API: deliver dashboard @alex."
    content=_pdf(body)
    document={"sow_id":f"sow-{uuid4()}","project_pk":project_pk,"season_type":"FALL","season_year":2026,
        "file_name":"synthetic.pdf","content_type":"application/pdf","sha256":hashlib.sha256(content).hexdigest(),
        "size_bytes":len(content),"uploaded_by":"uploader","uploaded_at":as_of,
        "download_url":"https://download.fixture.invalid/source"}
    run_config={"ops":{
        "horizon_projects__sow_documents":{"config":{"season_type":"FALL","season_year":2026}},
        "horizon_projects__project_run":{"config":{"season_type":"FALL","season_year":2026}},
    }}
    metric_defs=[project_flow_metrics,project_flow_metric_integrity,project_review_metrics,
        project_review_metric_integrity,project_ownership_metrics,project_ownership_metric_integrity]
    chain_defs=[project_risk_flags,project_risk_flags_integrity,sow_findings,sow_findings_integrity,
        project_health,project_health_integrity,project_weekly_changes,project_weekly_changes_cover_every_project,
        publish_projects,project_publication_integrity]
    materialize_args={"resources":{"postgres":postgres,"peopleportal":_Portal(document,content),
        "breakdown_client":_DualAnalysisClient(pr_number,repo,org)},"run_config":run_config,"raise_on_error":False}
    breakdown_client=materialize_args["resources"]["breakdown_client"]
    original_create=breakdown_client.breakdown.create
    due_date=(as_of.astimezone(NEW_YORK).date()-timedelta(days=2)).isoformat()
    def create_with_current_due_date(**kwargs):
        response=original_create(**kwargs)
        if kwargs.get("tools",[{}])[0].get("name")=="sow_breakdown":
            for task in response.content[0].input["tasks"]:
                task["due_date"]=due_date
        return response
    breakdown_client.breakdown.create=create_with_current_due_date
    if os.getenv("T58_PERSIST_DAGSTER_RUN"):
        with DagsterInstance.get() as instance:
            result=materialize([*T54_ASSETS,*metric_defs,*chain_defs],instance=instance,**materialize_args)
    else:
        result=materialize([*T54_ASSETS,*metric_defs,*chain_defs],**materialize_args)
    assert result.success,result.all_events
    project_run=result.output_for_node("horizon_projects__project_run")
    run_id=project_run.run_id
    findings_snapshot=result.output_for_node("horizon_projects__sow_findings")
    health_count=result.output_for_node("horizon_projects__project_health")
    with psycopg.connect(url) as db:
        run=db.execute("SELECT status,analysis_input_sha256,findings_manifest,health_baseline_frozen_at,analysis_payload FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,)).fetchone()
        assert run and run[0]=="published" and len(run[1])==64 and run[2] and run[3]
        frozen_input=run[4]["input"]
        assert {"completed_at","owner_pks"}<=set(frozen_input["tasks"][0][3])
        assert len(frozen_input["timeline_task_facts"])==len(frozen_input["selected_task_facts"])
        assert db.execute("SELECT count(*) FROM horizon_projects.project_risk_flags WHERE run_id=%s",(run_id,)).fetchone()[0]>=0
        review_evidence=db.execute("SELECT evidence FROM horizon_projects.project_risk_flags WHERE run_id=%s AND project_pk=%s AND flag_key='review_bottleneck'",
            (run_id,project_pk)).fetchone()
        review_metrics=db.execute("""SELECT week_start,value,missing_reason FROM horizon_projects.project_metrics
            WHERE run_id=%s AND project_pk=%s AND metric_key='median_time_to_first_review_hours'
            ORDER BY week_start""",(run_id,project_pk)).fetchall()
        assert review_evidence and review_evidence[0]["complete_week_medians_hours"]==[73.0,96.0], review_metrics
        assert db.execute("SELECT count(*) FROM horizon_projects.project_health WHERE run_id=%s",(run_id,)).fetchone()[0]==3
        assert db.execute("SELECT count(*) FROM horizon_api.project_summaries WHERE run_id=%s",(run_id,)).fetchone()[0]==3
        assert db.execute("SELECT count(*) FROM horizon_api.project_detail WHERE run_id=%s",(run_id,)).fetchone()[0]==3
        assert db.execute("SELECT count(*) FROM horizon_api.project_sow_timeline WHERE run_id=%s",(run_id,)).fetchone()[0]==3
        assert db.execute("SELECT has_sow FROM horizon_api.project_summaries WHERE run_id=%s AND project_pk=%s",(run_id,no_sow_pk)).fetchone()==(False,)
        # Week-over-week changes: stored privately before publication, copied publicly with it.
        change_cols="project_pk,change_key,category,direction,week_start,baseline_run_id,previous_value,current_value,delta,notable,priority,message,evidence"
        private_changes=db.execute(f"SELECT {change_cols} FROM horizon_projects.project_weekly_changes WHERE run_id=%s ORDER BY 1,2",(run_id,)).fetchall()
        public_changes=db.execute(f"SELECT {change_cols} FROM horizon_api.project_weekly_changes WHERE run_id=%s ORDER BY 1,2",(run_id,)).fetchall()
        assert private_changes and private_changes==public_changes
        baselines={r[0]:r for r in private_changes if r[1]=="baseline"}
        assert set(baselines)=={project_pk,no_sow_pk,zero_pk}
        assert all(r[5] is None and r[12]=={"reason":"no_baseline_run"} for r in baselines.values())
        if local_as_of.weekday()!=6:  # on Sundays the current week is already the latest complete week
            review_change=next(r for r in private_changes if r[0]==project_pk and r[1]=="activity:median_time_to_first_review_hours")
            assert (review_change[4],review_change[6],review_change[7],review_change[3])==(newest_complete_week,73.0,96.0,"worsened")
            assert review_change[11]==f"Median time to first review rose from 3.0 days to 4.0 days (week of {newest_complete_week:%b} {newest_complete_week.day})."
        detail=db.execute("SELECT document FROM horizon_api.project_detail WHERE run_id=%s AND project_pk=%s",(run_id,project_pk)).fetchone()[0]
        assert {k:detail['activity'][k] for k in ('openPrs','oldestPrDays','branchesAhead','openIssues')} == {
            'openPrs':3,'oldestPrDays':8,'branchesAhead':2,'openIssues':0}
        assert detail['activity']==frozen_input['project_activity'][project_pk]
        # The dashboard API reads the actual publication under its read-only role.
        from fastapi.testclient import TestClient
        from server.app.config import Settings
        from server.app.main import create_app
        with TestClient(create_app(Settings(api_database_url=url,_env_file=None))) as client:
            response=client.get('/api/v1/portfolio')
            assert response.status_code==200,response.text
            project=next(p for p in response.json()['projects'] if p['id']==project_pk)
            assert [project[k] for k in ('openPrs','oldestPrDays','branchesAhead','openIssues')]==[3,8,2,0]
        public_review=next(flag for flag in detail["riskFlags"] if flag["key"]=="review_bottleneck")
        assert public_review["evidence"]["complete_week_medians_hours"]==[73.0,96.0]
        delivery=next(d for d in detail["health"]["dimensions"] if d["key"]=="delivery")
        support=next(m for m in delivery["measures"] if m["key"]=="supported_share")
        assert support["value"]==0  # T54 completion=done from a medium proposal is not supported evidence.
        ownership_row=db.execute("""SELECT value,missing_reason FROM horizon_projects.project_metrics
            WHERE run_id=%s AND project_pk=%s AND metric_key='active_contributors'""",(run_id,no_sow_pk)).fetchone()
        assert ownership_row==(None,"source_unavailable")
        observed_zero=db.execute("""SELECT value,missing_reason FROM horizon_projects.project_metrics
            WHERE run_id=%s AND project_pk=%s AND metric_key='active_contributors'""",(run_id,zero_pk)).fetchone()
        assert observed_zero==(0.0,None)
        selected_task_id=frozen_input["tasks"][0][0]
        owner_only_id=db.execute("""INSERT INTO horizon_projects.sow_task_overrides
            (task_id,completion,owner_pks,reason,set_by_pk,set_at)
            VALUES(%s,NULL,ARRAY['user-200'],'Owner-only correction','fixture-private-actor',%s) RETURNING override_id""",
            (selected_task_id,project_run.as_of-timedelta(days=3))).fetchone()[0]
        after_asof_id=db.execute("""INSERT INTO horizon_projects.sow_task_overrides
            (task_id,completion,owner_pks,reason,set_by_pk,set_at)
            VALUES(%s,'not_done',ARRAY['user-200'],'Future correction','fixture-private-actor',%s) RETURNING override_id""",
            (selected_task_id,project_run.as_of+timedelta(days=1))).fetchone()[0]
        owner_only=latest_asof_override_attributions(db,[selected_task_id],project_run.as_of)[str(selected_task_id)]
        assert owner_only["completion"] is None and owner_only["owner_pks"]==["user-200"]
        latest_id=db.execute("""INSERT INTO horizon_projects.sow_task_overrides
            (task_id,completion,owner_pks,reason,set_by_pk,set_at)
            VALUES(%s,'done',ARRAY['user-100'],'Verified support','fixture-private-actor',%s) RETURNING override_id""",
            (selected_task_id,project_run.as_of-timedelta(days=2))).fetchone()[0]
        latest=latest_asof_override_attributions(db,[selected_task_id],project_run.as_of)[str(selected_task_id)]
        assert latest["override_id"]==str(latest_id) and latest["completion"]=="done"
        assert latest["reason"]=="Verified support" and latest["owner_pks"]==["user-100"]
        status_rows=db.execute("""SELECT t.task_id,t.due_date,s.completion,s.evidence_state,s.completion_value
            FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING(task_id)
            WHERE s.run_id=%s ORDER BY t.task_key""",(run_id,)).fetchall()
        today=project_run.as_of.astimezone(NEW_YORK).date()
        delivery_tasks=[{"today":today,"task_id":str(task_id),"due_date":due,"completion":completion,
            "evidence_state":evidence,"completion_value":float(value),"override_done":False}
            for task_id,due,completion,evidence,value in status_rows]
        # The unchanged T54 facts have no support; a latest as-of applied DONE can contribute support.
        assert compute_delivery(tasks=[{**task,"override_done":False} for task in delivery_tasks],has_sow=True)["measures"][0]["value"]==0
        assert owner_only["completion"] is None and compute_delivery(tasks=[{**task,
            "override_done":task["task_id"]==str(selected_task_id) and owner_only["completion"]=="done"}
            for task in delivery_tasks],has_sow=True)["measures"][0]["value"]==0
        assert compute_delivery(tasks=[{**task,"override_done":task["task_id"]==str(selected_task_id) and latest["completion"]=="done"}
            for task in delivery_tasks],has_sow=True)["measures"][0]["value"]>0
        db.execute("DELETE FROM horizon_projects.sow_task_overrides WHERE override_id=ANY(%s)",([owner_only_id,after_asof_id,latest_id],))
        original_pointer=db.execute("""SELECT run_id,previous_run_id,published_at FROM horizon_api.publications
            WHERE domain='projects' AND season_type='FALL' AND season_year=2026""").fetchone()
        original_ledger=db.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(run_id,)).fetchone()
        original_sow=db.execute("""SELECT sow_id,file_name,content_type,sha256,uploaded_by_pk,uploaded_at,retrieved_at
            FROM horizon_projects.sow_documents WHERE project_pk=%s AND season_type='FALL' AND season_year=2026 AND is_current""",
            (project_pk,)).fetchone()
        assert original_sow[6] <= project_run.as_of
        replacement_sow_id=f"replacement-{uuid4()}"
        db.execute("UPDATE horizon_projects.sow_documents SET is_current=FALSE WHERE sow_id=%s",(original_sow[0],))
        db.execute("""INSERT INTO horizon_projects.sow_documents
            (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,
             uploaded_at,retrieved_at,is_current)
            VALUES(%s,%s,'FALL',2026,'replacement.pdf',%s,%s,%s,%s,%s,TRUE)""",
            (replacement_sow_id,project_pk,original_sow[2],"d"*64,original_sow[4],original_sow[5],original_sow[6]))
        db.execute("UPDATE horizon_gt_features.projects SET friendly_name='mutated after publication' WHERE project_pk=%s",(project_pk,))
    replay_context=SimpleNamespace(add_output_metadata=lambda _metadata:None)
    risk_replay=project_risk_flags.op.compute_fn.decorated_fn(replay_context,project_run,{},0,0,0,postgres)
    health_replay=project_health.op.compute_fn.decorated_fn(replay_context,project_run,risk_replay,
        findings_snapshot,postgres)
    publication_replay=publish_projects.op.compute_fn.decorated_fn(replay_context,project_run,risk_replay,
        findings_snapshot,health_replay,postgres)
    assert health_replay==health_count==3
    assert publication_replay["replay"] is True
    publication_check=project_publication_integrity.op.compute_fn.decorated_fn(
        SimpleNamespace(),publication_replay,project_run,postgres)
    assert publication_check.passed
    with psycopg.connect(url) as db:
        frozen_timeline=db.execute("SELECT document FROM horizon_api.project_sow_timeline WHERE run_id=%s AND project_pk=%s",
            (run_id,project_pk)).fetchone()[0]
        assert frozen_timeline["sow"]["sowId"]==original_sow[0]
        db.execute("DELETE FROM horizon_projects.sow_documents WHERE sow_id=%s",(replacement_sow_id,))
        db.execute("UPDATE horizon_projects.sow_documents SET is_current=TRUE WHERE sow_id=%s",(original_sow[0],))
        db.execute("UPDATE horizon_gt_features.projects SET friendly_name='Synthetic' WHERE project_pk=%s",(project_pk,))
    with psycopg.connect(url) as db:
        metric_row=db.execute("""SELECT run_id,project_pk,week_start,metric_key,value,missing_reason,evidence
            FROM horizon_projects.project_metrics WHERE run_id=%s ORDER BY project_pk,week_start,metric_key LIMIT 1""",(run_id,)).fetchone()
        db.execute("DELETE FROM horizon_projects.project_metrics WHERE run_id=%s AND project_pk=%s AND week_start=%s AND metric_key=%s",
            (metric_row[0],metric_row[1],metric_row[2],metric_row[3]))
    with pytest.raises(Failure,match="metric keys are incomplete"):
        project_risk_flags.op.compute_fn.decorated_fn(replay_context,project_run,{},0,0,0,postgres)
    with pytest.raises(Failure,match="metric keys are incomplete"):
        project_health.op.compute_fn.decorated_fn(replay_context,project_run,risk_replay,findings_snapshot,postgres)
    with pytest.raises(Failure,match="metric keys are incomplete"):
        publish_projects.op.compute_fn.decorated_fn(replay_context,project_run,risk_replay,
            findings_snapshot,health_replay,postgres)
    with psycopg.connect(url) as db:
        db.execute("""INSERT INTO horizon_projects.project_metrics
            (run_id,project_pk,week_start,metric_key,value,missing_reason,evidence) VALUES(%s,%s,%s,%s,%s,%s,%s)""",
            (*metric_row[:6],Jsonb(metric_row[6])))
    frozen_task_id=frozen_input["tasks"][0][0]
    with psycopg.connect(url) as db:
        source_ref=db.execute("SELECT source_ref FROM horizon_projects.sow_tasks WHERE task_id=%s",(frozen_task_id,)).fetchone()[0]
        db.execute("UPDATE horizon_gt_features.projects SET friendly_name='Synthetic' WHERE project_pk=%s",(project_pk,))
        db.execute("UPDATE horizon_projects.project_runs SET status='running' WHERE run_id=%s",(run_id,))
        db.execute("UPDATE horizon_projects.sow_tasks SET source_ref='late input mutation' WHERE task_id=%s",(frozen_task_id,))
    with pytest.raises(Failure,match="immutable analysis inputs changed"):
        project_risk_flags.op.compute_fn.decorated_fn(replay_context,project_run,{},0,0,0,postgres)
    with psycopg.connect(url) as db:
        assert db.execute("SELECT analysis_input_sha256 FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,)).fetchone()==(run[1],)
        assert db.execute("SELECT run_id,previous_run_id,published_at FROM horizon_api.publications WHERE domain='projects' AND season_type='FALL' AND season_year=2026").fetchone()==original_pointer
        db.execute("UPDATE horizon_projects.sow_tasks SET source_ref=%s WHERE task_id=%s",(source_ref,frozen_task_id))
        db.execute("UPDATE horizon_projects.project_runs SET status='published' WHERE run_id=%s",(run_id,))
    with psycopg.connect(url) as db:
        predecessor=db.execute("SELECT run_id,previous_run_id,published_at FROM horizon_api.publications WHERE domain='projects' AND season_type='FALL' AND season_year=2026").fetchone()
        ledger_before=db.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(run_id,)).fetchone()
        public_counts=db.execute("""SELECT
            (SELECT count(*) FROM horizon_api.project_summaries WHERE run_id=%s),
            (SELECT count(*) FROM horizon_api.project_detail WHERE run_id=%s),
            (SELECT count(*) FROM horizon_api.project_sow_timeline WHERE run_id=%s)""",(run_id,run_id,run_id)).fetchone()
        db.execute("UPDATE horizon_projects.project_runs SET status='computed' WHERE run_id=%s",(run_id,))
    with pytest.raises(Failure,match="baseline is stale"):
        publish_projects.op.compute_fn.decorated_fn(replay_context,project_run,risk_replay,
            findings_snapshot,health_replay,postgres)
    with psycopg.connect(url) as db:
        assert db.execute("SELECT run_id,previous_run_id,published_at FROM horizon_api.publications WHERE domain='projects' AND season_type='FALL' AND season_year=2026").fetchone()==predecessor
        assert db.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(run_id,)).fetchone()==ledger_before
        assert db.execute("""SELECT
            (SELECT count(*) FROM horizon_api.project_summaries WHERE run_id=%s),
            (SELECT count(*) FROM horizon_api.project_detail WHERE run_id=%s),
            (SELECT count(*) FROM horizon_api.project_sow_timeline WHERE run_id=%s)""",(run_id,run_id,run_id)).fetchone()==public_counts
        assert db.execute("SELECT status FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,)).fetchone()==("failed",)
        db.execute("UPDATE horizon_projects.project_runs SET status='published',failure_reason=NULL WHERE run_id=%s",(run_id,))
    with psycopg.connect(url) as db:
        assert db.execute("""SELECT run_id,previous_run_id,published_at FROM horizon_api.publications
            WHERE domain='projects' AND season_type='FALL' AND season_year=2026""").fetchone()==original_pointer
        assert db.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(run_id,)).fetchone()==original_ledger
        frozen_detail=db.execute("SELECT document->>'friendlyName' FROM horizon_api.project_detail WHERE run_id=%s AND project_pk=%s",
            (run_id,project_pk)).fetchone()
        assert frozen_detail==("Synthetic",)
        db.execute("UPDATE horizon_api.project_detail SET document=jsonb_set(document,'{friendlyName}','\"tampered\"') WHERE run_id=%s AND project_pk=%s",
            (run_id,project_pk))
    with pytest.raises(Failure,match="publication digest"):
        publish_projects.op.compute_fn.decorated_fn(replay_context,project_run,risk_replay,
            findings_snapshot,health_replay,postgres)
    with psycopg.connect(url) as db:
        db.execute("UPDATE horizon_api.project_detail SET document=jsonb_set(document,'{friendlyName}','\"Synthetic\"') WHERE run_id=%s AND project_pk=%s",
            (run_id,project_pk))


def test_empty_season_creates_a_valid_immutable_publication():
    url=os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    postgres=PostgresResource(database_url=url)
    postgres.ensure_schema()
    context=SimpleNamespace(add_output_metadata=lambda _metadata:None)
    season_year=2098+(uuid4().int%100)

    def empty_run(prefix,baseline_id):
        run_id=f"{prefix}-{uuid4()}"
        as_of=datetime.now(timezone.utc).replace(microsecond=0)
        baseline_frozen=datetime.now(timezone.utc).replace(microsecond=0)
        frozen_input={"run_id":run_id,"season_type":"SPRING","season_year":season_year,"as_of":as_of,
            "source_runs":{},"project_pks":[],"projects":[],"project_roster":[],"members":[],"tasks":[],
            "selected_task_facts":[],"timeline_task_facts":[],"override_attributions":{},
            "baseline_run_id":baseline_id,"baseline_frozen_at":baseline_frozen,"baseline_detail_documents":[]}
        input_sha=canonical_sha256(frozen_input)
        empty_risk_digest=risk_rows_digest([])
        payload={"version":"t58-analysis-v1","input":frozen_input,
            "outputs":{"risk_rows_sha256":empty_risk_digest,"health_rows_sha256":canonical_sha256([])}}
        with psycopg.connect(url) as db:
            db.execute("""INSERT INTO horizon_projects.project_runs
                (run_id,season_type,season_year,as_of,source_runs,status,health_baseline_run_id,
                 health_baseline_frozen_at,analysis_input_sha256,findings_manifest,analysis_payload)
                VALUES(%s,'SPRING',%s,%s,'{}'::jsonb,'computed',%s,%s,%s,%s,%s)""",
                (run_id,season_year,as_of,baseline_id,baseline_frozen,input_sha,
                 Jsonb({"version":"sow-findings-v1","projects":{}}),Jsonb(json.loads(canonical_json(payload)))))
        project_run=ProjectRun(run_id,"SPRING",season_year,as_of,{},"computed")
        risk=ProjectRiskSnapshot(run_id,"SPRING",season_year,as_of,{},input_sha,(),empty_risk_digest)
        findings=SowFindingsSnapshot(run_id,"SPRING",season_year,as_of,{},input_sha,findings_rows_digest([]),{}, {})
        return project_run,risk,findings

    project_run,risk,findings=empty_run("t58-empty-season-a",None)
    result=publish_projects.op.compute_fn.decorated_fn(context,project_run,risk,findings,0,postgres)
    assert result["projects"]==0 and result["replay"] is False
    check=project_publication_integrity.op.compute_fn.decorated_fn(context,result,project_run,postgres)
    assert check.passed
    with psycopg.connect(url) as db:
        assert db.execute("SELECT run_id FROM horizon_api.publications WHERE domain='projects' AND season_type='SPRING' AND season_year=%s",(season_year,)).fetchone()==(project_run.run_id,)
        assert db.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(project_run.run_id,)).fetchone()==(1,)
    run_a=project_run.run_id
    project_b,risk_b,findings_b=empty_run("t58-empty-season-fail",run_a)
    with psycopg.connect(url) as db:
        db.execute("DROP TRIGGER IF EXISTS t58_reject_pointer ON horizon_api.publications")
        db.execute("DROP FUNCTION IF EXISTS horizon_api.t58_reject_pointer()")
        db.execute("""CREATE OR REPLACE FUNCTION horizon_api.t58_reject_pointer() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN
              IF NEW.run_id LIKE 't58-empty-season-fail-%' THEN RAISE EXCEPTION 'injected T5.8 pointer failure'; END IF;
              RETURN NEW;
            END $$""")
        db.execute("CREATE TRIGGER t58_reject_pointer BEFORE INSERT OR UPDATE ON horizon_api.publications FOR EACH ROW EXECUTE FUNCTION horizon_api.t58_reject_pointer()")
    with pytest.raises(Failure,match="atomic publication failed"):
        publish_projects.op.compute_fn.decorated_fn(context,project_b,risk_b,findings_b,0,postgres)
    with psycopg.connect(url) as db:
        assert db.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='projects' AND season_type='SPRING' AND season_year=%s",(season_year,)).fetchone()==(run_a,None)
        assert db.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(project_b.run_id,)).fetchone()==(0,)
        assert db.execute("SELECT status FROM horizon_projects.project_runs WHERE run_id=%s",(project_b.run_id,)).fetchone()==("failed",)
        db.execute("DROP TRIGGER t58_reject_pointer ON horizon_api.publications")
        db.execute("DROP FUNCTION horizon_api.t58_reject_pointer()")
        db.execute("UPDATE horizon_projects.project_runs SET status='computed',failure_reason=NULL WHERE run_id=%s",(project_b.run_id,))
    result_b=publish_projects.op.compute_fn.decorated_fn(context,project_b,risk_b,findings_b,0,postgres)
    assert result_b["projects"]==0
    with psycopg.connect(url) as db:
        assert db.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='projects' AND season_type='SPRING' AND season_year=%s",(season_year,)).fetchone()==(project_b.run_id,run_a)
    replay_a=publish_projects.op.compute_fn.decorated_fn(context,project_run,risk,findings,0,postgres)
    assert replay_a["replay"] is True
    with psycopg.connect(url) as db:
        assert db.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='projects' AND season_type='SPRING' AND season_year=%s",(season_year,)).fetchone()==(project_b.run_id,run_a)
    stale_run,stale_risk,stale_findings=empty_run("t58-empty-season-stale",run_a)
    with pytest.raises(Failure,match="baseline is stale"):
        publish_projects.op.compute_fn.decorated_fn(context,stale_run,stale_risk,stale_findings,0,postgres)
    with psycopg.connect(url) as db:
        assert db.execute("SELECT run_id,previous_run_id FROM horizon_api.publications WHERE domain='projects' AND season_type='SPRING' AND season_year=%s",(season_year,)).fetchone()==(project_b.run_id,run_a)


def test_second_summary_batch_failure_rolls_back_entire_publication():
    url=os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    postgres=PostgresResource(database_url=url)
    postgres.ensure_schema()
    run_id=f"t58-second-batch-{uuid4()}"
    season_year=2100+(uuid4().int%100)
    as_of=datetime.now(timezone.utc).replace(microsecond=0)
    today=as_of.astimezone(NEW_YORK).date()
    ownership_week=_week_start(as_of)
    reporting_week=latest_complete_week_anchor(today)
    project_pks=[f"t58-batch-rollback-{number:03}" for number in range(501)]
    project_rows=[]
    metric_rows=[]
    health_rows=[]
    dimensions_by_key={}
    for key,weight,dimension in (
        ("delivery",30,compute_delivery(tasks=[],has_sow=False)),
        ("flow",20,compute_flow(values={},prs_touched=None,active_contributors=None,missing_reason="no_reporting_week")),
        ("quality",15,compute_quality(merged=None,approved_share=None,changes_requested_share=None,missing_reason="no_reporting_week")),
        ("ownership",20,compute_ownership(top_owner_share=None,former_member_line_share=None,active_engineers=None,
            team_size_engineering=0,complete_source=False,has_members=False)),
        ("risk",15,compute_risk(delta=None,current_finding_rows_exist=False,previous_published_count_exists=False,
            current_finding_state="complete")),
    ):
        dimensions_by_key[key]=dimension
    dimensions=list(dimensions_by_key.values())
    combined=combine_dimensions(dimensions)
    frozen_at=datetime.now(timezone.utc).replace(microsecond=0)
    for project_pk in project_pks:
        start=today+timedelta(days=10)
        end=start+timedelta(days=20)
        project_rows.append((project_pk,"SPRING",season_year,"Synthetic",project_pk,start,end,False,as_of))
        for key in sorted(OWNERSHIP_METRIC_KEYS):
            value=0.0 if key=="team_size_engineering" else None
            reason=None if value is not None else "source_unavailable"
            metric_rows.append((run_id,project_pk,ownership_week,key,value,reason,Jsonb({})))
    metric_facts=[[row[1],row[2].isoformat(),row[3],row[4],row[5]] for row in metric_rows]
    analysis_input={"run_id":run_id,"season_type":"SPRING","season_year":season_year,"as_of":as_of,
        "source_runs":{},"project_pks":project_pks,"projects":[[r[0],r[5],r[6]] for r in project_rows],
        "project_roster":[[r[0],r[1],r[2],r[3],r[4],r[5],r[6]] for r in project_rows],"members":[],
        "tasks":[],"selected_task_facts":[],"timeline_task_facts":[],"override_attributions":{},
        "project_repositories":[],"selected_matches":[],"matched_pr_facts":[],"current_sow_documents":[],
        "metrics":metric_facts,"repository_pins":{},"merge_facts":{pk:[] for pk in project_pks},
        "missing_repository_pins":[],"sow_source_proof":None,"sow_project_presence":[],
        "engineering_roster_counts":{},"baseline_run_id":None,"baseline_frozen_at":frozen_at,
        "baseline_detail_documents":[],"rules_version":"risk-v1",
        "availability_gaps":{pk:{"sow_state":"unavailable","missing_repository_pins":[],
            "metric_gaps":[],"has_engineering_roster":False} for pk in project_pks}}
    input_sha=canonical_sha256(analysis_input)
    risk_digest=risk_rows_digest([])
    for project_pk in project_pks:
        dims=combined["dimensions"]
        health_rows.append((run_id,project_pk,"project-health-v1",reporting_week,None,"insufficient_data",0.0,Jsonb(dims)))
    # Output digests cover the exact typed SQL rows, not just scores.
    health_facts=[dict(project_pk=pk,rubric_version="project-health-v1",reporting_week=reporting_week,
        health_score=None,health_status="insufficient_data",coverage=0.0,dimensions=combined["dimensions"])
        for pk in project_pks]
    health_digest=canonical_sha256(health_facts)
    input_sha=canonical_sha256(analysis_input)
    payload={"version":"t58-analysis-v1","input":analysis_input,
        "outputs":{"risk_rows_sha256":risk_digest,"health_rows_sha256":health_digest}}
    project_run=ProjectRun(run_id,"SPRING",season_year,as_of,{},"computed")
    findings_counts={pk:0 for pk in project_pks}
    findings_states={pk:"complete" for pk in project_pks}
    risk=ProjectRiskSnapshot(run_id,"SPRING",season_year,as_of,{},input_sha,tuple(project_pks),risk_digest)
    findings=SowFindingsSnapshot(run_id,"SPRING",season_year,as_of,{},input_sha,findings_rows_digest([]),findings_counts,findings_states)
    context=SimpleNamespace(add_output_metadata=lambda _metadata:None)
    with psycopg.connect(url) as db:
        db.cursor().executemany("""INSERT INTO horizon_gt_features.projects
            (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
            VALUES(%s,%s,%s,%s,'synthetic',%s,%s,%s,%s,%s)""",project_rows)
        db.execute("""INSERT INTO horizon_projects.project_runs
            (run_id,season_type,season_year,as_of,source_runs,status,health_baseline_frozen_at,
             analysis_input_sha256,findings_manifest,analysis_payload)
            VALUES(%s,'SPRING',%s,%s,'{}'::jsonb,'computed',%s,%s,%s,%s)""",
            (run_id,season_year,as_of,frozen_at,input_sha,Jsonb({"projects":findings_states}),
             Jsonb(json.loads(canonical_json(payload)))))
        db.cursor().executemany("""INSERT INTO horizon_projects.project_metrics
            (run_id,project_pk,week_start,metric_key,value,missing_reason,evidence) VALUES(%s,%s,%s,%s,%s,%s,%s)""",metric_rows)
        db.cursor().executemany("""INSERT INTO horizon_projects.project_health
            (run_id,project_pk,rubric_version,reporting_week,health_score,health_status,coverage,dimensions)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s)""",health_rows)
        db.execute("DROP TRIGGER IF EXISTS t58_fail_second_batch ON horizon_api.project_summaries")
        db.execute("DROP FUNCTION IF EXISTS horizon_api.t58_fail_second_batch()")
        db.execute("""CREATE FUNCTION horizon_api.t58_fail_second_batch() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.project_pk='t58-batch-rollback-500' THEN RAISE EXCEPTION 'injected second summary batch failure'; END IF;
            RETURN NEW; END $$""")
        db.execute("CREATE TRIGGER t58_fail_second_batch BEFORE INSERT ON horizon_api.project_summaries FOR EACH ROW EXECUTE FUNCTION horizon_api.t58_fail_second_batch()")
    try:
        with pytest.raises(Failure,match="atomic publication failed"):
            publish_projects.op.compute_fn.decorated_fn(context,project_run,risk,findings,len(project_pks),postgres)
    finally:
        with psycopg.connect(url) as db:
            db.execute("DROP TRIGGER IF EXISTS t58_fail_second_batch ON horizon_api.project_summaries")
            db.execute("DROP FUNCTION IF EXISTS horizon_api.t58_fail_second_batch()")
    with psycopg.connect(url) as db:
        assert db.execute("SELECT count(*) FROM horizon_api.project_summaries WHERE run_id=%s",(run_id,)).fetchone()==(0,)
        assert db.execute("SELECT count(*) FROM horizon_api.project_detail WHERE run_id=%s",(run_id,)).fetchone()==(0,)
        assert db.execute("SELECT count(*) FROM horizon_api.project_sow_timeline WHERE run_id=%s",(run_id,)).fetchone()==(0,)
        assert db.execute("SELECT count(*) FROM horizon_api.publication_runs WHERE domain='projects' AND run_id=%s",(run_id,)).fetchone()==(0,)
        assert db.execute("SELECT count(*) FROM horizon_api.publications WHERE domain='projects' AND season_type='SPRING' AND season_year=%s",(season_year,)).fetchone()==(0,)
        assert db.execute("SELECT status FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,)).fetchone()==("failed",)
        db.execute("DELETE FROM horizon_projects.project_health WHERE run_id=%s",(run_id,))
        db.execute("DELETE FROM horizon_projects.project_metrics WHERE run_id=%s",(run_id,))
        db.execute("DELETE FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,))
        db.execute("DELETE FROM horizon_gt_features.projects WHERE project_pk=ANY(%s)",(project_pks,))

