"""Actual T5.3 document parsing and registered T5.4 assets on owned local PostgreSQL."""
import hashlib
import json
import os
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from io import BytesIO
from types import SimpleNamespace
from uuid import UUID, uuid4

import psycopg
import pytest
from dagster import DagsterInstance, Failure, materialize
from psycopg.types.json import Jsonb
from reportlab.pdfgen import canvas

from pipeline.assets.persistence import feature_store_schema
from pipeline.database_target_guard import validate_local_test_database
from pipeline.projects.assets import (ProjectRun, _selected_tasks, project_run, sow_documents, sow_tasks,
                                      sow_task_matches, sow_task_status)
from pipeline.projects.retrieval import load_lessons
from pipeline.projects.sow_breakdown import PROMPT_VERSION
from pipeline.storage import PostgresResource

pytestmark = pytest.mark.skipif(not os.environ.get("HORIZON_TEST_DATABASE_URL"),
                                reason="requires a registered T5.4 actor PostgreSQL target")
ASSETS = [feature_store_schema, sow_documents, project_run, sow_tasks, sow_task_matches, sow_task_status]


def _pdf(text):
    output = BytesIO()
    pdf = canvas.Canvas(output)
    pdf.drawString(50, 740, text)
    pdf.showPage()
    pdf.save()
    return output.getvalue()


class _Portal:
    def __init__(self, row, content): self.row, self.content, self.calls = row, content, 0
    def get_sows(self, season_type, season_year):
        self.calls += 1
        return [dict(self.row, download_url=f"https://download.fixture.invalid/{self.calls}/{self.row['sow_id']}")]
    def download_sow(self, url):
        assert "/source/" not in url
        return self.content


def _agree(kwargs, high):
    """A proof answer that agrees with the matching stub: ``high`` is its confident (task key, PR number) pairs."""
    payload = json.loads(kwargs["messages"][0]["content"])
    def verdict(task):
        proofs = [{"item": e["item"], "quote": e["title"], "reason": f"PR {e['number']} implements {task['task_key']}."}
                  for e in payload["evidence"] if (task["task_key"], e.get("number")) in high]
        return {"task_key": task["task_key"], "verdict": "proven" if proofs else "partly", "proofs": proofs}
    return SimpleNamespace(content=[SimpleNamespace(type="tool_use", name="sow_proof",
        input={"verdicts": [verdict(t) for t in payload["tasks"]]})])


class _Messages:
    def __init__(self, number, repo, confidence="high"):
        self.number, self.repo, self.calls, self.confidence = number, repo, [], confidence
    def create(self, **kwargs):
        name = kwargs["tools"][0]["name"]
        if name == "sow_proof":
            return _agree(kwargs, {("API-1", self.number)} if self.confidence == "high" else set())
        self.calls.append(kwargs)
        if name == "sow_breakdown":
            citation="Section API: deliver dashboard @alex."
            assignment={"user_pk":None,"username":"alex","source_text":citation,"source_ref":"Section API"}
            task = {"task_key":"API-1","title":"Deliver dashboard","description":"Ship dashboard.",
                    "acceptance_criteria":"Dashboard serves project data.","deliverable_type":"code","milestone":"API",
                    "due_date":"2026-11-20","due_date_source":"stated","source_ref":"Section API","assignees":[assignment]}
            second = {**task,"task_key":"DOC-2","title":"Write dashboard guide","description":"Document the API.",
                      "acceptance_criteria":"The API guide is complete.","source_ref":"Section API","assignees":[assignment]}
            value = {"tasks":[task,second],"warnings":[]}
            tool = "sow_breakdown"
        else:
            value = {"matches":[{"task_key":"API-1","pr_number":self.number,"repository":self.repo,
                     "confidence":self.confidence,"reason":"PR title and merged commit implement the API."}],
                     "completion":[{"task_key":"API-1","completion":"done",
                                     "rationale":"Merged implementation covers acceptance criteria."}]}
            tool = "sow_match"
        return SimpleNamespace(content=[SimpleNamespace(type="tool_use",name=tool,input=value)])


class _Claude:
    def __init__(self, number, repo): self.messages = _Messages(number, repo)
    def require_model(self): return "recorded-stub-model"
    def client(self): return self


def _seed(url, project_pk, repo, number, as_of):
    source_run = f"source-{uuid4()}"
    org = f"org-{project_pk}"
    with psycopg.connect(url) as conn:
        conn.execute("""INSERT INTO horizon_gt_features.projects
          (project_pk,season_type,season_year,name,gitea_org,friendly_name,window_start,window_end,archived,retrieved_at)
          VALUES (%s,'FALL',2026,'Synthetic',%s,'Synthetic',DATE '2026-08-31',DATE '2026-12-11',FALSE,now())""", (project_pk,org))
        conn.execute("""INSERT INTO horizon_gt_features.project_members
          (project_pk,authentik_user_pk,username,email,display_name,roles,role_titles,tenure_semesters,role_mapping_version,retrieved_at)
          VALUES (%s,'user-100','alex','private@example.invalid','Alex',ARRAY['engineer'],%s,1,'fixture',now())""", (project_pk,Jsonb({})))
        conn.execute("""INSERT INTO horizon_gt_features.project_members
          (project_pk,authentik_user_pk,username,email,display_name,roles,role_titles,tenure_semesters,role_mapping_version,retrieved_at)
          VALUES (%s,'user-200','future','future@example.invalid','Future',ARRAY['engineer'],%s,1,'fixture',now())""", (project_pk,Jsonb({})))
        conn.execute("""INSERT INTO horizon_gt_features.project_repositories
          (project_pk,organization,repository,default_branch,retrieved_at) VALUES (%s,%s,%s,'main',now())""", (project_pk,org,repo))
        conn.execute("""INSERT INTO horizon_gt_features.pipeline_runs
          (run_id,status,organization,repository,default_branch,source_commit_sha,source_retrieved_at,files_tracked,
           files_captured,files_skipped_binary,files_empty,files_failed,roster_source,roster_retrieved_at,completed_at)
          VALUES (%s,'complete',%s,%s,'main','sha',%s,0,0,0,0,0,'fixture',%s,%s)""",
          (source_run,org,repo,as_of,as_of,as_of))
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests
          (organization,repository,number,title,body,author_login,author_pk,state,merged,created_at,merged_at,closed_at,
           base_branch,head_branch,html_url,retrieved_at)
          VALUES (%s,%s,%s,'Implement dashboard',%s,'alex',NULL,'closed',TRUE,
            TIMESTAMPTZ '2026-10-01 12:00:00+00',%s,%s,'main','feature',%s,%s)""",
          (org,repo,number,"b"*1601,as_of,as_of,f"https://gitea.fixture.invalid/{org}/{repo}/pulls/{number}",as_of))
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests
          (organization,repository,number,title,body,author_login,author_pk,state,merged,created_at,merged_at,closed_at,
           base_branch,head_branch,html_url,retrieved_at)
          VALUES (%s,%s,84,'Future merge','future body','alex',NULL,'closed',TRUE,
            TIMESTAMPTZ '2026-10-02 12:00:00+00',%s,%s,'main','future-merge',%s,%s),
          (%s,%s,85,'Future PR','future body','alex',NULL,'open',FALSE,
            TIMESTAMPTZ '2026-11-15 12:00:00+00',NULL,NULL,'main','future-pr',%s,%s)""",
          (org,repo,as_of.replace(day=15),as_of.replace(day=15),f"https://gitea.fixture.invalid/{org}/{repo}/pulls/84",as_of,
           org,repo,f"https://gitea.fixture.invalid/{org}/{repo}/pulls/85",as_of))
        extra_prs=[(org,repo,n,f"https://gitea.fixture.invalid/{org}/{repo}/pulls/{n}",as_of)
                   for n in range(1,153) if n not in {83,84,85}]
        conn.cursor().executemany("""INSERT INTO horizon_gt_features.gitea_pull_requests
          (organization,repository,number,title,body,author_login,author_pk,state,merged,created_at,merged_at,closed_at,
           base_branch,head_branch,html_url,retrieved_at)
          VALUES (%s,%s,%s,'Synthetic open PR','open evidence','alex',NULL,'open',FALSE,
            TIMESTAMPTZ '2026-10-03 12:00:00+00',NULL,NULL,'main','other',%s,%s)""", extra_prs)
        conn.execute("""INSERT INTO horizon_gt_features.pr_linked_commit_messages
          (dagster_run_id,organization,repository,pull_request_number,commit_sha,author_name,author_email,authentik_user_pk,
           identity_resolution,candidate_count,committed_at,message)
          VALUES (%s,%s,%s,%s,'sha','raw author','raw@example.invalid','user-100','directory_email',1,%s,
          %s)""", (source_run,org,repo,number,as_of,"m"*350))
        conn.execute("""INSERT INTO horizon_gt_features.pr_linked_commit_messages
          (dagster_run_id,organization,repository,pull_request_number,commit_sha,author_name,author_email,authentik_user_pk,
           identity_resolution,candidate_count,committed_at,message)
          VALUES (%s,%s,%s,%s,'future-sha','raw future author','future@example.invalid','user-200','directory_email',1,%s,
          'Future evidence must not enter an as-of snapshot')""", (source_run,org,repo,number,as_of.replace(day=15),))
    return org, source_run


def _context(run_id): return SimpleNamespace(run=SimpleNamespace(run_id=run_id),add_output_metadata=lambda _m:None)


def test_actual_parsed_t53_tasks_feed_matches_and_status_transactionally():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    PostgresResource(database_url=url).ensure_schema()
    project_pk, repo, number = f"t54-{uuid4()}", f"repo-{uuid4().hex[:8]}", 83
    as_of = datetime(2026,11,14,17,tzinfo=timezone.utc)
    org,source_run=_seed(url,project_pk,repo,number,as_of)
    body="Section API: deliver dashboard @alex."
    content=_pdf(body); sow_id=f"sow-{uuid4()}"
    document={"sow_id":sow_id,"project_pk":project_pk,"season_type":"FALL","season_year":2026,
       "file_name":"synthetic.pdf","content_type":"application/pdf","sha256":hashlib.sha256(content).hexdigest(),
       "size_bytes":len(content),"uploaded_by":"uploader","uploaded_at":as_of,"download_url":"https://download.fixture.invalid/source"}
    old_breakdown_id=uuid4()
    with psycopg.connect(url) as conn:
        conn.execute("""INSERT INTO horizon_projects.sow_documents
          (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,
           uploaded_at,retrieved_at,is_current)
          VALUES (%s,%s,'FALL',2026,%s,'application/pdf',%s,'uploader',%s,%s,true)""",
          (sow_id,project_pk,document["file_name"],document["sha256"],as_of,as_of))
        conn.execute("""INSERT INTO horizon_projects.sow_breakdowns
          (breakdown_id,sow_id,sha256,model,prompt_version,raw_output,status)
          VALUES (%s,%s,%s,'historical-stub','sow-breakdown-v1',
            '{"tasks":[],"warnings":["private v1 history fixture"]}'::jsonb,'complete')""",
          (old_breakdown_id,sow_id,document["sha256"]))
        conn.execute("""INSERT INTO horizon_projects.sow_tasks
          (breakdown_id,project_pk,task_key,title,description,acceptance_criteria,
           deliverable_type,due_date_source,source_ref,sort_order)
          VALUES (%s,%s,'OLD-V1','Old prompt generation','Historical fixture','Retained history',
                  'other','none','Section prior generation',1)""",(old_breakdown_id,project_pk))
    portal,claude=_Portal(document,content),_Claude(number,repo)
    resources={"postgres":PostgresResource(database_url=url),"peopleportal":portal,"breakdown_client":claude}
    run_config={"ops":{"horizon_projects__sow_documents":{"config":{"season_type":"FALL","season_year":2026}},
        "horizon_projects__project_run":{"config":{"season_type":"FALL","season_year":2026,"as_of":as_of.isoformat()}}}}
    with DagsterInstance.ephemeral() as instance:
        result=materialize(ASSETS,resources=resources,run_config=run_config,instance=instance,raise_on_error=False)
    assert result.success,result.all_events
    run_id=result.run_id
    with psycopg.connect(url) as conn:
        generations=conn.execute("""SELECT b.prompt_version,count(DISTINCT b.breakdown_id),count(t.task_id)
          FROM horizon_projects.sow_breakdowns b LEFT JOIN horizon_projects.sow_tasks t USING(breakdown_id)
          WHERE b.sow_id=%s AND b.sha256=%s AND b.status='complete'
          GROUP BY b.prompt_version ORDER BY b.prompt_version""",(sow_id,document["sha256"])).fetchall()
        assert generations==[("sow-breakdown-v1",1,1),(PROMPT_VERSION,1,2)]
        assert conn.execute("SELECT task_key FROM horizon_projects.sow_tasks WHERE breakdown_id=%s",
                            (old_breakdown_id,)).fetchone()==("OLD-V1",)
        first_selected=_selected_tasks(conn,result.output_for_node("horizon_projects__project_run"))
        assert [task["task_key"] for task in first_selected]==["API-1","DOC-2"]
    first_breakdown_calls=len([call for call in claude.messages.calls if call["tools"][0]["name"]=="sow_breakdown"])
    assert first_breakdown_calls==2  # The short plan receives one teaching-week coverage retry.
    with DagsterInstance.ephemeral() as repeat_instance:
        cached_result=materialize(ASSETS,resources=resources,run_config=run_config,
                                  instance=repeat_instance,raise_on_error=False)
    assert cached_result.success,cached_result.all_events
    assert len([call for call in claude.messages.calls if call["tools"][0]["name"]=="sow_breakdown"])==first_breakdown_calls
    cached_task_event=next(event for event in cached_result.get_asset_materialization_events()
                           if event.asset_key.to_user_string()=="horizon_projects/sow_tasks")
    cached_metadata=cached_task_event.event_specific_data.materialization.metadata
    assert cached_metadata["cached_sha_prompt_matches"].value==1
    assert cached_metadata["newly_inserted_tasks"].value==0
    assert cached_metadata["tasks"].value==2
    with psycopg.connect(url) as conn:
        repeat_selected=_selected_tasks(conn,cached_result.output_for_node("horizon_projects__project_run"))
        assert [task["task_key"] for task in repeat_selected]==["API-1","DOC-2"]
        generations=conn.execute("""SELECT prompt_version,count(DISTINCT breakdown_id)
          FROM horizon_projects.sow_breakdowns WHERE sow_id=%s GROUP BY prompt_version ORDER BY prompt_version""",
          (sow_id,)).fetchall()
        assert generations==[("sow-breakdown-v1",1),(PROMPT_VERSION,1)]
    # T5.4 judgment cache: the repeat run asked the model nothing and linked exactly the same pairs.
    assert len([c for c in claude.messages.calls if c["tools"][0]["name"]=="sow_match"])==2
    cached_match_event=next(event for event in cached_result.get_asset_materialization_events()
                            if event.asset_key.to_user_string()=="horizon_projects/sow_task_matches")
    cached_match_metadata=cached_match_event.event_specific_data.materialization.metadata
    assert cached_match_metadata["model_calls"].value==0
    assert cached_match_metadata["cache_hit_rate"].value==1.0
    assert cached_match_metadata["cached_pairs"].value==302 and cached_match_metadata["judged_prs"].value==0
    with psycopg.connect(url) as conn:
        def run_links(rid):
            return conn.execute("""SELECT task_id,organization,repository,pr_number,confidence,reason
              FROM horizon_projects.sow_task_matches WHERE run_id=%s ORDER BY 1,2,3,4""",(rid,)).fetchall()
        assert run_links(run_id)==run_links(cached_result.run_id) and len(run_links(run_id))==1
        judgments=conn.execute("""SELECT count(*),count(*) FILTER (WHERE matched),array_agg(DISTINCT answered_model),
            array_agg(DISTINCT evidence_kind),array_agg(DISTINCT judged_run_id)
          FROM horizon_projects.sow_match_judgments WHERE evidence_id LIKE %s""",(f"{org}/{repo}#%",)).fetchone()
        assert judgments==(302,1,["recorded-stub-model"],["pull_request"],[run_id])
    print(f"T5.3/T5.4 version cache: run={run_id}; v2_cached_run={cached_result.run_id}; "
          f"old_v1_retained=1; v2_task_keys=API-1,DOC-2; v2_second_run_model_calls=0")
    matching_payload=result.output_for_node("horizon_projects__sow_task_matches")
    prior_record=result.output_for_node("horizon_projects__project_run")
    # A true subset rerun must not accept matching IO from another run even
    # when both runs select the same project, source snapshot and task set.
    foreign_run_id=str(uuid4())
    with psycopg.connect(url) as conn:
        conn.execute("""INSERT INTO horizon_projects.project_runs(run_id,season_type,season_year,as_of,source_runs,status)
          VALUES(%s,%s,%s,%s,%s,'running')""",
          (foreign_run_id,prior_record.season_type,prior_record.season_year,prior_record.as_of,
           Jsonb(prior_record.source_runs)))
    foreign_record=ProjectRun(foreign_run_id,prior_record.season_type,prior_record.season_year,
                              prior_record.as_of,prior_record.source_runs,"running")
    with pytest.raises(Failure,match="different run/task snapshot"):
        sow_task_status.op.compute_fn.decorated_fn(_context(foreign_run_id),foreign_record,{"tasks":2},
                                                    matching_payload,PostgresResource(database_url=url))
    wrong_scope={**matching_payload,"provenance":{**matching_payload["provenance"],"task_fingerprint":"subset"}}
    with pytest.raises(Failure,match="different run/task snapshot"):
        sow_task_status.op.compute_fn.decorated_fn(_context(run_id),prior_record,{"tasks":1},wrong_scope,
                                                    PostgresResource(database_url=url))
    wrong_run={**matching_payload,"provenance":{**matching_payload["provenance"],"run_id":foreign_run_id}}
    with pytest.raises(Failure,match="different run/task snapshot"):
        sow_task_status.op.compute_fn.decorated_fn(_context(run_id),prior_record,{"tasks":2},wrong_run,
                                                    PostgresResource(database_url=url))
    wrong_matches={**matching_payload,"validated_matches":[]}
    with pytest.raises(Failure,match="does not reconcile"):
        sow_task_status.op.compute_fn.decorated_fn(_context(run_id),prior_record,{"tasks":2},wrong_matches,
                                                    PostgresResource(database_url=url))
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_status WHERE run_id=%s",(run_id,)).fetchone()[0]==2
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_matches WHERE run_id=%s",(foreign_run_id,)).fetchone()[0]==0
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_status WHERE run_id=%s",(foreign_run_id,)).fetchone()[0]==0
    missing_provenance={key:value for key,value in matching_payload.items() if key!="provenance"}
    with pytest.raises(Failure,match="different run/task snapshot"):
        sow_task_status.op.compute_fn.decorated_fn(_context(run_id),prior_record,{"tasks":2},missing_provenance,
                                                    PostgresResource(database_url=url))
    assert len([c for c in claude.messages.calls if c["tools"][0]["name"]=="sow_breakdown"])==first_breakdown_calls
    matching_calls=[c for c in claude.messages.calls if c["tools"][0]["name"]=="sow_match"][:2]
    assert len(matching_calls)==2
    materialized_matches=next(event for event in result.get_asset_materialization_events()
                              if event.asset_key.to_user_string()=="horizon_projects/sow_task_matches")
    warnings_value=materialized_matches.event_specific_data.materialization.metadata["model_warnings"].value
    assert any("invalid or ambiguous PR reference dropped" in warning for warning in warnings_value)
    batch_inputs=[json.loads(call["messages"][0]["content"]) for call in matching_calls]
    assert [len(batch["pull_requests"]) for batch in batch_inputs]==[150,1]
    by_number={p["number"]:p for batch in batch_inputs for p in batch["pull_requests"]}
    assert len(by_number)==151 and 85 not in by_number
    assert len(by_number[83]["body"])==1500
    assert len(by_number[83]["commit_messages"])==1
    assert len(by_number[83]["commit_messages"][0])==300
    assert not {"author_pk","url","created_at","as_of"}.intersection(by_number[83])
    assert all(not {"task_id","project_pk","assignee_pks","breakdown_id"}.intersection(task)
               for batch in batch_inputs for task in batch["tasks"])
    assert by_number[84]["state"]=="open" and by_number[84]["merged_at"] is None
    assert batch_inputs[1]["pull_requests"][0]["number"]==152
    with psycopg.connect(url) as conn:
        counts=conn.execute("""SELECT (SELECT count(*) FROM horizon_projects.sow_tasks t
            JOIN horizon_projects.sow_breakdowns b USING(breakdown_id)
            WHERE t.project_pk=%s AND b.prompt_version=%s),
          (SELECT count(*) FROM horizon_projects.sow_task_matches m JOIN horizon_projects.sow_tasks t USING(task_id)
            WHERE m.run_id=%s AND t.project_pk=%s),
          (SELECT count(*) FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING(task_id)
            WHERE s.run_id=%s AND t.project_pk=%s)""",
          (project_pk,PROMPT_VERSION,run_id,project_pk,run_id,project_pk)).fetchone()
        assert counts==(2,1,2)
        print(f"T5.4 actual Dagster run={run_id}; parsed_tasks={counts[0]}, matches={counts[1]}, statuses={counts[2]}")
        status=conn.execute("SELECT completion,completion_value,timeline_status,evidence_state,completed_at,owner_pks FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING(task_id) WHERE s.run_id=%s AND t.project_pk=%s AND t.task_key='API-1'",(run_id,project_pk)).fetchone()
        # Completion is derived: a high-confidence match merged as of the run makes the task done.
        assert status==("done",1.0,"done","supported",as_of,["user-100"])
        unfinished=conn.execute("SELECT completion,timeline_status,evidence_state,owner_pks FROM horizon_projects.sow_task_status s JOIN horizon_projects.sow_tasks t USING(task_id) WHERE s.run_id=%s AND t.project_pk=%s AND t.task_key='DOC-2'",(run_id,project_pk)).fetchone()
        assert unfinished==("not_done","not_started","none",["user-100"])
        assert conn.execute("SELECT status FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,)).fetchone()[0]=="running"
        task_id=conn.execute("SELECT task_id FROM horizon_projects.sow_tasks WHERE project_pk=%s AND task_key='API-1'",(project_pk,)).fetchone()[0]
    with psycopg.connect(url) as conn:
        run_row=conn.execute("SELECT as_of,source_runs FROM horizon_projects.project_runs WHERE run_id=%s",(run_id,)).fetchone()
    record=ProjectRun(run_id,"FALL",2026,run_row[0],dict(run_row[1]),"running")
    from pipeline.checks import sow_matches_integrity, sow_status_integrity
    postgres=PostgresResource(database_url=url)
    match_check=sow_matches_integrity.op.compute_fn.decorated_fn(_context(run_id),{"matches":1},record,postgres)
    status_check=sow_status_integrity.op.compute_fn.decorated_fn(_context(run_id),{"status_rows":2},record,
        {"validated_matches":[],"completion_proposals":[]},postgres)
    assert match_check.passed and status_check.passed,(match_check.description,status_check.description)
    with psycopg.connect(url) as conn:
        override_base=uuid4().int & ~0xff
        conn.execute("""INSERT INTO horizon_projects.sow_task_overrides(override_id,task_id,completion,owner_pks,reason,set_by_pk,set_at)
          VALUES (%s,%s,'partial',ARRAY[]::text[],'older tied correction','lead',%s),
                 (%s,%s,NULL,NULL,'latest tied correction','lead',%s),
                 (%s,%s,'not_done',ARRAY[]::text[],'future correction','lead',%s)""",
          (UUID(int=override_base+1),task_id,as_of,UUID(int=override_base+2),task_id,as_of,
           UUID(int=override_base+3),task_id,as_of.replace(second=as_of.second+1)))
    # A replacement failure cannot delete previously committed matches; a repeat is idempotent.
    class _FailMatchInsert:
        def __init__(self, conn): self.conn=conn
        def execute(self, query, params=None):
            if "INSERT INTO horizon_projects.sow_task_matches" in str(query):
                raise RuntimeError("synthetic matching insert failure")
            return self.conn.execute(query,params)
    class _FailingMatchPostgres:
        def __init__(self, database_url): self.database_url=database_url
        @contextmanager
        def connect(self):
            with psycopg.connect(self.database_url) as conn: yield _FailMatchInsert(conn)
    with pytest.raises(RuntimeError,match="matching insert"):
        sow_task_matches.op.compute_fn.decorated_fn(_context(run_id),record,{"tasks":2},claude,
                                                     _FailingMatchPostgres(url))
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_matches WHERE run_id=%s",(run_id,)).fetchone()[0]==1
    replay_match=sow_task_matches.op.compute_fn.decorated_fn(_context(run_id),record,{"tasks":2},claude,postgres)
    assert replay_match["matches"]==1
    # A later status-row fault rolls back every row in that asset transaction.
    with psycopg.connect(url) as conn:
        selected_task_count=len(_selected_tasks(conn,record))
    match_input=replay_match
    class _FailSecondInsert:
        def __init__(self, conn): self.conn,self.inserts=conn,0
        def execute(self, query, params=None):
            if "INSERT INTO horizon_projects.sow_task_status" in str(query):
                self.inserts+=1
                if self.inserts==2: raise RuntimeError("synthetic later-row failure")
            return self.conn.execute(query,params)
    class _FailingPostgres:
        def __init__(self, database_url): self.database_url=database_url
        @contextmanager
        def connect(self):
            with psycopg.connect(self.database_url) as conn: yield _FailSecondInsert(conn)
    with pytest.raises(RuntimeError,match="later-row"):
        sow_task_status.op.compute_fn.decorated_fn(_context(run_id),record,{"tasks":2},match_input,
                                                    _FailingPostgres(url))
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_status WHERE run_id=%s",(run_id,)).fetchone()[0]==2
    replay=sow_task_status.op.compute_fn.decorated_fn(_context(run_id),record,{"tasks":2},match_input,PostgresResource(database_url=url))
    assert replay["status_rows"]==selected_task_count
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_status WHERE run_id=%s",(run_id,)).fetchone()[0]==selected_task_count
        rationale=conn.execute("SELECT rationale FROM horizon_projects.sow_task_status WHERE run_id=%s AND task_id=%s",(run_id,task_id)).fetchone()[0]
        assert "latest tied correction" in rationale and "future correction" not in rationale
        conn.execute("UPDATE horizon_projects.project_runs SET status='computed' WHERE run_id=%s",(run_id,))
    with pytest.raises(Exception,match="not mutable"):
        sow_task_status.op.compute_fn.decorated_fn(_context(run_id),record,{"tasks":selected_task_count},match_input,PostgresResource(database_url=url))
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_matches WHERE run_id=%s",(run_id,)).fetchone()[0]==1
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_task_status WHERE run_id=%s",(run_id,)).fetchone()[0]==selected_task_count
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_breakdowns WHERE sow_id=%s AND prompt_version='sow-breakdown-v1'",(sow_id,)).fetchone()[0]==1
        assert conn.execute("SELECT count(*) FROM horizon_projects.sow_breakdowns WHERE sow_id=%s AND prompt_version=%s",(sow_id,PROMPT_VERSION)).fetchone()[0]==1


class _LinkMessages(_Messages):
    """Breakdown as ``_Messages``; matching links fixed (PR number -> (task key, confidence)) pairs."""

    def __init__(self, links, repo):
        super().__init__(0, repo)
        self.links = links

    def create(self, **kwargs):
        if kwargs["tools"][0]["name"] == "sow_proof":
            return _agree(kwargs, {(key, n) for n, (key, confidence) in self.links.items() if confidence == "high"})
        if kwargs["tools"][0]["name"] != "sow_match":
            return super().create(**kwargs)
        self.calls.append(kwargs)
        shown = {p["number"] for p in json.loads(kwargs["messages"][0]["content"])["pull_requests"]}
        value = {"matches": [{"task_key": key, "pr_number": number, "repository": self.repo, "confidence": confidence,
                              "reason": f"PR {number} implements {key}."}
                             for number, (key, confidence) in sorted(self.links.items()) if number in shown],
                 "completion": []}
        return SimpleNamespace(model="fallback-lite", content=[SimpleNamespace(type="tool_use", name="sow_match", input=value)])


def test_weekly_rerun_judges_only_new_or_changed_prs_and_merges_complete_tasks():
    url = os.environ["HORIZON_TEST_DATABASE_URL"]
    validate_local_test_database(url)
    PostgresResource(database_url=url).ensure_schema()
    project_pk, repo = f"t54-cache-{uuid4()}", f"repo-{uuid4().hex[:8]}"
    as_of = datetime(2026, 11, 14, 17, tzinfo=timezone.utc)
    org, _ = _seed(url, project_pk, repo, 83, as_of)
    content = _pdf("Section API: deliver dashboard @alex.")
    sow_id = f"sow-{uuid4()}"
    document = {"sow_id": sow_id, "project_pk": project_pk, "season_type": "FALL", "season_year": 2026,
                "file_name": "synthetic.pdf", "content_type": "application/pdf",
                "sha256": hashlib.sha256(content).hexdigest(), "size_bytes": len(content), "uploaded_by": "uploader",
                "uploaded_at": as_of, "download_url": "https://download.fixture.invalid/source"}
    with psycopg.connect(url) as conn:
        conn.execute("""INSERT INTO horizon_projects.sow_documents
          (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,uploaded_by_pk,
           uploaded_at,retrieved_at,is_current)
          VALUES (%s,%s,'FALL',2026,%s,'application/pdf',%s,'uploader',%s,%s,true)""",
          (sow_id, project_pk, document["file_name"], document["sha256"], as_of, as_of))
    claude = _Claude(0, repo)
    # #83 (merged) is the API; #84 is open at the first run and merges before the second.
    claude.messages = _LinkMessages({83: ("API-1", "high"), 84: ("DOC-2", "high"), 160: ("DOC-2", "low")}, repo)
    resources = {"postgres": PostgresResource(database_url=url), "peopleportal": _Portal(document, content),
                 "breakdown_client": claude}

    def weekly(run_as_of):
        run_config = {"ops": {"horizon_projects__sow_documents": {"config": {"season_type": "FALL", "season_year": 2026}},
            "horizon_projects__project_run": {"config": {"season_type": "FALL", "season_year": 2026,
                                                         "as_of": run_as_of.isoformat()}}}}
        before = len([c for c in claude.messages.calls if c["tools"][0]["name"] == "sow_match"])
        with DagsterInstance.ephemeral() as instance:
            result = materialize(ASSETS, resources=resources, run_config=run_config, instance=instance,
                                 raise_on_error=False)
        assert result.success, result.all_events
        calls = [c for c in claude.messages.calls if c["tools"][0]["name"] == "sow_match"][before:]
        shown = [sorted(p["number"] for p in json.loads(c["messages"][0]["content"])["pull_requests"]) for c in calls]
        with psycopg.connect(url) as conn:
            rows = conn.execute("""SELECT t.task_key,m.pr_number,m.confidence,m.reason
              FROM horizon_projects.sow_task_matches m JOIN horizon_projects.sow_tasks t USING (task_id)
              WHERE m.run_id=%s AND t.project_pk=%s ORDER BY 1,2""", (result.run_id, project_pk)).fetchall()
            status = dict(conn.execute("""SELECT t.task_key,s.completion FROM horizon_projects.sow_task_status s
              JOIN horizon_projects.sow_tasks t USING (task_id) WHERE s.run_id=%s AND t.project_pk=%s""",
              (result.run_id, project_pk)).fetchall())
        return result, shown, rows, status

    first, shown, first_rows, status = weekly(as_of)
    assert [len(batch) for batch in shown] == [150, 1]
    assert [(k, n, c) for k, n, c, _ in first_rows] == [("API-1", 83, "high"), ("DOC-2", 84, "high")]
    assert status == {"API-1": "done", "DOC-2": "partial"}  # #84 is still open as of the first run
    with psycopg.connect(url) as conn:
        conn.execute("""INSERT INTO horizon_gt_features.gitea_pull_requests
          (organization,repository,number,title,body,author_login,author_pk,state,merged,created_at,merged_at,closed_at,
           base_branch,head_branch,html_url,retrieved_at)
          VALUES (%s,%s,160,'Guide draft','docs','alex',NULL,'open',FALSE,TIMESTAMPTZ '2026-11-15 13:00:00+00',
            NULL,NULL,'main','guide',%s,now())""", (org, repo, f"https://gitea.fixture.invalid/{org}/{repo}/pulls/160"))
        stored = conn.execute("SELECT count(*) FROM horizon_projects.sow_match_judgments WHERE evidence_id LIKE %s",
                              (f"{org}/{repo}#%",)).fetchone()[0]
    assert stored == 302

    # A week later: #85 and #160 are new, #83 gained a commit (content changed), #84 merged (state only).
    second, shown, second_rows, status = weekly(as_of + timedelta(days=2))
    assert shown == [[83, 85, 160]]
    by_pair = {(k, n): (c, r) for k, n, c, r in second_rows}
    assert by_pair[("DOC-2", 84)] == dict(((k, n), (c, r)) for k, n, c, r in first_rows)[("DOC-2", 84)]
    assert set(by_pair) == {("API-1", 83), ("DOC-2", 84), ("DOC-2", 160)}
    assert status == {"API-1": "done", "DOC-2": "done"}  # #84 merged: no model call needed
    event = next(e for e in second.get_asset_materialization_events()
                 if e.asset_key.to_user_string() == "horizon_projects/sow_task_matches")
    metadata = event.event_specific_data.materialization.metadata
    # Matching, proof, and one second look for each of the two unproven tasks.
    assert metadata["model_calls"].value == 4 and metadata["judged_prs"].value == 3
    assert metadata["judged_pairs"].value == 6 and metadata["cached_pairs"].value == 302 - 2
    with psycopg.connect(url) as conn:
        answered = conn.execute("""SELECT judged_run_id,answered_model,requested_model,count(*)
          FROM horizon_projects.sow_match_judgments WHERE evidence_id LIKE %s GROUP BY 1,2,3 ORDER BY 4 DESC""",
          (f"{org}/{repo}#%",)).fetchall()
    assert answered == [(first.run_id, "fallback-lite", "recorded-stub-model", 302),
                        (second.run_id, "fallback-lite", "recorded-stub-model", 6)]

    # Inputs unchanged since the second run: no call, identical links.
    third, shown, third_rows, status = weekly(as_of + timedelta(days=2, hours=1))
    assert shown == [] and third_rows == second_rows and status == {"API-1": "done", "DOC-2": "done"}

    # A person's answer: listed by project, taught to later runs, and scored against Horizon's own answer.
    from scripts import corrections
    with psycopg.connect(url) as conn:
        conn.execute("UPDATE horizon_projects.project_runs SET status='published' WHERE run_id=%s", (first.run_id,))
        conn.execute("DELETE FROM horizon_projects.project_runs WHERE run_id<>%s AND status='published' AND as_of>%s",
                     (first.run_id, as_of))
        answers = {r["task_key"]: r["horizon"] for r in corrections.tasks(conn, org)}
        # #84 merged after the first run, so its own answer for that run stays "partial".
        assert answers == {"API-1": "done", "DOC-2": "partial"}
        with pytest.raises(ValueError, match="No single task"):
            corrections.record(conn, org, "NOPE", "done", "a reason with words", "yash")
        with pytest.raises(ValueError, match="reason"):
            corrections.record(conn, org, "DOC-2", "done", "yes", "yash")
        assert corrections.record(conn, org, "doc-2", "done", "The guide was handed over as a PDF.", "yash").endswith("partial -> done")
        now = conn.execute("SELECT clock_timestamp()").fetchone()[0]
        assert [entry["reason"] for entry in load_lessons(conn, now) if entry["title"] == "Write dashboard guide"
                and "PDF" in entry["reason"]] == ["The guide was handed over as a PDF."]
        assert not [entry for entry in load_lessons(conn, as_of) if "PDF" in entry["reason"]]  # not known back then
        assert corrections.score(corrections.tasks(conn, org))[-1] == "All projects: 0 of 1 right (0%)"
        with conn.transaction(force_rollback=True):
            corrections.record(conn, org, "write dashboard guide", "done", "The guide was presented in person only.", "yash", outside=True)
            later = conn.execute("SELECT clock_timestamp()").fetchone()[0]
            assert not [entry for entry in load_lessons(conn, later) if entry["title"] == "Write dashboard guide"
                        and ("PDF" in entry["reason"] or "person only" in entry["reason"])]
            assert "Nobody" in corrections.score(corrections.tasks(conn, org))[0]
        with conn.transaction(force_rollback=True):  # one answer closes a delivered project, keeping earlier answers
            conn.execute("DELETE FROM horizon_projects.sow_task_overrides WHERE reason LIKE '%as a PDF%'")
            assert len(corrections.finish(conn, org, "Delivered and accepted by the sponsor.", "yash")) == 1
            assert {r["task_key"]: r["person"] for r in corrections.tasks(conn, org)} == {"API-1": None, "DOC-2": "done"}
            assert corrections.finish(conn, org, "Delivered and accepted by the sponsor.", "yash") == []
        assert corrections.rejudge(conn, org) > 0
        left = conn.execute("""SELECT count(*) FROM horizon_projects.sow_match_judgments WHERE evidence_id LIKE %s AND matched""",
                            (f"{org}/{repo}#%",)).fetchone()[0]
        assert left == 2  # both API-1 judgments (before and after #83 changed) are kept
        conn.rollback()
