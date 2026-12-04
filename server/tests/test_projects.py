"""Registered PostgreSQL acceptance for the async project read adapter."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from uuid import UUID

import psycopg
import pytest
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from app.projects import ProjectSummary
from pipeline.projects.read_models import ProjectDetailDocument, ProjectTimelineDocument


PROJECTS = "/api/v1/projects"
DETAIL = {
    "activity": None,
    "runId": "project-run-current",
    "asOf": "2026-11-01T12:00:00Z",
    "projectPk": "project-a",
    "friendlyName": "Albatross",
    "metrics": {
        "weeks": ["2026-10-26"],
        "series": {"prs_merged": [1], "median_time_to_first_review_hours": [None]},
        "labels": {
            "prs_merged": "PRs merged",
            "median_time_to_first_review_hours": "Median first review",
        },
        "units": {"prs_merged": "PRs", "median_time_to_first_review_hours": "hours"},
    },
    "ownership": {
        "busFactor50": None,
        "topOwnerShare": None,
        "activeContributors": 0,
        "teamSizeEngineering": 0,
        "unresolvedIdentityShare": None,
    },
    "health": {
        "rubricVersion": "project-health-v1",
        "reportingWeek": "2026-10-26",
        "score": None,
        "status": "insufficient_data",
        "coverage": 0.0,
        "dimensions": [
            {
                "key": "quality",
                "weight": 15,
                "score": None,
                "missingReason": "no_eligible_lines",
                "measures": [
                    {
                        "key": "sample_context",
                        "direction": "context",
                        "value": None,
                        "band": None,
                        "score": None,
                        "skippedReason": "context_only",
                    },
                    {
                        "key": "missing_source",
                        "direction": "unavailable",
                        "value": None,
                        "band": None,
                        "score": None,
                        "skippedReason": "no_source",
                    },
                ],
            }
        ],
    },
    "riskFlags": [
        {
            "key": "unresolved_identities",
            "severity": "info",
            "message": "Identity coverage is incomplete.",
            "evidence": {"unresolvedIdentityShare": None},
        }
    ],
    "findings": [
        {
            "findingId": "finding-1",
            "type": "milestone_risk",
            "severity": "warning",
            "summary": "A milestone has a risk.",
            "taskKeys": ["M1-T1"],
            "prRefs": [{"repository": "acme/widget", "number": 41}],
            "reviewStatus": "open",
        }
    ],
}
TIMELINE = {
    "runId": "project-run-current",
    "asOf": "2026-11-01T12:00:00Z",
    "projectPk": "project-a",
    "sow": None,
    "progress": {
        "total": 0,
        "done": 0,
        "partial": 0,
        "notStarted": 0,
        "overdue": 0,
        "percentComplete": 0.0,
    },
    "tasks": [],
}


@pytest.fixture
def project_publications(database_url):
    as_of = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "DELETE FROM horizon_api.project_summaries WHERE run_id LIKE 'project-run-%'"
        )
        conn.execute(
            "DELETE FROM horizon_api.project_detail WHERE run_id LIKE 'project-run-%'"
        )
        conn.execute(
            "DELETE FROM horizon_api.project_sow_timeline WHERE run_id LIKE 'project-run-%'"
        )
        conn.execute(
            "DELETE FROM horizon_api.publication_runs WHERE domain='projects' AND run_id LIKE 'project-run-%'"
        )
        conn.execute(
            """INSERT INTO horizon_api.publication_runs
               (domain,run_id,season_type,season_year,as_of,published_at)
               VALUES ('projects','project-run-current','FALL',2026,%s,%s),
                      ('projects','project-run-old','FALL',2026,%s,%s),
                      ('projects','project-run-latest','SPRING',2027,%s,%s),
                      ('projects','project-run-empty','FALL',2026,%s,%s)""",
            (
                as_of,
                as_of,
                as_of + timedelta(minutes=1),
                as_of + timedelta(minutes=1),
                as_of - timedelta(days=7),
                as_of - timedelta(days=7),
                as_of,
                as_of,
            ),
        )
        conn.execute(
            """INSERT INTO horizon_api.publications
               (domain,season_type,season_year,run_id,as_of,published_at)
               VALUES ('projects','FALL',2026,'project-run-current',%s,%s),
                      ('projects','SPRING',2027,'project-run-latest',%s,%s)
               ON CONFLICT (domain,season_type,season_year) DO UPDATE
                 SET run_id=EXCLUDED.run_id,as_of=EXCLUDED.as_of,published_at=EXCLUDED.published_at""",
            (as_of, as_of, as_of, as_of),
        )
        for run_id, season, year, when, percent in (
            ("project-run-old", "FALL", 2026, as_of - timedelta(days=7), 0.25),
            ("project-run-current", "FALL", 2026, as_of, 0.5),
            ("project-run-latest", "SPRING", 2027, as_of, 0.75),
        ):
            conn.execute(
                """INSERT INTO horizon_api.project_summaries
                (run_id,season_type,season_year,as_of,project_pk,friendly_name,window_start,
                 window_end,has_sow,tasks_total,tasks_due,tasks_done,tasks_partial,tasks_overdue,
                 percent_complete,risk_counts,member_pks,leadership_pks)
                VALUES (%s,%s,%s,%s,'project-a','Albatross','2026-08-31','2026-12-11',true,
                        2,2,1,0,1,%s,'{"info":0,"warning":1,"critical":0}',ARRAY['private-member'],ARRAY['private-lead'])""",
                (run_id, season, year, when, percent),
            )
        conn.execute(
            "INSERT INTO horizon_api.project_detail VALUES (%s,'project-a',%s)",
            ("project-run-current", Jsonb(DETAIL)),
        )
        conn.execute(
            "INSERT INTO horizon_api.project_sow_timeline VALUES (%s,'project-a',%s)",
            ("project-run-current", Jsonb(TIMELINE)),
        )
    return as_of


def test_project_selection_public_models_and_pagination(
    api, database_url, project_publications
):
    client, _ = api
    current = client.get(PROJECTS + "?season=FALL-2026&limit=1&offset=0")
    assert current.status_code == 200, current.text
    body = current.json()
    assert body["meta"]["runId"] == "project-run-current"
    assert body["meta"]["isFinal"] is False
    assert body["page"] == {"limit": 1, "offset": 0, "total": 1}
    assert body["data"][0]["percentComplete"] == 0.5
    assert set(body["data"][0]) == {
        "projectPk",
        "friendlyName",
        "windowStart",
        "windowEnd",
        "hasSow",
        "tasksTotal",
        "tasksDue",
        "tasksDone",
        "tasksPartial",
        "tasksOverdue",
        "percentComplete",
        "riskCounts",
    }
    assert "memberPks" not in body["data"][0]
    historical = client.get(PROJECTS + "?season=FALL-2026&run=project-run-old")
    assert historical.status_code == 200
    assert historical.json()["data"][0]["percentComplete"] == 0.25
    empty = client.get(PROJECTS + "?season=FALL-2026&run=project-run-empty")
    assert empty.status_code == 200
    assert empty.json()["data"] == []
    assert empty.json()["page"]["total"] == 0
    latest = client.get(PROJECTS)
    assert latest.status_code == 200
    assert latest.json()["meta"]["runId"] == "project-run-latest"
    assert client.get(PROJECTS + "?season=FALL-2026&run=final").status_code == 404
    assert client.get(PROJECTS + "?season=FALL-2026&run=latest").status_code == 404
    assert client.get(PROJECTS + "?season=FALL-2026&run=unpublished").status_code == 404
    assert (
        client.get(PROJECTS + "/project-a/history").json()["meta"]["runId"]
        == "project-run-latest"
    )
    with psycopg.connect(database_url) as conn:
        conn.execute("DELETE FROM horizon_api.publications WHERE domain='projects'")
    historical_without_pointer = client.get(
        PROJECTS + "?season=FALL-2026&run=project-run-old"
    )
    assert historical_without_pointer.status_code == 200
    assert historical_without_pointer.json()["meta"]["runId"] == "project-run-old"


def test_nullable_active_contributor_contract_survives_real_api(api, database_url, project_publications):
    client, app = api
    null_detail = deepcopy(DETAIL)
    null_detail["ownership"]["activeContributors"] = None
    with psycopg.connect(database_url) as conn:
        conn.execute("UPDATE horizon_api.project_detail SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'", (Jsonb(null_detail),))
    app.state.publication_cache.entries.clear()
    missing = client.get(PROJECTS + "/project-a?season=FALL-2026")
    assert missing.status_code == 200, missing.text
    assert missing.json()["data"]["detail"]["ownership"]["activeContributors"] is None

    observed_zero = deepcopy(DETAIL)
    observed_zero["ownership"]["activeContributors"] = 0
    with psycopg.connect(database_url) as conn:
        conn.execute("UPDATE horizon_api.project_detail SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'", (Jsonb(observed_zero),))
    app.state.publication_cache.entries.clear()
    zero = client.get(PROJECTS + "/project-a?season=FALL-2026")
    assert zero.status_code == 200 and zero.json()["data"]["detail"]["ownership"]["activeContributors"] == 0

    for invalid in (True, -1):
        bad_detail = deepcopy(DETAIL)
        bad_detail["ownership"]["activeContributors"] = invalid
        with psycopg.connect(database_url) as conn:
            conn.execute("UPDATE horizon_api.project_detail SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'", (Jsonb(bad_detail),))
        app.state.publication_cache.entries.clear()
        assert client.get(PROJECTS + "/project-a?season=FALL-2026").status_code == 503


def test_project_detail_unknown_and_conditional_validation(api, project_publications):
    client, _ = api
    response = client.get(PROJECTS + "/project-a?season=FALL-2026")
    assert response.status_code == 200
    data = response.json()["data"]
    assert isinstance(data, dict), response.text
    assert data["summary"]["projectPk"] == "project-a"
    assert data["detail"] == DETAIL
    assert "memberPks" not in data["summary"]
    assert client.get(PROJECTS + "/missing?season=FALL-2026").status_code == 404
    assert (
        client.get(
            PROJECTS + "/missing?season=FALL-2026", headers={"If-None-Match": "*"}
        ).status_code
        == 404
    )
    cached = client.get(PROJECTS + "?season=FALL-2026")
    conditional = client.get(
        PROJECTS + "?season=FALL-2026",
        headers={"If-None-Match": cached.headers["etag"]},
    )
    assert conditional.status_code == 304
    assert conditional.content == b""


def test_current_pointer_and_published_at_metadata_are_rechecked_on_warm_cache(
    api, database_url, project_publications
):
    client, _ = api
    path = PROJECTS + "?season=FALL-2026"
    first = client.get(path)
    assert first.status_code == 200
    assert first.json()["meta"]["runId"] == "project-run-current"
    assert first.json()["meta"]["stale"] is True
    with psycopg.connect(database_url) as conn:
        conn.execute(
            """UPDATE horizon_api.publications SET run_id='project-run-old',as_of=%s,published_at=%s
               WHERE domain='projects' AND season_type='FALL' AND season_year=2026""",
            (
                project_publications - timedelta(days=7),
                datetime.now(timezone.utc) - timedelta(days=1),
            ),
        )
        conn.execute(
            "UPDATE horizon_api.publication_runs SET published_at=%s WHERE domain='projects' AND run_id='project-run-old'",
            (datetime.now(timezone.utc) - timedelta(days=1),),
        )
    moved = client.get(path, headers={"If-None-Match": first.headers["etag"]})
    assert moved.status_code == 200
    assert moved.json()["meta"]["runId"] == "project-run-old"
    assert moved.json()["meta"]["stale"] is False
    assert moved.headers["etag"] != first.headers["etag"]
    boundary = datetime.now(timezone.utc) - timedelta(days=8) + timedelta(seconds=1)
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "UPDATE horizon_api.publication_runs SET published_at=%s WHERE domain='projects' AND run_id='project-run-old'",
            (boundary,),
        )
    before_boundary = client.get(path)
    assert before_boundary.json()["meta"]["stale"] is False
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "UPDATE horizon_api.publication_runs SET published_at=%s WHERE domain='projects' AND run_id='project-run-old'",
            (boundary - timedelta(seconds=2),),
        )
    after_boundary = client.get(path)
    assert after_boundary.json()["meta"]["stale"] is True
    assert after_boundary.headers["etag"] != before_boundary.headers["etag"]


def test_project_list_and_detail_resolve_on_every_warm_and_conditional_request(
    api, project_publications, monkeypatch
):
    client, _ = api
    from app.db import ReadDatabase

    counts = {}
    original_fetch = ReadDatabase.fetch

    async def counted_fetch(self, connection, query, params=()):
        counts[query] = counts.get(query, 0) + 1
        return await original_fetch(self, connection, query, params)

    monkeypatch.setattr(ReadDatabase, "fetch", counted_fetch)
    list_path = PROJECTS + "?season=FALL-2026"
    first = client.get(list_path)
    assert first.status_code == 200
    assert counts == {"project_publication": 1, "project_list": 1}
    assert (
        client.get(
            list_path, headers={"If-None-Match": first.headers["etag"]}
        ).status_code
        == 304
    )
    assert counts == {"project_publication": 2, "project_list": 1}
    detail_path = PROJECTS + "/project-a?season=FALL-2026"
    assert client.get(detail_path).status_code == 200
    assert counts == {"project_publication": 3, "project_list": 1, "project_detail": 1}
    assert client.get(detail_path).status_code == 200
    assert counts == {"project_publication": 4, "project_list": 1, "project_detail": 1}


def test_invalid_project_run_document_cannot_be_conditionally_cached_or_poison_recovery(
    api, database_url, project_publications
):
    client, _ = api
    with psycopg.connect(database_url) as conn:
        bad = {**DETAIL, "runId": "another-run"}
        conn.execute(
            "UPDATE horizon_api.project_detail SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'",
            (Jsonb(bad),),
        )
    path = PROJECTS + "/project-a?season=FALL-2026"
    invalid = client.get(path, headers={"If-None-Match": "*"})
    assert invalid.status_code == 503
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "UPDATE horizon_api.project_detail SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'",
            (Jsonb({**DETAIL, "asOf": "2026-10-31T12:00:00Z"}),),
        )
    assert client.get(path, headers={"If-None-Match": "*"}).status_code == 503
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "UPDATE horizon_api.project_detail SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'",
            (Jsonb(DETAIL),),
        )
    recovered = client.get(path)
    assert recovered.status_code == 200
    assert recovered.json()["data"]["detail"] == DETAIL
    timeline_path = PROJECTS + "/project-a/sow-timeline?season=FALL-2026"
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "UPDATE horizon_api.project_sow_timeline SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'",
            (Jsonb({**TIMELINE, "asOf": "2026-10-31T12:00:00Z"}),),
        )
    assert client.get(timeline_path, headers={"If-None-Match": "*"}).status_code == 503
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "UPDATE horizon_api.project_sow_timeline SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'",
            (Jsonb(TIMELINE),),
        )
    assert client.get(timeline_path).status_code == 200


def test_history_published_ledger_pagination_and_backfill_revalidates(
    api, database_url, project_publications
):
    client, _ = api
    path = PROJECTS + "/project-a/history?season=FALL-2026&limit=1&offset=0"
    first = client.get(path)
    assert first.status_code == 200
    assert first.json()["data"][0]["runId"] == "project-run-old"
    assert first.json()["page"]["total"] == 2
    old_tag = first.headers["etag"]
    as_of = project_publications
    with psycopg.connect(database_url) as conn:
        conn.execute(
            """INSERT INTO horizon_api.publication_runs
               (domain,run_id,season_type,season_year,as_of,published_at)
               VALUES ('projects','project-run-backfill','FALL',2026,%s,%s)""",
            (as_of - timedelta(days=14), as_of - timedelta(days=13)),
        )
        conn.execute(
            """INSERT INTO horizon_api.project_summaries
                (run_id,season_type,season_year,as_of,project_pk,friendly_name,window_start,
                 window_end,has_sow,tasks_total,tasks_due,tasks_done,tasks_partial,tasks_overdue,
                 percent_complete,risk_counts,member_pks,leadership_pks)
                VALUES ('project-run-backfill','FALL',2026,%s,'project-a','Albatross',
                  '2026-08-31','2026-12-11',true,2,2,0,0,2,0.0,'{"info":0,"warning":2,"critical":0}',
                  ARRAY[]::text[],ARRAY[]::text[])""",
            (as_of - timedelta(days=14),),
        )
    updated = client.get(path, headers={"If-None-Match": old_tag})
    assert updated.status_code == 200
    assert updated.headers["etag"] != old_tag
    assert updated.json()["page"]["total"] == 3
    assert updated.json()["data"][0]["runId"] == "project-run-backfill"
    assert client.get(PROJECTS + "/missing/history?season=FALL-2026").status_code == 404


def test_empty_published_timeline_is_valid_and_ordered(
    api, database_url, project_publications
):
    client, _ = api
    response = client.get(PROJECTS + "/project-a/sow-timeline?season=FALL-2026")
    assert response.status_code == 200
    assert response.json()["data"] == TIMELINE
    assert (
        client.get(
            PROJECTS + "/missing/sow-timeline?season=FALL-2026",
            headers={"If-None-Match": "*"},
        ).status_code
        == 404
    )


def test_actual_pending_view_scopes_task_ids_and_revalidates_live_override(
    api, database_url, project_publications, monkeypatch
):
    client, _ = api
    from app.db import ReadDatabase

    query_counts = {}
    original_fetch = ReadDatabase.fetch

    async def counted_fetch(self, connection, query, params=()):
        query_counts[query] = query_counts.get(query, 0) + 1
        return await original_fetch(self, connection, query, params)

    monkeypatch.setattr(ReadDatabase, "fetch", counted_fetch)
    at = project_publications
    task_ids = [UUID(int=n) for n in (21, 22, 23)]
    breakdown_ids = [UUID(int=n) for n in (11, 12)]
    sow_id = "pending-view-sow"
    tasks = []
    for i, task_id in enumerate(task_ids):
        tasks.append(
            {
                "taskId": str(task_id),
                "taskKey": "REPEATED" if i < 2 else "OWNERS",
                "title": f"Task {i}",
                "description": None,
                "acceptanceCriteria": "Criteria string",
                "milestone": None,
                "dueDate": None,
                "dueDateSource": "none",
                "sourceRef": f"Section {i}",
                "timelineStatus": "not_started",
                "completion": "not_done",
                "evidenceState": "none",
                "completedAt": None,
                "owners": [],
                "matchedPrs": [],
                "override": {
                    "completion": "partial",
                    "reason": "applied",
                    "setBy": "publisher",
                    "setAt": "2026-10-31T00:00:00Z",
                }
                if i == 0
                else None,
            }
        )
    timeline = {
        **TIMELINE,
        "sow": {
            "sowId": sow_id,
            "fileName": "scope.pdf",
            "uploadedAt": "2026-10-01T00:00:00Z",
        },
        "progress": {
            "total": 3,
            "done": 0,
            "partial": 0,
            "notStarted": 3,
            "overdue": 0,
            "percentComplete": 0.0,
        },
        "tasks": tasks,
    }
    with psycopg.connect(database_url) as conn:
        conn.execute(
            "UPDATE horizon_api.project_sow_timeline SET document=%s WHERE run_id='project-run-current' AND project_pk='project-a'",
            (Jsonb(timeline),),
        )
        conn.execute(
            """INSERT INTO horizon_projects.sow_documents
              (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,
               uploaded_by_pk,uploaded_at,retrieved_at,is_current)
              VALUES (%s,'project-a','FALL',2026,'scope.pdf','application/pdf',repeat('a',64),
                      'private-uploader',%s,%s,true)""",
            (sow_id, at, at),
        )
        conn.execute(
            """INSERT INTO horizon_projects.sow_breakdowns
              (breakdown_id,sow_id,sha256,model,prompt_version,raw_output,status)
              VALUES (%s,%s,repeat('a',64),'stub','v1','{}'::jsonb,'complete'),
                     (%s,%s,repeat('a',64),'stub','v2','{}'::jsonb,'complete')""",
            (breakdown_ids[0], sow_id, breakdown_ids[1], sow_id),
        )
        conn.execute(
            """INSERT INTO horizon_projects.sow_tasks
              (task_id,breakdown_id,project_pk,task_key,title,description,acceptance_criteria,
               deliverable_type,due_date_source,source_ref,sort_order)
              VALUES (%s,%s,'project-a','REPEATED','A','A','Criteria','code','none','A',1),
                     (%s,%s,'project-a','REPEATED','B','B','Criteria','code','none','B',1),
                     (%s,%s,'project-a','OWNERS','C','C','Criteria','code','none','C',2)""",
            (
                task_ids[0],
                breakdown_ids[0],
                task_ids[1],
                breakdown_ids[1],
                task_ids[2],
                breakdown_ids[1],
            ),
        )
        conn.execute(
            """INSERT INTO horizon_projects.sow_task_overrides
              (override_id,task_id,completion,owner_pks,reason,set_by_pk,set_at)
              VALUES (%s,%s,'done',NULL,'boundary','private-actor',%s),
                     ('00000000-0000-0000-0000-000000000002',%s,'partial',NULL,'tie low','private-actor',%s),
                     ('00000000-0000-0000-0000-000000000003',%s,'done',ARRAY[]::text[],'tie high','private-actor',%s),
                     ('00000000-0000-0000-0000-000000000004',%s,'done',NULL,'completion only','private-actor',%s),
                     ('00000000-0000-0000-0000-000000000005',%s,NULL,ARRAY[]::text[],'owners only','private-actor',%s)""",
            (
                "00000000-0000-0000-0000-000000000001",
                task_ids[0],
                at,
                task_ids[0],
                at + timedelta(hours=1),
                task_ids[0],
                at + timedelta(hours=1),
                task_ids[1],
                at + timedelta(hours=2),
                task_ids[2],
                at + timedelta(hours=3),
            ),
        )
        columns = conn.execute(
            """SELECT column_name FROM information_schema.columns
               WHERE table_schema='horizon_api' AND table_name='pending_sow_task_overrides'
               ORDER BY ordinal_position"""
        ).fetchall()
        assert [row[0] for row in columns] == [
            "override_id",
            "task_id",
            "project_pk",
            "season_type",
            "season_year",
            "completion",
            "owner_pks",
            "reason",
            "set_at",
        ]
        assert conn.execute(
            "SELECT has_table_privilege('anon','horizon_api.pending_sow_task_overrides','SELECT')"
        ).fetchone()[0]
        assert not conn.execute(
            "SELECT has_table_privilege('anon','horizon_projects.sow_task_overrides','SELECT')"
        ).fetchone()[0]
        conn.execute(
            "DELETE FROM horizon_api.publications WHERE domain='projects' AND season_type='SPRING'"
        )

    # Omitted season resolves to FALL-2026 through the other current public domains.
    # The pending query must use that resolved season rather than the raw None input.
    url = PROJECTS + "/project-a/sow-timeline"
    response = client.get(url)
    assert response.status_code == 200, response.text
    assert query_counts == {
        "project_publication": 1,
        "project_timeline": 1,
        "project_pending_overrides": 1,
    }
    result = response.json()["data"]
    assert [task["title"] for task in result["tasks"]] == ["Task 0", "Task 1", "Task 2"]
    assert result["tasks"][0]["pendingOverride"]["reason"] == "tie high"
    assert result["tasks"][0]["pendingOverride"]["ownerPks"] == []
    assert result["tasks"][0]["override"]["completion"] == "partial"
    assert result["tasks"][1]["pendingOverride"]["ownerPks"] is None
    assert result["tasks"][2]["pendingOverride"] == {
        "completion": None,
        "ownerPks": [],
        "reason": "owners only",
        "setAt": (at + timedelta(hours=3)).isoformat(),
    }
    assert "private-actor" not in str(result)
    etag = response.headers["etag"]
    assert client.get(url, headers={"If-None-Match": etag}).status_code == 304
    assert query_counts == {
        "project_publication": 2,
        "project_timeline": 1,
        "project_pending_overrides": 2,
    }
    with psycopg.connect(database_url) as conn:
        conn.execute(
            """INSERT INTO horizon_projects.sow_task_overrides
              (task_id,completion,owner_pks,reason,set_by_pk,set_at)
              VALUES (%s,'partial',NULL,'fresh','private-actor',%s)""",
            (task_ids[1], at + timedelta(hours=4)),
        )
    changed = client.get(url, headers={"If-None-Match": etag})
    assert changed.status_code == 200
    assert changed.headers["etag"] != etag
    assert changed.json()["data"]["tasks"][1]["pendingOverride"]["reason"] == "fresh"
    for query, params in (
        ("SELECT * FROM horizon_projects.sow_task_overrides", ()),
        ("SELECT * FROM horizon_projects.sow_tasks", ()),
        ("SELECT * FROM horizon_gt_features.private_rows", ()),
        (
            "INSERT INTO horizon_api.pending_sow_task_overrides(override_id) VALUES (gen_random_uuid())",
            (),
        ),
        (
            "INSERT INTO horizon_projects.sow_task_overrides(task_id,reason,set_by_pk) VALUES (%s,'x','x')",
            (task_ids[0],),
        ),
    ):
        with psycopg.connect(database_url) as conn:
            conn.execute("SET ROLE anon")
            with pytest.raises(
                (
                    psycopg.errors.InsufficientPrivilege,
                    psycopg.errors.ObjectNotInPrerequisiteState,
                )
            ):
                conn.execute(query, params)


def test_shared_project_contract_accepts_live_values_and_rejects_invalid_types_enums():
    detail = ProjectDetailDocument.model_validate(DETAIL)
    assert detail.ownership.unresolved_identity_share is None
    assert detail.health.dimensions[0].measures[0].direction == "context"
    assert detail.health.dimensions[0].measures[1].direction == "unavailable"
    assert detail.findings[0].severity == "warning"

    def change(source, path, value):
        result = deepcopy(source)
        target = result
        for part in path[:-1]:
            target = target[part]
        target[path[-1]] = value
        return result

    invalid_details = [
        (["asOf"], "not-a-datetime"),
        (["metrics", "weeks", 0], "not-a-date"),
        (["health", "reportingWeek"], "not-a-date"),
        (["ownership", "busFactor50"], True),
        (["ownership", "unresolvedIdentityShare"], True),
        (["health", "coverage"], True),
        (["health", "dimensions", 0, "weight"], True),
        (["health", "dimensions", 0, "measures", 0, "direction"], "higher_is_better"),
        (["health", "dimensions", 0, "measures", 0, "band"], "healthy"),
        (["health", "status"], "healthy"),
        (["riskFlags", 0, "severity"], "high"),
        (["findings", 0, "severity"], "medium"),
        (["findings", 0, "type"], "scope_risk"),
        (["findings", 0, "reviewStatus"], "pending"),
        (["findings", 0, "prRefs", 0, "number"], True),
        (["metrics", "series", "prs_merged"], [True]),
    ]
    for path, value in invalid_details:
        with pytest.raises(ValidationError):
            ProjectDetailDocument.model_validate(change(DETAIL, path, value))

    task = {
        "taskId": "00000000-0000-0000-0000-000000000099",
        "taskKey": "TASK-1",
        "title": "Task",
        "description": None,
        "acceptanceCriteria": "Criteria string",
        "milestone": None,
        "dueDate": None,
        "dueDateSource": "none",
        "sourceRef": "Section 1",
        "timelineStatus": "done",
        "completion": "done",
        "evidenceState": "supported",
        "completedAt": None,
        "owners": [],
        "matchedPrs": [],
        "override": {
            "completion": "done",
            "reason": "Published",
            "setBy": "Publisher",
            "setAt": "2026-11-01T00:00:00Z",
        },
    }
    valid_timeline = {**TIMELINE, "tasks": [task]}
    ProjectTimelineDocument.model_validate(valid_timeline)
    for path, value in (
        (["tasks", 0, "timelineStatus"], "active"),
        (["tasks", 0, "completion"], "complete"),
        (["tasks", 0, "evidenceState"], "verified"),
        (["tasks", 0, "dueDate"], "not-a-date"),
        (["tasks", 0, "override", "completion"], "complete"),
        (["progress", "total"], True),
        (["progress", "percentComplete"], True),
    ):
        with pytest.raises(ValidationError):
            ProjectTimelineDocument.model_validate(change(valid_timeline, path, value))

    summary = {
        "projectPk": "project-a",
        "friendlyName": "Albatross",
        "windowStart": "2026-08-31",
        "windowEnd": "2026-12-11",
        "hasSow": True,
        "tasksTotal": 2,
        "tasksDue": 2,
        "tasksDone": 1,
        "tasksPartial": 0,
        "tasksOverdue": 1,
        "percentComplete": 0.5,
        "riskCounts": {"info": 0, "warning": 1, "critical": 0},
    }
    ProjectSummary.model_validate(summary)
    for counts in (
        {"info": True, "warning": 1, "critical": 0},
        {"info": 0, "warning": -1, "critical": 0},
        {"info": 0, "warning": 1},
        {"info": 0, "warning": 1, "critical": 0, "private": 0},
    ):
        with pytest.raises(ValidationError):
            ProjectSummary.model_validate({**summary, "riskCounts": counts})
    with pytest.raises(ValidationError):
        ProjectSummary.model_validate({**summary, "percentComplete": True})
