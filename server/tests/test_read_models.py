import pytest
import psycopg
from pydantic import ValidationError
from fastapi.testclient import TestClient
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg import sql
from secrets import token_urlsafe
from uuid import uuid4

from pipeline.ranking.read_models import RankingDocument, public_metric_evidence
from app.models import RankingRow
from app.config import Settings
from app.main import create_app
from conftest import seed_test_database


def document():
    return {
        "rankingRunId": "00000000-0000-0000-0000-000000000001",
        "asOf": "2026-11-06T00:00:00Z",
        "rubricVersion": "v1",
        "member": {
            "userPk": "person-text-pk",
            "name": "Member",
            "role": "engineer",
            "roleTitle": None,
            "projectPk": "project-text-pk",
            "projectName": "Project",
        },
        "overall": {
            "status": "ranked",
            "score": 80,
            "coverage": 0.8,
            "rankInGroup": 1,
            "rankedInGroup": 2,
            "comparisonGroup": "group",
            "comparisonGroupLabel": "Group",
        },
        "buckets": [
            {
                "key": "delivery",
                "label": "Delivery",
                "weight": 1,
                "score": 80,
                "metricCoverage": 1,
                "note": None,
                "metrics": [
                    {
                        "key": "metric",
                        "label": "Metric",
                        "unit": "count",
                        "direction": "higher_is_better",
                        "share": 1,
                        "rawValue": 1,
                        "percentile": 80,
                        "groupSize": 0,
                        "missingReason": None,
                        "evidence": {},
                    }
                ],
            }
        ],
        "explanation": None,
        "history": [],
    }


def test_shared_document_accepts_full_contract_and_empty_group_size():
    parsed = RankingDocument.model_validate(document())
    assert parsed.ranking_run_id == "00000000-0000-0000-0000-000000000001"
    assert parsed.buckets[0].metrics[0].group_size == 0


def test_nonranked_contract_allows_null_ranked_group_count():
    value = document()
    value["overall"].update(
        status="insufficient_data", score=None, rankInGroup=None, rankedInGroup=None
    )
    parsed = RankingDocument.model_validate(value)
    assert parsed.overall.ranked_in_group is None
    row = RankingRow(user_pk="person",name="Member",project_pk="project",project_name="Project",
        role="engineer",comparison_group="project:project:engineer",comparison_group_label="Engineers",
        status="group_too_small",overall_score=None,coverage=0,rank_in_group=None,
        ranked_in_group=None,tenure_semesters=1,bucket_scores={"delivery":None})
    assert row.ranked_in_group is None


def test_public_evidence_keeps_only_safe_metric_specific_pr_references():
    evidence = {
        "pr_numbers": [12, 0, -1, True, "13"],
        "pr_refs": [
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://github.com/acme/widget/pulls/12"},
            {"organization": "acme", "repository": "widget", "number": 13,
             "url": "https://user:password@github.com/acme/widget/pulls/13"},
            {"organization": "acme", "repository": "widget", "number": 14,
             "url": "javascript:alert(1)"},
            {"organization": "acme", "repository": "widget", "number": True,
             "url": "https://github.com/acme/widget/pulls/15"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://gitea.example/acme/widget/private.sentinel@example.test"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://gitea.example/acme/widget/pulls/%31%32"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://private.sentinel%40example.test:secret@gitea.example/acme/widget/pulls/12"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://gitea.example/other/widget/pulls/12"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://gitea.example/acme/other/pulls/12"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://gitea.example/acme/widget/pulls/99"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://gitea.example:99999/acme/widget/pulls/12"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://[::1/acme/widget/pulls/12"},
            {"organization": "acme", "repository": "widget", "number": 12,
             "url": "https://gitea.example/acme/widget/pulls/12?private=1"},
        ],
        "email": "private.sentinel@example.test",
        "respondent_id": "private-sentinel",
    }
    result = public_metric_evidence("prs_reviewed", evidence)
    assert result == {
        "pr_numbers": [12],
        "pr_refs": [{"organization": "acme", "repository": "widget", "number": 12,
                     "url": "https://github.com/acme/widget/pulls/12"}],
    }


def test_public_evidence_repository_run_allowlists_reject_private_sentinels():
    result = public_metric_evidence("files_majority_owned", {
        "repositories": ["org/repo", "private.sentinel@example.test", "bad repo/name"],
        "run_ids": {"org/repo": "run-1", "private.sentinel@example.test": "secret"},
        "contribution_rows": 3,
        "raw_answers": ["private.sentinel@example.test"],
    })
    assert result == {"repositories": ["org/repo"], "run_ids": {"org/repo": "run-1"},
                      "contribution_rows": 3}


@pytest.mark.parametrize(
    "mutation", ["missing_top_field", "extra_field", "non_finite_number"]
)
def test_shared_document_rejects_contract_drift_and_non_finite_values(mutation):
    value = document()
    if mutation == "missing_top_field":
        del value["rankingRunId"]
    elif mutation == "extra_field":
        value["privateContact"] = "not-public"
    else:
        value["buckets"][0]["metrics"][0]["rawValue"] = float("nan")
    with pytest.raises(ValidationError):
        RankingDocument.model_validate(value)


def test_api_fails_closed_when_anon_role_is_absent(database_url):
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute("DROP OWNED BY anon")
        connection.execute("DROP ROLE anon")
    try:
        app = create_app(Settings(api_database_url=database_url, _env_file=None))
        with TestClient(app) as client:
            response = client.get("/api/v1/semesters")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "unavailable"
    finally:
        seed_test_database(database_url)


def test_api_fails_closed_when_connection_cannot_assume_anon(database_url):
    role_name = f"t6_no_anon_{uuid4().hex}"
    password = token_urlsafe(24)
    params = conninfo_to_dict(database_url)
    database_name = params["dbname"]
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(role_name), sql.Literal(password)
            )
        )
        connection.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                sql.Identifier(database_name), sql.Identifier(role_name)
            )
        )
    params.update(user=role_name, password=password)
    api_database_url = make_conninfo(**params)
    try:
        with psycopg.connect(api_database_url) as connection:
            assert connection.execute("SELECT current_user").fetchone()[0] == role_name
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute("SET ROLE anon")
        app = create_app(Settings(api_database_url=api_database_url, _env_file=None))
        with TestClient(app) as client:
            response = client.get("/api/v1/semesters")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "unavailable"
    finally:
        with psycopg.connect(database_url, autocommit=True) as connection:
            connection.execute(
                sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role_name))
            )
            connection.execute(
                sql.SQL("DROP ROLE {}").format(sql.Identifier(role_name))
            )
