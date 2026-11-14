from datetime import datetime, timedelta, timezone
from uuid import UUID

import psycopg
import pytest
from pydantic import ValidationError

from app.models import metadata
from app.ports import get_store

PARAMS = {"seasonType": "FALL", "seasonYear": 2026}


@pytest.mark.parametrize(
    "path",
    ["/api/semesters", "/api/rankings", "/api/rankings/members/fiction-user-1"],
)
def test_reads_are_public(api, path):
    # No Authorization header: Horizon is open to everyone.
    response = api[0].get(path, params=PARAMS)
    assert response.status_code == 200
    assert "www-authenticate" not in response.headers
    assert response.headers["cache-control"] == "no-store"


def test_semesters_and_no_identity_endpoint(api):
    client = api[0]
    assert client.get("/api/semesters").json() == [
        {"seasonType": "FALL", "seasonYear": 2026}
    ]
    assert client.get("/api/me").status_code == 404


@pytest.mark.parametrize(
    "selection,expected", [("latest", 3), ("final", 2), (str(UUID(int=1)), 1)]
)
def test_selection(api, selection, expected):
    response = api[0].get("/api/rankings", params={**PARAMS, "run": selection})
    assert response.status_code == 200
    assert response.json()["rankingRunId"] == str(UUID(int=expected))
    assert response.json()["stale"] is True


@pytest.mark.parametrize(
    "selection",
    [str(UUID(int=4)), str(UUID(int=5)), str(UUID(int=6)), str(UUID(int=99))],
)
def test_non_complete_or_wrong_semester_not_returned(api, selection):
    assert (
        api[0]
        .get("/api/rankings", params={**PARAMS, "run": selection})
        .status_code
        == 404
    )


def test_final_never_falls_back(api):
    for run in api[2].publications:
        run.is_final = False
    assert (
        api[0].get("/api/rankings", params={**PARAMS, "run": "final"}).status_code
        == 404
    )


def test_stable_pagination_and_filters(api):
    client = api[0]
    first = client.get("/api/rankings", params={**PARAMS, "pageSize": 2}).json()
    second = client.get(
        "/api/rankings", params={**PARAMS, "pageSize": 2, "page": 2}
    ).json()
    assert [row["userPk"] for row in first["items"] + second["items"]] == [
        f"fiction-user-{index}" for index in range(1, 5)
    ]
    assert first["total"] == second["total"] == 4
    filtered = client.get(
        "/api/rankings",
        params={**PARAMS, "role": "engineer", "projectPk": "fiction-project"},
    ).json()
    assert len(filtered["items"]) == 2
    assert (
        client.get("/api/rankings", params={**PARAMS, "projectPk": "absent"}).json()[
            "items"
        ]
        == []
    )
    assert (
        client.get("/api/rankings", params={**PARAMS, "page": 3, "pageSize": 2}).json()[
            "items"
        ]
        == []
    )
    spring = client.get(
        "/api/rankings", params={**PARAMS, "seasonType": "SPRING"}
    ).json()
    assert spring["rankingRunId"] == str(UUID(int=6))


def test_missing_scores_metrics_and_history(api):
    client = api[0]
    response = client.get("/api/rankings/members/fiction-user-4", params=PARAMS)
    assert response.status_code == 200
    detail = response.json()
    row = detail["items"][0]
    assert row["ranking"]["overallScore"] is None
    assert row["ranking"]["rankInGroup"] is None
    assert row["evidence"] == row["explanations"] == []
    assert row["metrics"][0]["rawValue"] is None
    assert row["metrics"][0]["missingReason"]
    assert len(detail["history"]) == 3
    assert all(item["overallScore"] is None for item in detail["history"])
    detail = client.get("/api/rankings/members/fiction-user-1", params=PARAMS).json()
    assert len({item["overallScore"] for item in detail["history"]}) == 3
    assert detail["items"][0]["explanations"][0]["sourceType"] == "claude_generated"
    assert detail["items"][0]["evidence"][0]["sourceType"] == "fixture"
    assert client.get("/api/rankings/members/absent", params=PARAMS).status_code == 404


@pytest.mark.parametrize(
    "parameters",
    [
        {"seasonType": "SUMMER"},
        {"seasonYear": 1999},
        {"page": 0},
        {"pageSize": 101},
        {"pageSize": -1},
        {"role": "admin"},
        {"run": "invalid-secret-test"},
        {"projectPk": ""},
    ],
)
def test_invalid_parameters(api, parameters):
    response = api[0].get("/api/rankings", params={**PARAMS, **parameters})
    assert response.status_code == 422
    assert "invalid-secret-test" not in response.text


def test_db_failure_is_safe(api):
    def broken():
        raise psycopg.OperationalError(
            "postgresql://private:secret@db/private SELECT private"
        )

    api[1].dependency_overrides[get_store] = broken
    response = api[0].get("/api/rankings", params=PARAMS)
    assert response.status_code == 503
    assert "secret" not in response.text and "SELECT" not in response.text


def test_unbound_store_fails_closed(api):
    client, application, _ = api
    del application.dependency_overrides[get_store]
    assert client.get("/api/semesters").status_code == 503
    assert client.get("/api/rankings", params=PARAMS).status_code == 503


def test_staleness_boundary(api):
    now = datetime.now(timezone.utc)
    run = api[2].publications[0]
    run.as_of = now - timedelta(days=8)
    assert metadata(run, now)["stale"] is False
    run.as_of -= timedelta(microseconds=1)
    assert metadata(run, now)["stale"] is True


def test_missing_data_model_rejects_numeric_score(api):
    row = api[2].rows(UUID(int=1))[-2].ranking.model_dump()
    row.update(status="insufficient_data", overall_score=0)
    from app.models import RankingRow

    with pytest.raises(ValidationError):
        RankingRow(**row)


def test_docs_and_openapi(api):
    client = api[0]
    assert client.get("/").json() == {"Hello": "World from Horizon Server"}
    assert client.get("/docs").status_code == 200
    schema = client.get("/openapi.json").json()
    assert "/api/me" not in schema["paths"]
    for path in ("/api/semesters", "/api/rankings", "/api/rankings/members/{userPk}"):
        assert "security" not in schema["paths"][path]["get"]
    assert "securitySchemes" not in schema.get("components", {})


def test_track4_member_statuses_and_bucket_scores():
    from app.models import RankingRow

    base = dict(
        user_pk="u",
        name="Name",
        project_pk="p",
        project_name="P",
        role="engineer",
        comparison_group="project:p:engineer",
        comparison_group_label="Engineers on P",
        coverage=0.9,
        ranked_in_group=1,
    )
    small = RankingRow(**base, status="group_too_small", buckets=[])
    assert small.overall_score is None and small.rank_in_group is None
    with pytest.raises(ValidationError):
        RankingRow(**base, status="group_too_small", rank_in_group=1, buckets=[])
    ranked = RankingRow(
        **base,
        status="ranked",
        overall_score=74.1,
        rank_in_group=1,
        bucket_scores={"code_ownership": 71.2, "delivery": None},
    )
    assert [(b.bucket_key, b.score, b.weight) for b in ranked.buckets] == [
        ("code_ownership", 71.2, None),
        ("delivery", None, None),
    ]


def test_unpublished_track4_runs_are_never_selected(api):
    store = api[2]
    for run in store.publications:
        if run.status == "published":
            run.status = "scored"
    assert api[0].get("/api/rankings", params=PARAMS).status_code == 404


def test_unranked_rows_sorted_by_name(api):
    client, _, store = api
    original = store.rows

    def rows(run_id):
        values = original(run_id)
        for item, name in zip(values, ("Zed", "Amy", "Cara", "Bea")):
            item.ranking.name = name
            if item.ranking.comparison_group == "b":
                item.ranking.status = "insufficient_data"
                item.ranking.overall_score = item.ranking.rank_in_group = None
        return values

    store.rows = rows
    items = client.get("/api/rankings", params=PARAMS).json()["items"]
    assert [i["name"] for i in items if i["comparisonGroup"] == "b"] == ["Cara", "Zed"]


def test_history_stops_at_selected_run(api):
    client = api[0]
    older = client.get(
        "/api/rankings/members/fiction-user-1",
        params={**PARAMS, "run": str(UUID(int=1))},
    ).json()
    assert [h["rankingRunId"] for h in older["history"]] == [str(UUID(int=1))]
    latest = client.get("/api/rankings/members/fiction-user-1", params=PARAMS).json()
    assert len(latest["history"]) == 3


def test_unknown_route_uses_error_envelope(api):
    response = api[0].get("/api/does-not-exist")
    assert response.status_code == 404
    assert response.json() == {"error": {"code": "http_404", "message": "Not Found"}}


def test_pool_disables_prepared_statements():
    from app.db import ReadDatabase

    database = ReadDatabase("postgresql://user@localhost:6543/postgres")
    assert database.pool.kwargs["prepare_threshold"] is None
