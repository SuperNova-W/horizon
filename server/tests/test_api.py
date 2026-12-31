from datetime import datetime, timedelta, timezone

import psycopg
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.routers import etag_for


def test_public_endpoints_default_season_and_envelopes(api):
    client, _ = api
    semesters = client.get("/api/v1/semesters")
    assert semesters.status_code == 200
    assert semesters.json() == {
        "data": [
            {
                "season": "SPRING-2027",
                "seasonType": "SPRING",
                "seasonYear": 2027,
                "domains": ["projects"],
            },
            {
                "season": "FALL-2026",
                "seasonType": "FALL",
                "seasonYear": 2026,
                "domains": ["ranking", "ranking_final"],
            },
        ]
    }
    assert client.get("/api/v1/rankings").status_code == 404
    response = client.get("/api/v1/rankings?season=FALL-2026")
    assert response.status_code == 200
    payload = response.json()
    assert payload["meta"]["runId"] == "00000000-0000-0000-0000-000000000002"
    assert payload["meta"]["isFinal"] is False
    assert payload["meta"]["stale"] is False
    assert payload["page"] == {"limit": 50, "offset": 0, "total": 4}
    assert response.headers["cache-control"] == "public, max-age=300"
    assert "authorization" not in response.request.headers


def test_run_current_final_and_historical_published_run(api, database_url, monkeypatch):
    client, _ = api
    reference_now = datetime.now(timezone.utc)

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return (
                reference_now.astimezone(tz)
                if tz
                else reference_now.replace(tzinfo=None)
            )

    monkeypatch.setattr("app.routers.datetime", FrozenDatetime)
    assert (
        client.get("/api/v1/rankings?season=FALL-2026&run=current").json()["meta"][
            "runId"
        ]
        == "00000000-0000-0000-0000-000000000002"
    )
    final = client.get("/api/v1/rankings?season=FALL-2026&run=final").json()
    assert (
        final["meta"]["runId"] == "00000000-0000-0000-0000-000000000001"
        and final["meta"]["isFinal"] is True
    )
    assert (
        client.get(
            "/api/v1/rankings?run=00000000-0000-0000-0000-000000000001"
        ).status_code
        == 404
    )
    historical_response = client.get(
        "/api/v1/rankings?season=FALL-2026&run=00000000-0000-0000-0000-000000000001"
    )
    historical = historical_response.json()
    assert historical["meta"]["runId"] == "00000000-0000-0000-0000-000000000001"
    assert historical["meta"]["asOf"] != historical["meta"]["publishedAt"]
    assert historical["meta"]["stale"] is True
    boundary_time = reference_now - timedelta(days=8) + timedelta(seconds=1)
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.publication_runs SET published_at=%s WHERE run_id='00000000-0000-0000-0000-000000000001'",
            (boundary_time,),
        )
    boundary_response = client.get(
        "/api/v1/rankings?season=FALL-2026&run=00000000-0000-0000-0000-000000000001",
        headers={"If-None-Match": historical_response.headers["etag"]},
    )
    assert boundary_response.status_code == 200
    assert boundary_response.headers["etag"] != historical_response.headers["etag"]
    boundary = boundary_response.json()
    assert boundary["meta"]["stale"] is False
    beyond_time = reference_now - timedelta(days=8) - timedelta(seconds=1)
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.publication_runs SET published_at=%s WHERE run_id='00000000-0000-0000-0000-000000000001'",
            (beyond_time,),
        )
    beyond_response = client.get(
        "/api/v1/rankings?season=FALL-2026&run=00000000-0000-0000-0000-000000000001",
        headers={"If-None-Match": boundary_response.headers["etag"]},
    )
    assert beyond_response.status_code == 200
    assert beyond_response.headers["etag"] != boundary_response.headers["etag"]
    beyond = beyond_response.json()
    assert beyond["meta"]["stale"] is True
    runs = client.get("/api/v1/rankings/runs?season=FALL-2026").json()["data"]
    assert [r["runId"] for r in runs] == [
        "00000000-0000-0000-0000-000000000002",
        "00000000-0000-0000-0000-000000000001",
    ]
    assert runs[0]["isCurrent"] and runs[1]["isFinal"]


def test_latest_season_comes_from_any_publication_domain(api):
    client, _ = api
    latest = client.get("/api/v1/rankings/runs")
    assert latest.status_code == 200 and latest.json()["data"] == []
    assert (
        client.get(
            "/api/v1/rankings?run=00000000-0000-0000-0000-000000000001"
        ).status_code
        == 404
    )
    assert (
        client.get(
            "/api/v1/rankings?season=FALL-2026&run=00000000-0000-0000-0000-000000000001"
        ).status_code
        == 200
    )
    assert (
        client.get(
            "/api/v1/rankings?season=FALL-2026&run=00000000-0000-0000-0000-000000000003"
        ).status_code
        == 404
    )


def test_explicit_published_runs_resolve_without_alias_pointers(api, database_url):
    client, app = api
    run_id = "00000000-0000-0000-0000-000000000002"
    urls = {
        "ranking": f"/api/v1/rankings?season=FALL-2026&run={run_id}",
        "member": f"/api/v1/rankings/members/person-001?season=FALL-2026&run={run_id}",
    }
    with psycopg.connect(database_url, autocommit=True) as connection:
        pointers = connection.execute(
            "SELECT domain,season_type,season_year,run_id,as_of,published_at,previous_run_id FROM horizon_api.publications"
        ).fetchall()
        ledger = connection.execute(
            "SELECT domain,run_id,season_type,season_year,as_of,published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",
            (run_id,),
        ).fetchone()
        assert pointers and ledger
        connection.execute("DELETE FROM horizon_api.publications")

    db = app.state.database
    query_names = []
    original_fetch = db.fetch

    async def record_queries(connection, query, params=()):
        query_names.append(query)
        return await original_fetch(connection, query, params)

    db.fetch = record_queries
    etags = {}
    try:
        for kind, url in urls.items():
            query_names.clear()
            cold = client.get(url)
            assert cold.status_code == 200, (kind, cold.text)
            assert cold.json()["meta"]["runId"] == run_id
            assert query_names == (
                ["publications", "rankings_count", "rankings"]
                if kind == "ranking"
                else ["publications", "member_documents"]
            )
            etags[kind] = cold.headers["etag"]

            query_names.clear()
            warm = client.get(url)
            assert warm.status_code == 200 and warm.json() == cold.json()
            assert query_names == ["publications"]

            query_names.clear()
            not_modified = client.get(url, headers={"If-None-Match": etags[kind]})
            assert not_modified.status_code == 304
            assert query_names == ["publications"]

        with psycopg.connect(database_url, autocommit=True) as connection:
            removed_ledger = connection.execute(
                "DELETE FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s RETURNING domain,run_id,season_type,season_year,as_of,published_at",
                (run_id,),
            ).fetchone()
        assert removed_ledger
        for kind, url in urls.items():
            query_names.clear()
            missing = client.get(url, headers={"If-None-Match": etags[kind]})
            assert missing.status_code == 404
            assert query_names == ["publications"]

        with psycopg.connect(database_url, autocommit=True) as connection:
            connection.execute(
                "INSERT INTO horizon_api.publication_runs (domain,run_id,season_type,season_year,as_of,published_at) VALUES (%s,%s,%s,%s,%s,%s)",
                removed_ledger,
            )

        for selector in ("current", "final"):
            assert (
                client.get(
                    f"/api/v1/rankings?season=FALL-2026&run={selector}"
                ).status_code
                == 404
            )
            assert (
                client.get(
                    f"/api/v1/rankings/members/person-001?season=FALL-2026&run={selector}"
                ).status_code
                == 404
            )
        assert client.get(f"/api/v1/rankings?run={run_id}").status_code == 404
        assert (
            client.get(f"/api/v1/rankings/members/person-001?run={run_id}").status_code
            == 404
        )
    finally:
        with psycopg.connect(database_url, autocommit=True) as connection:
            connection.execute("DELETE FROM horizon_api.publications")
            connection.execute(
                "INSERT INTO horizon_api.publication_runs (domain,run_id,season_type,season_year,as_of,published_at) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (domain,run_id) DO NOTHING",
                ledger,
            )
            connection.cursor().executemany(
                "INSERT INTO horizon_api.publications (domain,season_type,season_year,run_id,as_of,published_at,previous_run_id) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                pointers,
            )


def test_filtering_pagination_stable_ordering_and_null_ranks(api):
    client, _ = api
    params = {
        "season": "FALL-2026",
        "role": "engineer",
        "projectPk": "project-a",
        "status": "ranked",
        "limit": 1,
        "offset": 1,
    }
    result = client.get("/api/v1/rankings", params=params).json()
    assert result["page"] == {"limit": 1, "offset": 1, "total": 2}
    assert result["data"][0]["userPk"] == "person-002"
    assert result["data"][0]["bucketScores"] == {"delivery": 80}
    unranked = client.get("/api/v1/rankings?season=FALL-2026&role=tech_lead").json()[
        "data"
    ]
    assert [r["name"] for r in unranked] == ["Uma", "Zara"]
    assert all(r["rankInGroup"] is None and r["overallScore"] is None for r in unranked)


def test_shortlist_filters_only_published_ranked_rows_and_preserves_rank(api):
    client, _ = api
    base = client.get("/api/v1/rankings/shortlist-candidates?season=FALL-2026")
    assert base.status_code == 200
    assert [row["userPk"] for row in base.json()["data"]] == [
        "person-001",
        "person-002",
    ]
    assert base.json()["page"] == {"limit": 50, "offset": 0, "total": 2}
    assert base.json()["data"][0]["rankInGroup"] == 1
    assert all("email" not in row for row in base.json()["data"])
    assert set(base.json()["data"][0]) == {
        "userPk",
        "name",
        "projectPk",
        "projectName",
        "role",
        "comparisonGroup",
        "comparisonGroupLabel",
        "status",
        "overallScore",
        "coverage",
        "rankInGroup",
        "rankedInGroup",
        "tenureSemesters",
        "bucketScores",
        "statusReason",
    }
    assert all(row["status"] == "ranked" for row in base.json()["data"])

    filters = (
        ("minScore=91", ["person-001"]),
        ("minCoverage=0.9", ["person-001"]),
        ("minTenure=2", ["person-001"]),
        ("role=engineer&projectPk=project-a", ["person-001", "person-002"]),
        ("role=tech_lead", []),
        ("projectPk=unknown-project", []),
    )
    for query, expected in filters:
        response = client.get(
            f"/api/v1/rankings/shortlist-candidates?season=FALL-2026&{query}"
        )
        assert response.status_code == 200
        assert [row["userPk"] for row in response.json()["data"]] == expected
        assert response.json()["page"]["total"] == len(expected)

    filtered = client.get(
        "/api/v1/rankings/shortlist-candidates?season=FALL-2026&minScore=100&offset=500"
    )
    assert filtered.status_code == 200
    assert filtered.json()["data"] == []
    assert filtered.json()["page"] == {"limit": 50, "offset": 500, "total": 0}


def test_shortlist_validation_etag_and_query_budget(api):
    client, app = api
    path = "/api/v1/rankings/shortlist-candidates?season=FALL-2026&minScore=80&minCoverage=0.8&minTenure=1"
    db = app.state.database
    original_fetch = db.fetch
    calls = []

    async def counting_fetch(connection, query, params=()):
        calls.append(query)
        return await original_fetch(connection, query, params)

    db.fetch = counting_fetch
    first = client.get(path)
    assert first.status_code == 200
    assert len(calls) == 2
    assert calls[0] == "publications"
    assert calls[1] == "shortlist_candidates"
    calls.clear()
    cached = client.get(path, headers={"If-None-Match": first.headers["etag"]})
    assert cached.status_code == 304
    assert calls == ["publications"]
    calls.clear()
    changed = client.get(path.replace("minScore=80", "minScore=81"))
    assert changed.status_code == 200
    assert changed.headers["etag"] != first.headers["etag"]

    for query in (
        "minScore=-1",
        "minScore=101",
        "minScore=NaN",
        "minCoverage=1.1",
        "minCoverage=Infinity",
        "minTenure=1.5",
        "limit=0",
        "offset=-1",
        "role=designer",
    ):
        assert (
            client.get(
                f"/api/v1/rankings/shortlist-candidates?season=FALL-2026&{query}"
            ).status_code
            == 400
        )


def test_shortlist_static_route_does_not_dispatch_as_member(api):
    client, _ = api
    response = client.get("/api/v1/rankings/shortlist-candidates?season=FALL-2026")
    assert response.status_code == 200
    assert response.json()["page"]["total"] == 2


def test_shortlist_combined_page_query_returns_truthful_large_total_and_offset(
    api, database_url
):
    client, _ = api
    run_id = "00000000-0000-0000-0000-000000000002"
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.cursor().executemany(
            """INSERT INTO horizon_api.ranking_leaderboard
               (ranking_run_id, season_type, season_year, as_of, authentik_user_pk,
                project_pk, display_name, project_name, role, comparison_group,
                comparison_group_label, status, overall_score, coverage, rank_in_group,
                ranked_in_group, tenure_semesters, bucket_scores)
               VALUES (%s, 'FALL', 2026, now(), %s, 'project-a', %s, 'Alpha',
                       'engineer', 'project:project-a:engineer', 'Alpha engineers',
                       'ranked', 70, 0.7, %s, 53, 1, '{}')""",
            [
                (run_id, f"shortlist-{index:02d}", f"Candidate {index:02d}", index + 3)
                for index in range(51)
            ],
        )
    try:
        first = client.get(
            "/api/v1/rankings/shortlist-candidates?season=FALL-2026&limit=50"
        )
        assert first.status_code == 200
        assert first.json()["page"] == {"limit": 50, "offset": 0, "total": 53}
        assert len(first.json()["data"]) == 50
        second = client.get(
            "/api/v1/rankings/shortlist-candidates?season=FALL-2026&limit=50&offset=50"
        )
        assert second.status_code == 200
        assert second.json()["page"] == {"limit": 50, "offset": 50, "total": 53}
        assert len(second.json()["data"]) == 3
        assert [row["rankInGroup"] for row in second.json()["data"]] == [51, 52, 53]
    finally:
        with psycopg.connect(database_url, autocommit=True) as connection:
            connection.execute(
                "DELETE FROM horizon_api.ranking_leaderboard WHERE authentik_user_pk LIKE 'shortlist-%'"
            )


def test_shortlist_current_and_explicit_run_keep_resolver_semantics(api, database_url):
    client, _ = api
    exact_run = "00000000-0000-0000-0000-000000000002"
    with psycopg.connect(database_url) as connection:
        saved = connection.execute(
            "SELECT domain,season_type,season_year,run_id,as_of,published_at,previous_run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=2026"
        ).fetchone()
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(
            "DELETE FROM horizon_api.publications WHERE domain='ranking' AND season_type='FALL' AND season_year=2026"
        )
    try:
        historical = client.get(
            f"/api/v1/rankings/shortlist-candidates?season=FALL-2026&run={exact_run}"
        )
        assert historical.status_code == 200
        assert historical.json()["meta"]["runId"] == exact_run
        assert (
            client.get(
                "/api/v1/rankings/shortlist-candidates?season=FALL-2026&run=current"
            ).status_code
            == 404
        )
    finally:
        if saved:
            with psycopg.connect(database_url, autocommit=True) as connection:
                connection.execute(
                    "INSERT INTO horizon_api.publications (domain,season_type,season_year,run_id,as_of,published_at,previous_run_id) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    saved,
                )


def test_shortlist_final_metadata_and_removed_ledger_beat_warm_cache(api, database_url):
    client, _ = api
    current_url = "/api/v1/rankings/shortlist-candidates?season=FALL-2026&run=current"
    final = client.get(
        "/api/v1/rankings/shortlist-candidates?season=FALL-2026&run=final"
    )
    current = client.get(current_url)
    assert final.status_code == current.status_code == 200
    assert final.json()["meta"]["isFinal"] is True
    assert current.json()["meta"]["isFinal"] is False
    assert final.headers["etag"] != current.headers["etag"]
    with psycopg.connect(database_url) as connection:
        ledger = connection.execute(
            "SELECT domain,run_id,season_type,season_year,as_of,published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",
            (current.json()["meta"]["runId"],),
        ).fetchone()
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(
            "DELETE FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",
            (current.json()["meta"]["runId"],),
        )
    try:
        vanished = client.get(
            current_url, headers={"If-None-Match": current.headers["etag"]}
        )
        assert vanished.status_code == 404
    finally:
        if ledger:
            with psycopg.connect(database_url, autocommit=True) as connection:
                connection.execute(
                    "INSERT INTO horizon_api.publication_runs (domain,run_id,season_type,season_year,as_of,published_at) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (domain,run_id) DO NOTHING",
                    ledger,
                )


def test_member_documents_return_as_list_for_multiple_projects(api):
    client, _ = api
    response = client.get("/api/v1/rankings/members/person-001?season=FALL-2026")
    assert response.status_code == 200
    data = response.json()["data"]
    assert [doc["member"]["projectPk"] for doc in data] == ["project-a", "project-b"]
    assert data[0]["overall"]["score"] == 91
    assert "email" not in data[0]["member"] and "private" not in response.text.lower()
    assert (
        client.get("/api/v1/rankings/members/absent?season=FALL-2026").status_code
        == 404
    )
    assert (
        client.get(
            "/api/v1/rankings?season=FALL-2026&run=00000000-0000-0000-0000-000000000099"
        ).status_code
        == 404
    )
    assert (
        client.get("/api/v1/rankings?run=final&season=SPRING-2026").status_code == 404
    )


def test_unknown_member_is_not_a_conditional_representation(api):
    client, _ = api
    missing_user = "does-not-exist"
    selected_run = "00000000-0000-0000-0000-000000000002"
    exact_validator = etag_for(
        selected_run,
        {
            "userPk": missing_user,
            "season": "FALL-2026",
            "run": selected_run,
            "stale": False,
            "isFinal": False,
        },
    )
    url = f"/api/v1/rankings/members/{missing_user}?season=FALL-2026"
    for validator in ("*", exact_validator):
        response = client.get(url, headers={"If-None-Match": validator})
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "not_found"


def test_etag_304_and_normalized_filters(api):
    client, _ = api
    first = client.get("/api/v1/rankings?season=FALL-2026&limit=2")
    cached = client.get(
        "/api/v1/rankings?limit=2&season=FALL-2026",
        headers={"If-None-Match": first.headers["etag"]},
    )
    assert cached.status_code == 304 and cached.content == b""

    weak = client.get(
        "/api/v1/rankings?season=FALL-2026&limit=2",
        headers={"If-None-Match": f'W/{first.headers["etag"]}, "other"'},
    )
    assert weak.status_code == 304
    changed = client.get(
        "/api/v1/rankings?season=FALL-2026&limit=3",
        headers={"If-None-Match": first.headers["etag"]},
    )
    assert (
        changed.status_code == 200 and changed.headers["etag"] != first.headers["etag"]
    )
    detail = client.get("/api/v1/rankings/members/person-001?season=FALL-2026")
    assert (
        client.get(
            "/api/v1/rankings/members/person-001?season=FALL-2026",
            headers={"If-None-Match": detail.headers["etag"]},
        ).status_code
        == 304
    )
    explicit = client.get(
        "/api/v1/rankings/members/person-001?season=FALL-2026&run=00000000-0000-0000-0000-000000000002",
        headers={"If-None-Match": detail.headers["etag"]},
    )
    assert explicit.status_code == 304


def test_runs_etag_tracks_new_publications_and_pointer_state(api, database_url):
    client, _ = api
    initial = client.get("/api/v1/rankings/runs?season=FALL-2026")
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO horizon_api.publication_runs VALUES ('ranking','00000000-0000-0000-0000-000000000003','FALL',2026,now(),now())"
        )
        conn.execute(
            "UPDATE horizon_api.publications SET run_id='00000000-0000-0000-0000-000000000003',previous_run_id='00000000-0000-0000-0000-000000000002' WHERE domain='ranking'"
        )
    changed = client.get(
        "/api/v1/rankings/runs?season=FALL-2026",
        headers={"If-None-Match": initial.headers["etag"]},
    )
    assert (
        changed.status_code == 200
        and changed.headers["etag"] != initial.headers["etag"]
    )
    assert changed.json()["data"][0]["isCurrent"] is True
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.publications SET run_id='00000000-0000-0000-0000-000000000002',previous_run_id='00000000-0000-0000-0000-000000000001' WHERE domain='ranking'"
        )
        conn.execute(
            "DELETE FROM horizon_api.publication_runs WHERE run_id='00000000-0000-0000-0000-000000000003'"
        )


def test_rank_and_member_etags_track_final_metadata(api, database_url):
    client, _ = api
    ranking_url = "/api/v1/rankings?season=FALL-2026"
    first = client.get(ranking_url)
    detail_url = "/api/v1/rankings/members/person-001?season=FALL-2026"
    detail = client.get(detail_url)
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.publications SET run_id='00000000-0000-0000-0000-000000000002' WHERE domain='ranking_final'"
        )
    changed = client.get(ranking_url, headers={"If-None-Match": first.headers["etag"]})
    changed_detail = client.get(
        detail_url, headers={"If-None-Match": detail.headers["etag"]}
    )
    assert changed.status_code == changed_detail.status_code == 200
    assert changed.headers["etag"] != first.headers["etag"]
    assert changed_detail.headers["etag"] != detail.headers["etag"]
    assert changed.json()["meta"]["isFinal"] is True
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.publications SET run_id='00000000-0000-0000-0000-000000000001' WHERE domain='ranking_final'"
        )


def test_warm_cache_follows_pointer_and_rechecks_removed_ledger(api, database_url):
    client, _ = api
    url = "/api/v1/rankings?season=FALL-2026&run=current&limit=1"
    warm = client.get(url)
    assert warm.status_code == 200
    assert warm.json()["meta"]["runId"].endswith("0002")
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.publications SET run_id='00000000-0000-0000-0000-000000000001' WHERE domain='ranking'"
        )
    advanced = client.get(url, headers={"If-None-Match": warm.headers["etag"]})
    assert advanced.status_code == 200
    assert advanced.headers["etag"] != warm.headers["etag"]
    assert advanced.json()["meta"]["runId"].endswith("0001")
    assert advanced.json()["data"][0]["overallScore"] == 77
    # Restore the normal pointer before testing another request selector.
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.publications SET run_id='00000000-0000-0000-0000-000000000002' WHERE domain='ranking'"
        )
        ledger = conn.execute(
            "DELETE FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id='00000000-0000-0000-0000-000000000002' RETURNING domain,run_id,season_type,season_year,as_of,published_at"
        ).fetchone()
    vanished = client.get(
        "/api/v1/rankings?season=FALL-2026&run=00000000-0000-0000-0000-000000000002",
        headers={"If-None-Match": warm.headers["etag"]},
    )
    assert vanished.status_code == 404
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO horizon_api.publication_runs (domain,run_id,season_type,season_year,as_of,published_at) VALUES (%s,%s,%s,%s,%s,%s)",
            ledger,
        )


def test_invalid_member_payload_is_not_cached_and_recovery_works(api, database_url):
    client, _ = api
    url = "/api/v1/rankings/members/person-001?season=FALL-2026"
    with psycopg.connect(database_url, autocommit=True) as conn:
        original = conn.execute(
            "UPDATE horizon_api.ranking_member_detail SET document=document || '{\"privateContact\":\"hidden\"}'::jsonb WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND project_pk='project-a' RETURNING document - 'privateContact'"
        ).fetchone()[0]
    invalid = client.get(url, headers={"If-None-Match": "*"})
    assert invalid.status_code == 503
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.ranking_member_detail SET document=%s WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND project_pk='project-a'",
            (psycopg.types.json.Jsonb(original),),
        )
    recovered = client.get(url, headers={"If-None-Match": "*"})
    assert recovered.status_code == 304
    exact = client.get(url, headers={"If-None-Match": recovered.headers["etag"]})
    assert exact.status_code == 304


def test_invalid_ranking_payload_cannot_be_conditionally_cached(api, database_url):
    client, _ = api
    url = "/api/v1/rankings?season=FALL-2026&limit=50"
    with psycopg.connect(database_url, autocommit=True) as conn:
        original_score = conn.execute(
            "SELECT overall_score FROM horizon_api.ranking_leaderboard WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND authentik_user_pk='person-001' AND project_pk='project-a'"
        ).fetchone()[0]
        conn.execute(
            "UPDATE horizon_api.ranking_leaderboard SET overall_score='NaN' WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND authentik_user_pk='person-001' AND project_pk='project-a'"
        )
    invalid = client.get(url, headers={"If-None-Match": "*"})
    assert invalid.status_code == 503
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE horizon_api.ranking_leaderboard SET overall_score=%s WHERE ranking_run_id='00000000-0000-0000-0000-000000000002' AND authentik_user_pk='person-001' AND project_pk='project-a'",
            (original_score,),
        )
    recovered = client.get(url, headers={"If-None-Match": "*"})
    assert recovered.status_code == 304
    assert (
        client.get(
            url, headers={"If-None-Match": recovered.headers["etag"]}
        ).status_code
        == 304
    )


def test_bad_requests_and_missing_publication_use_typed_envelopes(api):
    client, _ = api
    bad = client.get("/api/v1/rankings?season=SUMMER-2026")
    assert bad.status_code == 400 and bad.json()["error"]["code"] == "bad_request"
    assert client.get("/api/v1/rankings?limit=201").status_code == 400
    assert client.get("/api/v1/rankings?role=designer").status_code == 400
    docs = client.get("/api/v1/openapi.json")
    assert docs.status_code == 200 and "/api/v1/rankings" in docs.json()["paths"]
    assert client.get("/api/v1/docs").status_code == 200


def test_missing_database_fails_closed_with_unavailable_envelope():
    with TestClient(create_app(Settings(_env_file=None))) as client:
        response = client.get("/api/v1/semesters")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "unavailable"


def test_read_only_anon_boundary_and_three_data_query_budget(api, database_url):
    client, app = api
    db = app.state.database
    calls = []
    original = db.fetch

    async def count_queries(conn, query, params=()):
        calls.append(query)
        return await original(conn, query, params)

    db.fetch = count_queries
    response = client.get("/api/v1/rankings?season=FALL-2026&limit=2")
    assert response.status_code == 200 and len(calls) == 3
    calls.clear()
    warm = client.get("/api/v1/rankings?season=FALL-2026&limit=2")
    assert warm.status_code == 200 and len(calls) == 1 and calls == ["publications"]
    calls.clear()
    not_modified = client.get(
        "/api/v1/rankings?season=FALL-2026&limit=2",
        headers={"If-None-Match": warm.headers["etag"]},
    )
    assert not_modified.status_code == 304 and calls == ["publications"]
    calls.clear()
    assert (
        client.get("/api/v1/rankings/members/person-001?season=FALL-2026").status_code
        == 200
    )
    assert len(calls) == 2
    calls.clear()
    member = client.get("/api/v1/rankings/members/person-001?season=FALL-2026")
    assert member.status_code == 200 and calls == ["publications"]
    calls.clear()
    member_304 = client.get(
        "/api/v1/rankings/members/person-001?season=FALL-2026",
        headers={"If-None-Match": member.headers["etag"]},
    )
    assert member_304.status_code == 304 and calls == ["publications"]
    with psycopg.connect(database_url) as conn:
        conn.execute("SET ROLE anon")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT * FROM horizon_ranking.private_rows")
        conn.rollback()
        conn.execute("SET ROLE anon")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("UPDATE horizon_api.publications SET run_id='mutated'")


import pytest
