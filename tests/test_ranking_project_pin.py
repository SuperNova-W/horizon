from datetime import datetime, timedelta, timezone

import pytest

from pipeline.ranking import store
from pipeline.ranking.store import RankingRunRecord, RunConfigMismatchError


class _PinConnection:
    """Exact query seam for showing a dispatch pin ignores a moved alias."""
    def __init__(self, alias_run_id):
        self.alias_run_id = alias_run_id
        self.queries = []

    def execute(self, query, params=()):
        sql = str(query)
        self.queries.append((sql, params))
        if "FROM horizon_api.publications" in sql:
            return _Result((self.alias_run_id,))
        if "FROM horizon_projects.project_runs p" in sql:
            run_id = params[0]
            if run_id is None:
                return _Result(None)
            as_of = datetime.now(timezone.utc) - timedelta(minutes=5)
            return _Result(("FALL", 2026, as_of, "published", "FALL", 2026, as_of))
        raise AssertionError(f"Unexpected SQL in pin selection: {sql}")


class _Result:
    def __init__(self, row):
        self.row = row

    def fetchone(self):
        return self.row


def test_dispatch_pin_wins_after_current_project_pointer_moves():
    connection = _PinConnection(alias_run_id="project-B")
    selected = store.select_project_run_for_ranking(
        connection,
        pin_project_run=True,
        pinned_project_run_id="project-A",
        season_type="FALL",
        season_year=2026,
        ranking_as_of=datetime.now(timezone.utc),
    )
    assert selected == "project-A"
    assert not any("FROM horizon_api.publications" in query for query, _ in connection.queries)
    pin_query = next((query, params) for query, params in connection.queries
                     if "FROM horizon_projects.project_runs p" in query)
    assert pin_query[1] == ("project-A",)


def test_explicit_null_pin_does_not_adopt_new_publication():
    connection = _PinConnection(alias_run_id="project-B")
    selected = store.select_project_run_for_ranking(
        connection,
        pin_project_run=True,
        pinned_project_run_id=None,
        season_type="FALL",
        season_year=2026,
        ranking_as_of=datetime.now(timezone.utc),
    )
    assert selected is None
    assert not connection.queries


def test_unpinned_manual_ranking_uses_and_validates_current_publication():
    connection = _PinConnection(alias_run_id="project-B")
    selected = store.select_project_run_for_ranking(
        connection,
        pin_project_run=False,
        pinned_project_run_id=None,
        season_type="FALL",
        season_year=2026,
        ranking_as_of=datetime.now(timezone.utc),
    )
    assert selected == "project-B"
    assert any("FROM horizon_api.publications" in query for query, _ in connection.queries)


def test_explicitly_pinned_retry_rejects_different_or_newly_available_publication():
    existing = RankingRunRecord(
        ranking_run_id="ranking-uuid", dagster_run_id="dagster-id",
        season_type="FALL", season_year=2026,
        as_of=datetime(2026, 11, 15, tzinfo=timezone.utc), rubric_version="v1",
        role_mapping_version="roles-v1", project_run_id=None, source_runs={},
        selection_evidence={}, status="running", failure_reason=None,
        is_final=False, snapshot_complete=False,
    )
    store.validate_retry_config(
        existing, season_type="FALL", season_year=2026,
        explicit_as_of=None, rubric_version=None,
        pinned_project_run_id=None, pin_project_run=True,
    )
    with pytest.raises(RunConfigMismatchError, match="project_publication_id"):
        store.validate_retry_config(
            existing, season_type="FALL", season_year=2026,
            explicit_as_of=None, rubric_version=None,
            pinned_project_run_id="project-later", pin_project_run=True,
        )
