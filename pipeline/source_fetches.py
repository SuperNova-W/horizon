"""Shared optional-source fetch evidence; no raw respondent or document content."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from psycopg.types.json import Jsonb

SOURCE_COUNTS = {
    "survey": frozenset({"survey_rounds", "survey_answers"}),
    "sows": frozenset({"sow_documents"}),
}
_COLUMNS = "dagster_run_id,source_key,season_type,season_year,retrieved_at,completed_at,row_counts,source_version"


@dataclass(frozen=True)
class SourceFetch:
    dagster_run_id: str
    source_key: str
    season_type: str
    season_year: int
    retrieved_at: datetime
    completed_at: datetime
    row_counts: dict[str, int]
    source_version: str | None


def _validate_scope(source_key, season_type, season_year):
    if source_key not in SOURCE_COUNTS or season_type not in {"FALL", "SPRING"}:
        raise ValueError("Optional source and season must use the declared contract.")
    if type(season_year) is not int or season_year <= 0:
        raise ValueError("Optional source season year must be a positive integer.")


def _checked_counts(source_key, counts):
    if not isinstance(counts, Mapping) or set(counts) != SOURCE_COUNTS[source_key]:
        raise ValueError("Optional source counts do not cover the exact source contract.")
    if any(type(value) is not int or value < 0 for value in counts.values()):
        raise ValueError("Optional source counts must be nonnegative integers.")
    return dict(counts)


def lock_source_fetch_scope(
    connection, *, source_key: str, season_type: str, season_year: int,
    retrieved_at: datetime, dagster_run_id: str,
) -> SourceFetch | None:
    """Serialize a season fetch and reject a first-time stale retrieval.

    The caller must invoke this inside the same transaction that reconciles
    source rows and records proof. A completed run ID is returned unchanged so
    callers can take their immutable retry path without rewriting source rows.
    """
    _validate_scope(source_key, season_type, season_year)
    if not isinstance(retrieved_at, datetime) or retrieved_at.utcoffset() is None:
        raise ValueError("Optional source retrieval timestamp must be timezone-aware.")
    if not isinstance(dagster_run_id, str) or not dagster_run_id.strip():
        raise ValueError("Optional source fetch needs its Dagster run ID.")
    connection.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"source-fetch:{source_key}:{season_type}:{season_year}",),
    )
    row = connection.execute(
        f"""SELECT {_COLUMNS} FROM horizon_gt_features.source_fetch_runs
             WHERE dagster_run_id=%s AND source_key=%s""",
        (dagster_run_id, source_key),
    ).fetchone()
    if row is not None:
        completed = SourceFetch(*row)
        if (completed.season_type, completed.season_year, completed.retrieved_at) != (
            season_type, season_year, retrieved_at
        ):
            raise ValueError("Completed optional-source fetch scope is immutable.")
        return completed
    latest = connection.execute(
        """SELECT retrieved_at FROM horizon_gt_features.source_fetch_runs
             WHERE source_key=%s AND season_type=%s AND season_year=%s AND status='complete'
             ORDER BY retrieved_at DESC, completed_at DESC, dagster_run_id DESC LIMIT 1""",
        (source_key, season_type, season_year),
    ).fetchone()
    if latest is not None and retrieved_at < latest[0]:
        raise ValueError("Stale optional-source retrieval cannot replace newer completed data.")
    return None


def record_complete_source_fetch(
    connection, *, dagster_run_id: str, source_key: str, season_type: str,
    season_year: int, retrieved_at: datetime, expected_counts: Mapping[str, int],
    actual_counts: Mapping[str, int], source_version: str | None = None,
) -> SourceFetch:
    """Record reconciled fetch proof using the caller's source-write transaction.

    Expected counts come from validated input; actual counts come from independent
    SQL over that fetch's persisted rows. A retry cannot change completed evidence.
    This function neither commits nor opens a separate connection.
    """
    _validate_scope(source_key, season_type, season_year)
    if not isinstance(dagster_run_id, str) or not dagster_run_id.strip():
        raise ValueError("Optional source fetch needs its Dagster run ID.")
    if not isinstance(retrieved_at, datetime) or retrieved_at.utcoffset() is None:
        raise ValueError("Optional source retrieval timestamp must be timezone-aware.")
    expected = _checked_counts(source_key, expected_counts)
    actual = _checked_counts(source_key, actual_counts)
    if expected != actual:
        raise ValueError("Optional source persisted counts do not match the validated export.")
    row = connection.execute(
        f"""INSERT INTO horizon_gt_features.source_fetch_runs
        (dagster_run_id,source_key,season_type,season_year,retrieved_at,status,row_counts,source_version)
        VALUES (%s,%s,%s,%s,%s,'complete',%s,%s)
        ON CONFLICT (dagster_run_id,source_key) DO NOTHING RETURNING {_COLUMNS}""",
        (dagster_run_id, source_key, season_type, season_year, retrieved_at, Jsonb(expected), source_version),
    ).fetchone()
    if row is None:
        row = connection.execute(
            f"SELECT {_COLUMNS} FROM horizon_gt_features.source_fetch_runs WHERE dagster_run_id=%s AND source_key=%s",
            (dagster_run_id, source_key),
        ).fetchone()
        if row is None or (row[2], row[3], row[4], row[6], row[7]) != (
            season_type, season_year, retrieved_at, expected, source_version
        ):
            raise ValueError("Completed optional-source fetch evidence is immutable.")
    return SourceFetch(*row)


def latest_complete_source_fetch(connection, source_key, season_type, season_year) -> SourceFetch | None:
    """Read successful retrieval provenance; freshness is evaluated by the caller."""
    _validate_scope(source_key, season_type, season_year)
    row = connection.execute(
        f"""SELECT {_COLUMNS} FROM horizon_gt_features.source_fetch_runs
        WHERE source_key=%s AND season_type=%s AND season_year=%s AND status='complete'
        ORDER BY completed_at DESC,dagster_run_id DESC LIMIT 1""",
        (source_key, season_type, season_year),
    ).fetchone()
    return SourceFetch(*row) if row else None
