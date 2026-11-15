"""SQL for the ranking calculation layer.

Every helper takes an open psycopg connection, so the caller owns the
transaction. This is also the only module that names T1.1's roster tables
(``projects``, ``project_members``, ``project_repositories``); if their columns
change, the change stays here.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb

from .members import ProjectMemberRow, ProjectRow, RankedMember
from .rubric import LoadedRubric
from .sources import CompleteRun
from .metrics_code import CODE_TENURE_METRIC_KEYS, MetricValue
from .file_type_evidence import collect_members_file_type_evidence


class RubricChangedError(RuntimeError):
    """A stored rubric version no longer matches its file."""


class RunConfigMismatchError(ValueError):
    """An existing Dagster run ID was retried with incompatible configuration."""


class ProjectPublicationPinError(ValueError):
    """A requested project publication is missing, unpublished, or for another season."""


@dataclass(frozen=True)
class RankingRunRecord:
    ranking_run_id: str
    dagster_run_id: str
    season_type: str
    season_year: int
    as_of: datetime
    rubric_version: str
    role_mapping_version: str
    project_run_id: str | None
    source_runs: dict[str, str]
    selection_evidence: dict
    status: str
    failure_reason: str | None
    is_final: bool
    snapshot_complete: bool


def read_ranking_run(
    connection: psycopg.Connection, dagster_run_id: str, *, for_update: bool = False
) -> RankingRunRecord | None:
    suffix = " FOR UPDATE" if for_update else ""
    row = connection.execute(
        """SELECT ranking_run_id::text, dagster_run_id, season_type, season_year,
                  as_of, rubric_version, role_mapping_version, project_run_id,
                  source_runs, selection_evidence, status, failure_reason, is_final,
                  snapshot_complete
           FROM horizon_ranking.ranking_runs WHERE dagster_run_id = %s""" + suffix,
        (dagster_run_id,),
    ).fetchone()
    return _ranking_run_record(row) if row else None


def read_ranking_run_by_id(
    connection: psycopg.Connection, ranking_run_id: str, *, for_update: bool = False
) -> RankingRunRecord | None:
    suffix = " FOR UPDATE" if for_update else ""
    row = connection.execute(
        """SELECT ranking_run_id::text, dagster_run_id, season_type, season_year,
                  as_of, rubric_version, role_mapping_version, project_run_id,
                  source_runs, selection_evidence, status, failure_reason, is_final,
                  snapshot_complete
           FROM horizon_ranking.ranking_runs WHERE ranking_run_id = %s""" + suffix,
        (ranking_run_id,),
    ).fetchone()
    return _ranking_run_record(row) if row else None


def _ranking_run_record(row) -> RankingRunRecord:
    return RankingRunRecord(
        ranking_run_id=row[0], dagster_run_id=row[1], season_type=row[2],
        season_year=row[3], as_of=row[4], rubric_version=row[5],
        role_mapping_version=row[6], project_run_id=row[7],
        source_runs=dict(row[8]), selection_evidence=dict(row[9]),
        status=row[10], failure_reason=row[11], is_final=row[12],
        snapshot_complete=row[13],
    )


def upsert_rubric(connection: psycopg.Connection, loaded: LoadedRubric) -> None:
    """Store a rubric version once; refuse a file that changed under the same version.

    A version is immutable after its first run, because every stored score
    points at it. Matching content is a no-op, never an overwrite.
    """

    connection.execute(
        """
        INSERT INTO horizon_ranking.rubric_versions
            (rubric_version, definition, definition_sha256)
        VALUES (%s, %s, %s)
        ON CONFLICT (rubric_version) DO NOTHING
        """,
        (loaded.version, Jsonb(loaded.definition), loaded.sha256),
    )
    stored = connection.execute(
        """
        SELECT definition_sha256 FROM horizon_ranking.rubric_versions
        WHERE rubric_version = %s
        """,
        (loaded.version,),
    ).fetchone()
    if stored is None or stored[0] != loaded.sha256:
        raise RubricChangedError(
            f"rubric {loaded.version} changed; create a new version instead"
        )


def read_season_projects(
    connection: psycopg.Connection, season_type: str, season_year: int
) -> list[ProjectRow]:
    rows = connection.execute(
        """
        SELECT project_pk, season_type, season_year, name, friendly_name,
               window_start, window_end, archived
        FROM horizon_gt_features.projects
        WHERE season_type = %s AND season_year = %s
        """,
        (season_type, season_year),
    ).fetchall()
    return [ProjectRow(*row) for row in rows]


def read_season_members(
    connection: psycopg.Connection, season_type: str, season_year: int
) -> list[ProjectMemberRow]:
    rows = connection.execute(
        """
        SELECT m.project_pk, m.authentik_user_pk, m.username, m.display_name,
               m.roles, m.role_titles, m.tenure_semesters, m.role_mapping_version
        FROM horizon_gt_features.project_members AS m
        JOIN horizon_gt_features.projects AS p USING (project_pk)
        WHERE p.season_type = %s AND p.season_year = %s
        """,
        (season_type, season_year),
    ).fetchall()
    return [
        ProjectMemberRow(
            project_pk=row[0],
            authentik_user_pk=row[1],
            username=row[2],
            display_name=row[3],
            roles=tuple(row[4]),
            role_titles=dict(row[5]),
            tenure_semesters=row[6],
            role_mapping_version=row[7],
        )
        for row in rows
    ]


def read_project_repositories(
    connection: psycopg.Connection, season_type: str, season_year: int
) -> list[tuple[str, str]]:
    """The (organization, repository) pairs of the season's non-archived projects."""

    rows = connection.execute(
        """
        SELECT r.organization, r.repository
        FROM horizon_gt_features.project_repositories AS r
        JOIN horizon_gt_features.projects AS p USING (project_pk)
        WHERE p.season_type = %s AND p.season_year = %s AND NOT p.archived
        ORDER BY r.organization, r.repository
        """,
        (season_type, season_year),
    ).fetchall()
    return [(row[0], row[1]) for row in rows]


def latest_complete_runs(
    connection: psycopg.Connection, as_of: datetime
) -> dict[tuple[str, str], CompleteRun]:
    """Each repository's most recent complete feature run at or before ``as_of``."""

    rows = connection.execute(
        """
        SELECT DISTINCT ON (organization, repository)
               organization, repository, run_id, completed_at
        FROM horizon_gt_features.pipeline_runs
        WHERE status = 'complete' AND completed_at <= %s
        ORDER BY organization, repository, completed_at DESC, run_id DESC
        """,
        (as_of,),
    ).fetchall()
    return {(row[0], row[1]): CompleteRun(row[2], row[3]) for row in rows}


def published_project_run(
    connection: psycopg.Connection, season_type: str, season_year: int
) -> str | None:
    row = connection.execute(
        """
        SELECT run_id FROM horizon_api.publications
        WHERE domain = 'projects' AND season_type = %s AND season_year = %s
        """,
        (season_type, season_year),
    ).fetchone()
    return row[0] if row else None


def validate_project_publication_pin(
    connection: psycopg.Connection, project_run_id: str | None, *,
    season_type: str, season_year: int, ranking_as_of: datetime,
) -> None:
    """Validate the immutable published run; never re-read the moving pointer."""
    if project_run_id is None:
        return
    row = connection.execute(
        """SELECT p.season_type,p.season_year,p.as_of,p.status,
                  l.season_type,l.season_year,l.as_of
           FROM horizon_projects.project_runs p
           LEFT JOIN horizon_api.publication_runs l
             ON l.domain='projects' AND l.run_id=p.run_id
           WHERE p.run_id=%s""",
        (project_run_id,),
    ).fetchone()
    if row is None:
        raise ProjectPublicationPinError("Pinned project publication has no project-run manifest.")
    if row[0] != season_type or row[1] != season_year or row[3] != "published":
        raise ProjectPublicationPinError("Pinned project run is not published for the requested season.")
    if row[4] != season_type or row[5] != season_year or row[6] != row[2]:
        raise ProjectPublicationPinError("Pinned project publication ledger is missing or inconsistent.")
    if row[2] is None or row[2].tzinfo is None or row[2] > ranking_as_of:
        raise ProjectPublicationPinError("Pinned project publication is future-dated or has invalid as_of.")


def select_project_run_for_ranking(
    connection: psycopg.Connection, *, pin_project_run: bool,
    pinned_project_run_id: str | None, season_type: str, season_year: int,
    ranking_as_of: datetime,
) -> str | None:
    """Select and validate the dispatch-time pin or current alias exactly once."""
    selected = pinned_project_run_id if pin_project_run else published_project_run(
        connection, season_type, season_year
    )
    validate_project_publication_pin(
        connection, selected, season_type=season_type, season_year=season_year,
        ranking_as_of=ranking_as_of,
    )
    return selected


def start_ranking_run(
    connection: psycopg.Connection,
    *,
    dagster_run_id: str,
    season_type: str,
    season_year: int,
    as_of: datetime,
    explicit_as_of: datetime | None,
    rubric_version: str,
    explicit_rubric_version: str | None,
    role_mapping_version: str | None,
    project_run_id: str | None,
    source_runs: dict[str, str] | None,
    pin_project_run: bool = False,
) -> tuple[RankingRunRecord, bool]:
    """Create once, or lock and validate persisted provenance on retry.

    Failed rows are terminal; rerunning the same Dagster ID replays the stored
    failure. Start a new Dagster run ID after correcting upstream data.
    """
    existing = read_ranking_run(connection, dagster_run_id, for_update=True)
    if existing is not None:
        _validate_retry(
            existing, season_type=season_type, season_year=season_year,
            explicit_as_of=explicit_as_of, rubric_version=explicit_rubric_version,
            pinned_project_run_id=project_run_id, pin_project_run=pin_project_run,
        )
        return existing, False

    if role_mapping_version is None or source_runs is None:
        raise ValueError("New ranking runs require role and source provenance.")
    row = connection.execute(
        """
        INSERT INTO horizon_ranking.ranking_runs (
            dagster_run_id, season_type, season_year, as_of, rubric_version,
            role_mapping_version, project_run_id, source_runs, status
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'running')
        ON CONFLICT (dagster_run_id) DO NOTHING
        RETURNING ranking_run_id::text
        """,
        (
            dagster_run_id, season_type, season_year, as_of, rubric_version,
            role_mapping_version, project_run_id, Jsonb(source_runs),
        ),
    ).fetchone()
    if row is not None:
        record = read_ranking_run(connection, dagster_run_id, for_update=True)
        return record, True
    existing = read_ranking_run(connection, dagster_run_id, for_update=True)
    if existing is None:
        raise RuntimeError("Ranking run insert conflicted but the existing row was not found.")
    _validate_retry(
        existing, season_type=season_type, season_year=season_year,
        explicit_as_of=explicit_as_of, rubric_version=explicit_rubric_version,
        pinned_project_run_id=project_run_id, pin_project_run=pin_project_run,
    )
    return existing, False


def _validate_retry(
    existing: RankingRunRecord, *, season_type: str, season_year: int,
    explicit_as_of: datetime | None, rubric_version: str | None,
    pinned_project_run_id: str | None = None, pin_project_run: bool = False,
) -> None:
    mismatches = []
    if existing.season_type != season_type:
        mismatches.append("season_type")
    if existing.season_year != season_year:
        mismatches.append("season_year")
    if rubric_version is not None and existing.rubric_version != rubric_version:
        mismatches.append("rubric_version")
    if explicit_as_of is not None and existing.as_of != explicit_as_of:
        mismatches.append("as_of")
    if pin_project_run and existing.project_run_id != pinned_project_run_id:
        mismatches.append("project_publication_id")
    if mismatches:
        raise RunConfigMismatchError(
            "Existing Dagster run ID has incompatible explicit configuration: "
            + ", ".join(mismatches)
        )


def validate_retry_config(
    existing: RankingRunRecord, *, season_type: str, season_year: int,
    explicit_as_of: datetime | None, rubric_version: str | None,
    pinned_project_run_id: str | None = None, pin_project_run: bool = False,
) -> None:
    _validate_retry(
        existing, season_type=season_type, season_year=season_year,
        explicit_as_of=explicit_as_of, rubric_version=rubric_version,
        pinned_project_run_id=pinned_project_run_id, pin_project_run=pin_project_run,
    )


def fail_ranking_run(
    connection: psycopg.Connection, ranking_run_id: str, reason: str
) -> None:
    connection.execute(
        """
        UPDATE horizon_ranking.ranking_runs
        SET status = 'failed', failure_reason = %s
        WHERE ranking_run_id = %s AND status = 'running'
        """,
        (reason, ranking_run_id),
    )


def assert_run_writable(connection: psycopg.Connection, ranking_run_id: str) -> RankingRunRecord:
    """Guard Track 4 metric writers: only a non-final running run is writable."""
    record = read_ranking_run_by_id(connection, ranking_run_id, for_update=True)
    if record is None or record.status != "running" or record.is_final:
        state = "missing" if record is None else f"status={record.status}, is_final={record.is_final}"
        raise RuntimeError(
            f"Ranking run {ranking_run_id!r} is immutable for writes ({state})."
        )
    return record


def count_ranked_members(connection: psycopg.Connection, ranking_run_id: str) -> int:
    row = connection.execute(
        "SELECT count(*) FROM horizon_ranking.ranked_members WHERE ranking_run_id = %s",
        (ranking_run_id,),
    ).fetchone()
    return row[0]


def replace_metric_values(connection: psycopg.Connection, ranking_run_id: str, rows: Sequence[tuple[str, str, str, MetricValue]], *, metric_keys: Sequence[str]) -> int:
    """Atomically replace a feature's metric keys in a writable ranking run."""
    from psycopg.types.json import Jsonb

    assert_run_writable(connection, ranking_run_id)
    keys = set(metric_keys)
    if not keys or any(metric.metric_key not in keys for *_prefix, metric in rows):
        raise ValueError("Metric rows must use only the explicitly replaced feature keys.")
    if len({(user_pk, project_pk, metric.metric_key) for user_pk, project_pk, _bucket, metric in rows}) != len(rows):
        raise ValueError("Feature metric rows must be unique per member, project and metric key.")
    connection.execute("DELETE FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key = ANY(%s)", (ranking_run_id, list(keys)))
    if rows:
        with connection.cursor() as cursor:
            cursor.executemany("""INSERT INTO horizon_ranking.metric_values
                (ranking_run_id,authentik_user_pk,project_pk,bucket_key,metric_key,raw_value,missing_reason,evidence)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                [(ranking_run_id, user_pk, project_pk, bucket, metric.metric_key, metric.raw_value, metric.missing_reason, Jsonb(metric.evidence)) for user_pk, project_pk, bucket, metric in rows])
    return len(rows)


def replace_ranked_members(
    connection: psycopg.Connection,
    ranking_run_id: str,
    members: Sequence[RankedMember],
    selection_evidence: dict,
) -> int:
    """Replace a running run's member snapshot, including with an empty one."""

    status = connection.execute(
        """
        SELECT status, snapshot_complete, is_final FROM horizon_ranking.ranking_runs
        WHERE ranking_run_id = %s FOR UPDATE
        """,
        (ranking_run_id,),
    ).fetchone()
    if status is None or status[0] != "running" or status[1] or status[2]:
        raise RuntimeError(
            f"Cannot snapshot members for ranking run {ranking_run_id!r}: "
            "the run is missing or no longer running."
        )
    run = read_ranking_run_by_id(connection, ranking_run_id)
    if run is None:
        raise RuntimeError("Ranking run disappeared before capability snapshot.")
    evidence = collect_members_file_type_evidence(connection, run, members)
    connection.execute(
        "DELETE FROM horizon_ranking.ranked_members WHERE ranking_run_id = %s",
        (ranking_run_id,),
    )
    updated = connection.execute(
        """UPDATE horizon_ranking.ranking_runs
           SET selection_evidence = %s, snapshot_complete = true
           WHERE ranking_run_id = %s AND status = 'running' AND NOT snapshot_complete""",
        (Jsonb(selection_evidence), ranking_run_id),
    )
    if updated.rowcount != 1:
        raise RuntimeError(
            f"Cannot replace snapshot for ranking run {ranking_run_id!r}: "
            "snapshot is already complete or the run is no longer running."
        )
    with connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO horizon_ranking.ranked_members (
                ranking_run_id, authentik_user_pk, project_pk, role, display_name,
                role_title, project_name, comparison_group, tenure_semesters,
                window_start, window_end, file_type_evidence
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (
                    ranking_run_id, member.authentik_user_pk, member.project_pk,
                    member.role, member.display_name, member.role_title,
                    member.project_name, member.comparison_group,
                    member.tenure_semesters, member.window_start, member.window_end,
                    Jsonb(evidence[index]),
                )
                for index, member in enumerate(members)
            ],
        )
    return len(members)
