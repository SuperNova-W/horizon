"""Ranking runs: open a run with its source provenance, then snapshot who is ranked.

Every later Track 4 step writes rows keyed by the ``ranking_run_id`` these
assets produce. A run is marked ``failed`` instead of scored when a project
repository has no recent complete feature run, so the website never ranks on
stale code data.
"""

# No `from __future__ import annotations` in this module: Dagster resolves the
# context and asset-input annotations at decoration time, and PEP 563 turns them
# into strings it then refuses.
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

import psycopg
from dagster import AssetExecutionContext, AssetKey, Config, Failure, MetadataValue, asset

from ..ranking import store
from ..ranking.members import (
    RoleMappingError,
    resolve_role_mapping_version,
    select_ranked_members,
    tech_lead_selection_evidence,
)
from ..ranking.rubric import DEFAULT_RUBRIC_VERSION, load_rubric
from ..ranking.sources import check_source_freshness
from ..storage import PostgresResource

_T1_1_MISSING = (
    "T1.1 tables missing: horizon_gt_features.projects, project_members and "
    "project_repositories must exist before a ranking run."
)


class RankingRunConfig(Config):
    """Which semester to rank, and as of when.

    ``as_of`` is an ISO-8601 timestamp with an offset; it defaults to now.
    """

    season_type: str
    season_year: int
    as_of: Optional[str] = None
    rubric_version: Optional[str] = None
    # Sensors set pin_project_publication=True to freeze the exact project
    # publication chosen at dispatch, including an explicitly pinned NULL.
    pin_project_publication: bool = False
    project_publication_id: Optional[str] = None


@dataclass(frozen=True)
class RankingRun:
    ranking_run_id: str
    season_type: str
    season_year: int
    as_of: datetime
    rubric_version: str
    role_mapping_version: str
    project_run_id: str | None
    source_runs: dict[str, str]
    status: str
    is_final: bool
    snapshot_complete: bool
    failure_reason: str | None


def _resolve_as_of(value: Optional[str]) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    as_of = datetime.fromisoformat(value)
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise Failure(description=f"as_of {value!r} must include a UTC offset.")
    return as_of


@asset(
    key=AssetKey(["horizon_ranking", "ranking_run"]),
    deps=[
        AssetKey(["horizon_gt_features", "persist_project_sources"]),
        AssetKey(["horizon_gt_features", "pipeline_run_completed"]),
        # ranking_run reads the projects publication pointer (T4.4 delivery); in a
        # combined run the same cycle's project publication must land first.
        AssetKey(["horizon_projects", "publish_projects"]),
    ],
    group_name="20_ranking_setup",
    kinds={"postgres"},
    owners=["team:MichaelHiddenMB"],
    tags={"spec": "T4.1"},
    description=(
        "T4.1: Opens a ranking run for one semester: stores the rubric version, the "
        "latest complete feature run per project repository and the published "
        "projects run. Fails the run when a repository has no complete run in "
        "the 8 days before as_of."
    ),
    metadata={"table": "horizon_ranking.ranking_runs", "track_owner": "team:MichaelHiddenMB"},
)
def ranking_run(
    context: AssetExecutionContext,
    config: RankingRunConfig,
    feature_store_schema: str,
    postgres: PostgresResource,
) -> RankingRun:
    if config.season_type not in ("FALL", "SPRING"):
        raise Failure(
            description=f"season_type must be FALL or SPRING, not {config.season_type!r}."
        )
    explicit_as_of = _resolve_as_of(config.as_of) if config.as_of is not None else None
    requested_as_of = explicit_as_of or datetime.now(timezone.utc)
    season = (config.season_type, config.season_year)

    try:
        with postgres.connect() as connection:
            existing = store.read_ranking_run(
                connection, context.run.run_id, for_update=True
            )
            if existing is not None:
                store.validate_retry_config(
                    existing,
                    season_type=config.season_type,
                    season_year=config.season_year,
                    explicit_as_of=explicit_as_of,
                    rubric_version=config.rubric_version,
                    pinned_project_run_id=config.project_publication_id,
                    pin_project_run=config.pin_project_publication,
                )
            effective_rubric_version = (
                config.rubric_version
                or (existing.rubric_version if existing else DEFAULT_RUBRIC_VERSION)
            )
            loaded = load_rubric(effective_rubric_version)
            store.upsert_rubric(connection, loaded)
            freshness = None
            if existing is None:
                projects = store.read_season_projects(connection, *season)
                members = store.read_season_members(connection, *season)
                role_mapping_version = resolve_role_mapping_version(projects, members)
                freshness = check_source_freshness(
                    store.read_project_repositories(connection, *season),
                    store.latest_complete_runs(connection, requested_as_of),
                    requested_as_of,
                )
                project_run_id = store.select_project_run_for_ranking(
                    connection, pin_project_run=config.pin_project_publication,
                    pinned_project_run_id=config.project_publication_id,
                    season_type=config.season_type, season_year=config.season_year,
                    ranking_as_of=requested_as_of,
                )
                source_runs = freshness.source_runs
            else:
                role_mapping_version = None
                project_run_id = (
                    config.project_publication_id if config.pin_project_publication else None
                )
                source_runs = None

            record, created = store.start_ranking_run(
                connection,
                dagster_run_id=context.run.run_id,
                season_type=config.season_type,
                season_year=config.season_year,
                as_of=existing.as_of if existing else requested_as_of,
                explicit_as_of=explicit_as_of,
                rubric_version=loaded.version,
                explicit_rubric_version=config.rubric_version,
                role_mapping_version=role_mapping_version,
                project_run_id=project_run_id,
                source_runs=source_runs,
                pin_project_run=config.pin_project_publication,
            )
            if created and freshness is not None and not freshness.is_fresh:
                failure_reason = (
                    "No complete feature run in the 8 days before as_of for: "
                    + ", ".join(freshness.stale)
                )
                store.fail_ranking_run(connection, record.ranking_run_id, failure_reason)
                record = store.read_ranking_run_by_id(connection, record.ranking_run_id)
    except psycopg.errors.UndefinedTable as error:
        raise Failure(description=_T1_1_MISSING) from error
    except (
        store.RubricChangedError,
        store.RunConfigMismatchError,
        store.ProjectPublicationPinError,
        RoleMappingError,
    ) as error:
        raise Failure(description=str(error)) from error

    # Raised only after the connection block commits, so the failed row stays.
    if record.status == "failed":
        raise Failure(
            description=record.failure_reason or "This Dagster run ID is terminally failed; retry with a new run ID.",
            metadata={"ranking_run_id": MetadataValue.text(record.ranking_run_id)},
        )

    context.add_output_metadata(
        {
            "ranking_run_id": MetadataValue.text(record.ranking_run_id),
            "season": MetadataValue.text(f"{record.season_type} {record.season_year}"),
            "as_of": MetadataValue.text(record.as_of.isoformat()),
            "rubric_version": MetadataValue.text(record.rubric_version),
            "role_mapping_version": MetadataValue.text(record.role_mapping_version),
            "source_runs": MetadataValue.int(len(record.source_runs)),
            "source_run_ids": MetadataValue.json(record.source_runs),
            "project_run_id": MetadataValue.text(record.project_run_id or "none published"),
            "status": MetadataValue.text(record.status),
            "is_final": MetadataValue.bool(record.is_final),
            "snapshot_complete": MetadataValue.bool(record.snapshot_complete),
            "persisted_rows": MetadataValue.int(1),
            "null_rows": MetadataValue.int(0),
        }
    )
    return RankingRun(
        record.ranking_run_id, record.season_type, record.season_year,
        record.as_of, record.rubric_version, record.role_mapping_version,
        record.project_run_id, record.source_runs, record.status,
        record.is_final, record.snapshot_complete, record.failure_reason,
    )


@asset(
    key=AssetKey(["horizon_ranking", "ranked_members"]),
    group_name="20_ranking_setup",
    kinds={"postgres"},
    owners=["team:MichaelHiddenMB"],
    tags={"spec": "T4.1"},
    description=(
        "T4.1: Snapshots who is ranked in which role for the run: tech leads in one "
        "club-wide group, engineers per project. PMs, designers and project "
        "leads are not ranked in the pilot; archived projects are skipped."
    ),
    metadata={"table": "horizon_ranking.ranked_members", "track_owner": "team:MichaelHiddenMB"},
)
def ranked_members(
    context: AssetExecutionContext,
    ranking_run: RankingRun,
    postgres: PostgresResource,
) -> int:
    season = (ranking_run.season_type, ranking_run.season_year)
    with postgres.connect() as connection:
        persisted = store.read_ranking_run_by_id(connection, ranking_run.ranking_run_id)
        if persisted is None:
            raise Failure(description=f"Ranking run {ranking_run.ranking_run_id!r} is missing.")
        if persisted.snapshot_complete or persisted.status != "running" or persisted.is_final:
            rows = store.count_ranked_members(connection, ranking_run.ranking_run_id)
            evidence = persisted.selection_evidence
            roles = Counter(dict(connection.execute(
                "SELECT role, count(*) FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s GROUP BY role",
                (ranking_run.ranking_run_id,),
            ).fetchall()))
        else:
            projects = store.read_season_projects(connection, *season)
            members = store.read_season_members(connection, *season)
            ranked = select_ranked_members(projects, members, ranking_run.as_of)
            evidence = tech_lead_selection_evidence(projects, members)
            rows = store.replace_ranked_members(
                connection, ranking_run.ranking_run_id, ranked, evidence
            )
            roles = Counter(member.role for member in ranked)

    context.add_output_metadata(
        {
            "ranking_run_id": MetadataValue.text(ranking_run.ranking_run_id),
            "persisted_rows": MetadataValue.int(rows),
            "engineers": MetadataValue.int(roles["engineer"]),
            "tech_leads": MetadataValue.int(roles["tech_lead"]),
            "null_rows": MetadataValue.int(0),
            "private_selected_tech_lead_contexts": MetadataValue.int(
                len(evidence)
            ),
        }
    )
    return rows
