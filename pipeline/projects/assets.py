"""T5.3 SOW source ingestion, project runs and task breakdown assets."""
import json
import hashlib
import re
import tempfile
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

from dagster import AssetExecutionContext, AssetIn, AssetKey, Config, Failure, MetadataValue, asset
from pydantic import Field
from psycopg.types.json import Jsonb

from ..config import PipelineConfigError, get_pipeline_settings
from ..identity import resolve_gitea_login
from ..monitoring import SOURCE_RETRY_POLICY
from ..project_settings import unwanted_sow_projects
from ..resources import PeoplePortalClient, PeoplePortalError, SowBreakdownClient, SowSourceUnavailable
from ..source_fetches import lock_source_fetch_scope, record_complete_source_fetch
from ..llm import is_unavailable, output_budget, thinking
from ..storage import PostgresResource
from ..academic_calendar import schedule_window, teaching_weeks, work_window
from ..academic_calendar import semester as academic_semester
from .sow_breakdown import schedule_tasks
from .sow_breakdown import (
    PROMPT_VERSION, Breakdown, SowPayloadError, build_messages, document_text,
    parse_sow_export, structured_call, validate_download,
)
from .sow_matching import (PROMPT_VERSION as MATCH_PROMPT_VERSION, batches as match_batches,
                           validate_batch_output, merge_matches, build_status, content_sha256,
                           derive_completion, judgment_keys, links_from_judgments, pair_judgments,
                           unresolved_pr_numbers,
                           pr_evidence_key, task_model_input, task_sha256)
from . import auto_note, commit_evidence, proof, retrieval
from .project_prompts import load_project_prompts, with_project_prompt


class SowRunConfig(Config):
    season_type: Optional[str] = None
    season_year: Optional[int] = Field(default=None, ge=2000, le=2200)


class ProjectRunConfig(Config):
    season_type: str
    season_year: int = Field(ge=2000, le=2200)
    as_of: Optional[str] = None


@dataclass(frozen=True)
class SowDocumentRef:
    sow_id: str
    project_pk: str
    season_type: str
    season_year: int
    file_name: str
    content_type: str
    sha256: str
    uploaded_by_pk: str
    uploaded_at: datetime


@dataclass(frozen=True)
class ProjectRun:
    run_id: str
    season_type: str
    season_year: int
    as_of: datetime
    source_runs: dict[str, str]
    status: str


def _season(config: SowRunConfig) -> tuple[str, int]:
    settings = get_pipeline_settings()
    season_type = (config.season_type or settings.season_type or "").upper()
    season_year = config.season_year or settings.season_year
    if season_type not in {"FALL", "SPRING"} or not season_year or not 2000 <= int(season_year) <= 2200:
        raise Failure(description="SOW source config requires season_type FALL/SPRING and season_year.")
    return season_type, int(season_year)


def _sow_export_version(export: list[dict[str, Any]]) -> str:
    """Fingerprint validated persisted metadata without volatile signed URLs."""
    stable = sorted(
        ({key: (value.isoformat() if isinstance(value, datetime) else value)
          for key, value in row.items() if key != "download_url"} for row in export),
        key=lambda row: row["sow_id"],
    )
    payload = json.dumps(stable, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _persisted_sow_documents(postgres, season_type: str, season_year: int) -> list[tuple]:
    with postgres.connect() as connection:
        return connection.execute(
            """SELECT sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,
                      uploaded_by_pk,uploaded_at
                 FROM horizon_projects.sow_documents
                WHERE season_type=%s AND season_year=%s AND is_current ORDER BY project_pk""",
            (season_type, season_year),
        ).fetchall()


def _read_pool_sow_file(postgres, project_pk: str, season_type: str, season_year: int,
                        sha256: str) -> bytes:
    """Read the pool's private SOW bytes using the persisted project/org mapping."""
    with postgres.connect() as connection:
        row = connection.execute(
            """SELECT f.content FROM horizon_projects.sow_files f
                 JOIN horizon_gt_features.projects p ON p.gitea_org=f.gitea_org
                WHERE p.project_pk=%s AND f.season_type=%s AND f.season_year=%s
                  AND f.sha256=%s""",
            (project_pk, season_type, season_year, sha256),
        ).fetchone()
    if row is None:
        raise SowSourceUnavailable("Persisted SOW file is unavailable for this pool.")
    return bytes(row[0])


def _aware_as_of(value: Optional[str]) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise Failure(description="as_of must be an ISO-8601 timestamp with a UTC offset.") from exc
    if result.tzinfo is None or result.utcoffset() is None:
        raise Failure(description="as_of must include a UTC offset.")
    return result


def _held_sow(connection, item: dict[str, Any], season_type: str, season_year: int) -> SowDocumentRef | None:
    """The current document to keep instead of ``item``, when ``item`` revises a SOW that this
    semester already broke down and no admin has accepted the revision."""

    row = connection.execute(
        """SELECT d.sow_id,d.project_pk,d.season_type,d.season_year,d.file_name,d.content_type,d.sha256,
                  d.uploaded_by_pk,d.uploaded_at
             FROM horizon_projects.sow_documents d
            WHERE d.project_pk=%s AND d.season_type=%s AND d.season_year=%s AND d.is_current
              AND d.sha256<>%s
              AND EXISTS (SELECT 1 FROM horizon_projects.sow_breakdowns b
                           WHERE b.sow_id=d.sow_id AND b.sha256=d.sha256 AND b.status='complete')
              AND NOT EXISTS (SELECT 1 FROM horizon_projects.sow_revisions r
                               WHERE r.season_type=d.season_type AND r.season_year=d.season_year
                                 AND r.project_pk=d.project_pk AND r.pending_sha256=%s
                                 AND r.accepted_at IS NOT NULL)""",
        (item["project_pk"], season_type, season_year, item["sha256"], item["sha256"])).fetchone()
    return SowDocumentRef(*row) if row else None


def _record_held_revision(connection, item: dict[str, Any], held: SowDocumentRef, run_id: str) -> None:
    connection.execute(
        """INSERT INTO horizon_projects.sow_revisions
           (season_type,season_year,project_pk,pending_sha256,pending_sow_id,pending_file_name,held_sow_id)
           VALUES (%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (season_type,season_year,project_pk,pending_sha256)
           DO UPDATE SET last_seen_at=now(),held_sow_id=EXCLUDED.held_sow_id""",
        (held.season_type, held.season_year, held.project_pk, item["sha256"], item["sow_id"],
         item["file_name"], held.sow_id))
    # The held document is what this fetch keeps: it counts as seen, so it stays current.
    connection.execute("UPDATE horizon_projects.sow_documents SET last_seen_fetch_run_id=%s WHERE sow_id=%s",
                       (run_id, held.sow_id))


@asset(
    key=AssetKey(["horizon_projects", "sow_documents"]),
    deps=[AssetKey(["horizon_gt_features", "feature_store_schema"]),
          AssetKey(["horizon_gt_features", "persist_project_sources"])],
    retry_policy=SOURCE_RETRY_POLICY,
    group_name="02_optional_sources",
    kinds={"peopleportal", "postgres", "python"},
    owners=["team:innovateshah"],
    tags={"spec": "T5.3"},
    description=("T5.3: validate the semester SOW export, download each source file to verify its size, "
                 "type and SHA-256, then reconcile current metadata and successful-fetch evidence atomically."),
    metadata={"table": "horizon_projects.sow_documents", "source_key": "sows", "privacy": "private"},
)
def sow_documents(
    context: AssetExecutionContext,
    config: SowRunConfig,
    peopleportal: PeoplePortalClient,
    postgres: PostgresResource,
) -> list[SowDocumentRef]:
    season_type, season_year = _season(config)
    retrieved_at = datetime.now(timezone.utc)
    # The signals job runs with an explicit offline roster resource. Its only
    # SOW authority is the metadata captured by the pool phase.
    if getattr(peopleportal, "stage2_offline", False):
        rows = _persisted_sow_documents(postgres, season_type, season_year)
        refs = [SowDocumentRef(*row) for row in rows]
        context.add_output_metadata({
            "dagster_run_id": MetadataValue.text(context.run.run_id),
            "season": MetadataValue.text(f"{season_type}-{season_year}"),
            "source_status": MetadataValue.text("persisted_pool"),
            "sow_documents": MetadataValue.int(len(refs)),
            "persisted_sow_documents": MetadataValue.int(len(refs)),
            "current_sow_documents": MetadataValue.int(len(refs)),
            "verified_downloads": MetadataValue.int(0),
            "replay": MetadataValue.bool(False),
            "raw_files_or_urls_persisted": MetadataValue.bool(False),
        })
        return refs
    try:
        export = peopleportal.get_sows(season_type, season_year)
    except SowSourceUnavailable as exc:
        context.log.warning(
            f"SOW source unavailable for {season_type}-{season_year}; retaining stored current SOW documents "
            f"({type(exc).__name__})."
        )
        with postgres.connect() as connection:
            connection.execute(
                """UPDATE horizon_projects.sow_documents SET is_current=FALSE
                     WHERE season_type=%s AND season_year=%s AND is_current AND project_pk=ANY(%s)""",
                (season_type, season_year, sorted(unwanted_sow_projects(connection, season_type, season_year))))
            rows = connection.execute(
                """SELECT sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,
                          uploaded_by_pk,uploaded_at
                     FROM horizon_projects.sow_documents
                    WHERE season_type=%s AND season_year=%s AND is_current ORDER BY project_pk""",
                (season_type, season_year),
            ).fetchall()
        refs = [SowDocumentRef(*row) for row in rows]
        context.add_output_metadata({
            "dagster_run_id": MetadataValue.text(context.run.run_id),
            "season": MetadataValue.text(f"{season_type}-{season_year}"),
            "source_status": MetadataValue.text("source_unavailable"),
            "sow_documents": MetadataValue.int(len(refs)),
            "persisted_sow_documents": MetadataValue.int(len(refs)),
            "current_sow_documents": MetadataValue.int(len(refs)),
            "verified_downloads": MetadataValue.int(0),
            "replay": MetadataValue.bool(False),
            "raw_files_or_urls_persisted": MetadataValue.bool(False),
        })
        return refs
    with postgres.connect() as connection:
        unwanted = unwanted_sow_projects(connection, season_type, season_year)
    # Not stored, so its earlier document stops being current and no SOW stage sees the project.
    export = [item for item in export if item["project_pk"] not in unwanted]
    source_version = _sow_export_version(export)
    if export:
        with postgres.connect() as connection:
            valid_projects = {row[0] for row in connection.execute(
                """SELECT project_pk FROM horizon_gt_features.projects
                     WHERE season_type=%s AND season_year=%s""", (season_type, season_year)
            ).fetchall()}
        if any(item["project_pk"] not in valid_projects for item in export):
            raise Failure(description="SOW export contains a project outside the persisted semester roster.")
    # Verify all objects before opening the caller-owned DB transaction. A
    # malformed row, unsafe URL or corrupt download cannot partially advance
    # current markers or source-fetch evidence.
    validated: list[tuple[dict[str, Any], bytes]] = []
    for item in export:
        content = peopleportal.download_sow(item["download_url"])
        validate_download(item, content)
        validated.append((item, content))
    refs = [SowDocumentRef(item["sow_id"], item["project_pk"], season_type, season_year,
                           item["file_name"], item["content_type"], item["sha256"],
                           item["uploaded_by"], item["uploaded_at"]) for item, _ in validated]
    replay = False
    with postgres.connect() as connection:
        completed = lock_source_fetch_scope(
            connection, source_key="sows", season_type=season_type, season_year=season_year,
            retrieved_at=retrieved_at, dagster_run_id=context.run.run_id,
        )
        # The semester keeps its first SOW breakdown: a revised file for a project that already
        # has one is held, and the document already broken down stays current.
        held = {item["sow_id"]: ref for item, _ in validated
                if (ref := _held_sow(connection, item, season_type, season_year)) is not None}
        refs = [held.get(ref.sow_id, ref) for ref in refs]
        if completed is not None:
            seen = connection.execute(
                """SELECT sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,
                          uploaded_by_pk,uploaded_at
                     FROM horizon_projects.sow_documents WHERE sow_id = ANY(%s)
                       AND season_type=%s AND season_year=%s ORDER BY sow_id""",
                ([ref.sow_id for ref in refs], season_type, season_year),
            ).fetchall()
            expected = sorted((ref.sow_id, ref.project_pk, ref.season_type, ref.season_year, ref.file_name,
                               ref.content_type, ref.sha256, ref.uploaded_by_pk, ref.uploaded_at) for ref in refs)
            if (sorted(tuple(row) for row in seen) != expected
                    or completed.row_counts != {"sow_documents": len(export)}
                    or completed.source_version != source_version):
                raise Failure(description="A completed SOW fetch run cannot be replayed with different source metadata.")
            retrieved_at = completed.retrieved_at
            replay = True
        if replay:
            pass
        else:
            # The per-season advisory transaction lock is held through current
            # marker reconciliation and source proof. A retrieval that began
            # before a newer completed export cannot rewind that export.
            for item, _content in validated:
                if item["sow_id"] in held:
                    _record_held_revision(connection, item, held[item["sow_id"]], context.run.run_id)
                    context.log.warning(
                        f"Revised SOW for {item['project_pk']} held: the semester keeps its first breakdown. "
                        "Accept it with scripts/sow_freeze.py to break it down again.")
                    continue
                project = connection.execute(
                    """SELECT gitea_org,friendly_name FROM horizon_gt_features.projects
                         WHERE project_pk=%s AND season_type=%s AND season_year=%s""",
                    (item["project_pk"], season_type, season_year),
                ).fetchone()
                if project is None:
                    raise Failure(description="SOW export project mapping is absent from the persisted project roster.")
                content = next(data for candidate, data in validated if candidate["sow_id"] == item["sow_id"])
                connection.execute(
                    """INSERT INTO horizon_projects.sow_files
                       (season_type,season_year,gitea_org,project_name,file_name,content_type,sha256,content)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT (season_type,season_year,gitea_org) DO UPDATE SET
                         project_name=EXCLUDED.project_name,file_name=EXCLUDED.file_name,
                         content_type=EXCLUDED.content_type,sha256=EXCLUDED.sha256,
                         -- The database SOW source reports uploaded_at as immutable upload
                         -- metadata, so it may only move when the file itself changes.
                         uploaded_at=CASE WHEN horizon_projects.sow_files.sha256 IS DISTINCT FROM EXCLUDED.sha256
                                          THEN now() ELSE horizon_projects.sow_files.uploaded_at END,
                         content=EXCLUDED.content""",
                    (season_type, season_year, project[0], project[1], item["file_name"],
                     item["content_type"], item["sha256"], content),
                )
                existing = connection.execute(
                    """SELECT project_pk,season_type,season_year,file_name,content_type,sha256,
                              uploaded_by_pk,uploaded_at
                         FROM horizon_projects.sow_documents WHERE sow_id=%s FOR UPDATE""",
                    (item["sow_id"],),
                ).fetchone()
                immutable = (item["project_pk"], season_type, season_year, item["file_name"],
                             item["content_type"], item["sha256"], item["uploaded_by"], item["uploaded_at"])
                if existing is not None and tuple(existing) != immutable:
                    raise Failure(description=f"Source SOW {item['sow_id']} changed immutable upload metadata; refusing silent mutation.")
                connection.execute(
                    """UPDATE horizon_projects.sow_documents SET is_current=FALSE
                         WHERE project_pk=%s AND season_type=%s AND season_year=%s
                           AND sow_id<>%s AND is_current""",
                    (item["project_pk"], season_type, season_year, item["sow_id"]),
                )
                connection.execute(
                    """INSERT INTO horizon_projects.sow_documents
                       (sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,
                        uploaded_by_pk,uploaded_at,retrieved_at,is_current,last_seen_fetch_run_id)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,TRUE,%s)
                       ON CONFLICT (sow_id) DO UPDATE SET retrieved_at=EXCLUDED.retrieved_at,
                         is_current=TRUE,last_seen_fetch_run_id=EXCLUDED.last_seen_fetch_run_id""",
                    (item["sow_id"], item["project_pk"], season_type, season_year, item["file_name"],
                     item["content_type"], item["sha256"], item["uploaded_by"], item["uploaded_at"],
                     retrieved_at, context.run.run_id),
                )
                connection.execute(
                    """UPDATE horizon_projects.sow_revisions SET applied_at=now()
                         WHERE season_type=%s AND season_year=%s AND project_pk=%s AND pending_sha256=%s
                           AND accepted_at IS NOT NULL AND applied_at IS NULL""",
                    (season_type, season_year, item["project_pk"], item["sha256"]))
            connection.execute(
                """UPDATE horizon_projects.sow_documents SET is_current=FALSE
                     WHERE season_type=%s AND season_year=%s AND is_current
                       AND last_seen_fetch_run_id<>%s""",
                (season_type, season_year, context.run.run_id),
            )
            actual = connection.execute(
                """SELECT count(*) FROM horizon_projects.sow_documents
                     WHERE last_seen_fetch_run_id=%s AND season_type=%s AND season_year=%s""",
                (context.run.run_id, season_type, season_year),
            ).fetchone()[0]
            record_complete_source_fetch(
                connection, dagster_run_id=context.run.run_id, source_key="sows", season_type=season_type,
                season_year=season_year, retrieved_at=retrieved_at,
                expected_counts={"sow_documents": len(export)}, actual_counts={"sow_documents": actual},
                source_version=source_version,
            )
        persisted_docs = connection.execute(
            """SELECT count(*) FROM horizon_projects.sow_documents
                 WHERE sow_id=ANY(%s) AND season_type=%s AND season_year=%s""",
            ([item["sow_id"] for item, _ in validated], season_type, season_year),
        ).fetchone()[0]
        current_docs = connection.execute(
            """SELECT count(*) FROM horizon_projects.sow_documents
                 WHERE season_type=%s AND season_year=%s AND is_current""", (season_type, season_year),
        ).fetchone()[0]
    context.add_output_metadata({"dagster_run_id": MetadataValue.text(context.run.run_id),
                                 "season": MetadataValue.text(f"{season_type}-{season_year}"),
                                 "sow_documents": MetadataValue.int(len(refs)),
                                 "persisted_sow_documents": MetadataValue.int(persisted_docs),
                                 "current_sow_documents": MetadataValue.int(current_docs),
                                 "verified_downloads": MetadataValue.int(len(validated)),
                                 "source_status": MetadataValue.text("available"),
                                 "replay": MetadataValue.bool(replay),
                                 "raw_files_or_urls_persisted": MetadataValue.bool(False)})
    return refs


@asset(
    key=AssetKey(["horizon_projects", "project_run"]),
    deps=[AssetKey(["horizon_gt_features", "persist_project_sources"]),
          AssetKey(["horizon_gt_features", "pipeline_run_completed"]),
          AssetKey(["horizon_projects", "sow_documents"])],
    group_name="10_project_calculation",
    kinds={"postgres", "python"},
    owners=["team:innovateshah"],
    tags={"spec": "T5.3"},
    description=("T5.3: open an immutable project-run record keyed by the Dagster run ID and "
                 "snapshot the latest complete project-repository run completed no later than as_of."),
    metadata={"table": "horizon_projects.project_runs", "privacy": "private"},
)
def project_run(context: AssetExecutionContext, config: ProjectRunConfig,
                feature_store_schema: str, postgres: PostgresResource) -> ProjectRun:
    if config.season_type not in {"FALL", "SPRING"} or config.season_year < 2000:
        raise Failure(description="Project run needs a valid season_type and season_year.")
    requested_as_of = _aware_as_of(config.as_of)
    with postgres.connect() as connection:
        existing = connection.execute(
            "SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s FOR UPDATE",
            (context.run.run_id,),
        ).fetchone()
        if existing:
            if (existing[0], existing[1]) != (config.season_type, config.season_year):
                raise Failure(description="Dagster run ID already belongs to a different project-run season.")
            if config.as_of is not None and existing[2] != requested_as_of:
                raise Failure(description="A Dagster project run ID cannot change its explicit as_of value on retry.")
            if existing[4] != "running":
                raise Failure(description=f"Project run {context.run.run_id} is {existing[4]}; completed or failed run IDs are immutable.")
            record = ProjectRun(context.run.run_id, existing[0], existing[1], existing[2], dict(existing[3]), existing[4])
        else:
            rows = connection.execute(
                """SELECT pr.organization,pr.repository,latest.run_id
                     FROM horizon_gt_features.project_repositories pr
                     JOIN horizon_gt_features.projects p ON p.project_pk=pr.project_pk
                     JOIN LATERAL (
                       SELECT run_id FROM horizon_gt_features.pipeline_runs r
                        WHERE r.organization=pr.organization AND r.repository=pr.repository
                          AND r.status='complete' AND r.completed_at<=%s
                        ORDER BY r.completed_at DESC,r.run_id DESC LIMIT 1
                     ) latest ON TRUE
                    WHERE p.season_type=%s AND p.season_year=%s AND p.archived=FALSE
                    ORDER BY pr.organization,pr.repository""",
                (requested_as_of, config.season_type, config.season_year),
            ).fetchall()
            source_runs = {f"{org}/{repo}": run_id for org, repo, run_id in rows}
            pool_run_id = context.run.tags.get("horizon/pool_run_id")
            connection.execute(
                """INSERT INTO horizon_projects.project_runs
                   (run_id,season_type,season_year,as_of,source_runs,status,pool_run_id)
                   VALUES (%s,%s,%s,%s,%s,'running',%s)""",
                (context.run.run_id, config.season_type, config.season_year, requested_as_of,
                 Jsonb(source_runs), pool_run_id),
            )
            record = ProjectRun(context.run.run_id, config.season_type, config.season_year,
                                requested_as_of, source_runs, "running")
    context.add_output_metadata({"run_id": MetadataValue.text(record.run_id),
                                 "as_of": MetadataValue.text(record.as_of.isoformat()),
                                 "source_repositories": MetadataValue.int(len(record.source_runs)),
                                 "status": MetadataValue.text(record.status)})
    return record


def _resolve_assignees(task: Any, document_text_value: str, roster: list[Any]) -> tuple[list[str], list[dict[str, Any]], list[str]]:
    assigned: set[str] = set()
    evidence: list[dict[str, Any]] = []
    warnings: list[str] = []
    for claim in task.assignees:
        citation_supported = bool(claim.source_ref.strip()) and claim.source_ref.casefold() in document_text_value.casefold()
        quote_ok = bool(claim.source_text.strip()) and claim.source_text in document_text_value
        if claim.user_pk:
            token_ok = bool(re.search(
                rf"(?<![A-Za-z0-9_-]){re.escape(claim.user_pk)}(?![A-Za-z0-9_-])",
                claim.source_text,
            ))
        elif claim.username:
            login = re.escape(claim.username)
            token_ok = bool(re.search(
                rf"(?:@{login}(?![A-Za-z0-9_-])|(?:username|login|assignee)\s*[:=]?\s*{login}(?![A-Za-z0-9_-])|^\s*{login}\s*$)",
                claim.source_text,
                flags=re.IGNORECASE,
            ))
        else:
            token_ok = False
        identifier_supported = token_ok
        pk_candidates = {member[0] for member in roster}
        usernames = [row[1] for row in roster]
        roster_members = [type("RosterMember", (), {"authentik_user_pk": row[0], "username": row[1]}) for row in roster]
        pk_resolution = claim.user_pk if claim.user_pk in pk_candidates else None
        login_resolution = resolve_gitea_login(claim.username, roster_members) if claim.username else None
        resolved = pk_resolution or login_resolution
        # Assignment evidence can live in a distinct source section from the
        # task description. The full parsed document proves the quote; keeping
        # its own source_ref preserves that independent provenance.
        status = "resolved" if citation_supported and quote_ok and identifier_supported and resolved else "unresolved"
        if claim.username and sum((u or "").casefold() == claim.username.casefold() for u in usernames) > 1:
            status, resolved = "ambiguous", None
        if claim.user_pk and claim.username and (pk_resolution is None or login_resolution is None or claim.user_pk != login_resolution):
            status, resolved = "unresolved", None
        if status == "resolved":
            assigned.add(resolved)
        else:
            warnings.append(f"{task.task_key}: assignee identifier was {status}; no owner assigned.")
        evidence.append({"source_text": claim.source_text, "source_ref": claim.source_ref,
                         "resolution": {"claimed_user_pk": claim.user_pk, "claimed_username": claim.username,
                                        "resolved_user_pk": resolved}, "status": status})
    return sorted(assigned), evidence, warnings


def pin_season_prompt(connection, season_type: str, season_year: int) -> str:
    """The season's breakdown prompt version, pinned to the current one on first use.

    The breakdown runs once per semester: a prompt change made mid-semester applies from the next
    semester on, unless an admin re-pins the season with scripts/sow_freeze.py.
    """
    connection.execute(
        """INSERT INTO horizon_projects.sow_breakdown_seasons (season_type,season_year,prompt_version)
           VALUES (%s,%s,%s) ON CONFLICT (season_type,season_year) DO NOTHING""",
        (season_type, season_year, PROMPT_VERSION))
    return connection.execute(
        """SELECT prompt_version FROM horizon_projects.sow_breakdown_seasons
             WHERE season_type=%s AND season_year=%s""", (season_type, season_year)).fetchone()[0]


@asset(
    key=AssetKey(["horizon_projects", "sow_tasks"]),
    ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
         "sow_documents": AssetIn(["horizon_projects", "sow_documents"])},
    group_name="10_project_calculation",
    kinds={"anthropic", "postgres", "python"},
    owners=["team:innovateshah"],
    tags={"spec": "T5.3"},
    description=("T5.3: create an immutable, privately stored structured breakdown for each current SOW; "
                 "cache by exact (sow_id, sha256, prompt_version), validate dates and roster-supported assignees."),
    metadata={"table": "horizon_projects.sow_tasks", "prompt_version": PROMPT_VERSION,
              "raw_output": "private", "privacy": "private"},
)
def sow_tasks(context: AssetExecutionContext, project_run: ProjectRun,
              sow_documents: list[SowDocumentRef], peopleportal: PeoplePortalClient,
              breakdown_client: SowBreakdownClient, postgres: PostgresResource) -> dict[str, int]:
    model = breakdown_client.require_model()
    if project_run.status != "running":
        raise Failure(description=f"Project run {project_run.run_id} is not running; SOW breakdown cannot mutate it.")
    counts = {"cached": 0, "broken_down": 0, "reused_stale": 0, "failed_projects": 0, "tasks": 0,
              "resolved_assignees": 0, "unresolved_assignees": 0}
    newly_inserted_tasks = 0
    failures: list[str] = []
    refs = {row.sow_id: row for row in sow_documents}
    with postgres.connect() as connection:
        season_prompt = pin_season_prompt(connection, project_run.season_type, project_run.season_year)
    with postgres.connect() as connection:
        current = connection.execute(
            """SELECT sow_id,project_pk,season_type,season_year,file_name,content_type,sha256,
                      uploaded_by_pk,uploaded_at
                 FROM horizon_projects.sow_documents WHERE season_type=%s AND season_year=%s AND is_current
                 ORDER BY project_pk""", (project_run.season_type, project_run.season_year)
        ).fetchall()
        projects = {row[0]: row for row in connection.execute(
            """SELECT project_pk,friendly_name,window_start,window_end FROM horizon_gt_features.projects
                 WHERE season_type=%s AND season_year=%s AND archived=FALSE""",
            (project_run.season_type, project_run.season_year)).fetchall()}
    for row in current:
        sow_id, project_pk, season_type, season_year, file_name, content_type, sha256, uploaded_by, uploaded_at = row
        if sow_id not in refs or refs[sow_id].sha256 != sha256:
            failures.append(f"{project_pk}: current source metadata is not the selected SOW export.")
            counts["failed_projects"] += 1
            continue
        try:
            if project_pk not in projects:
                raise ValueError("SOW project is absent from the season project roster")
            project_name, window_start, window_end = projects[project_pk][1:]
            window_start, window_end = work_window(project_run.season_type, project_run.season_year,
                                                   window_start, window_end)
            with postgres.connect() as connection:
                cached = connection.execute(
                    """SELECT breakdown_id FROM horizon_projects.sow_breakdowns
                         WHERE sow_id=%s AND sha256=%s AND prompt_version=%s AND status='complete'""",
                    (sow_id, sha256, season_prompt),
                ).fetchone()
                roster = connection.execute(
                    """SELECT authentik_user_pk,username FROM horizon_gt_features.project_members
                         WHERE project_pk=%s ORDER BY authentik_user_pk""", (project_pk,)
                ).fetchall()
            if cached:
                counts["cached"] += 1
                continue
            def reuse_latest_completed() -> bool:
                with postgres.connect() as connection:
                    previous = connection.execute(
                        """SELECT breakdown_id FROM horizon_projects.sow_breakdowns
                             WHERE sow_id=%s AND sha256=%s AND status='complete'
                             ORDER BY (prompt_version=%s) DESC,created_at DESC,breakdown_id DESC LIMIT 1""",
                        (sow_id, sha256, season_prompt),
                    ).fetchone()
                if previous is None:
                    return False
                counts["reused_stale"] += 1
                context.log.warning(
                    f"SOW file unavailable for {project_pk}; reusing completed breakdown "
                    f"{previous[0]} (stale relative to the current source read)."
                )
                return True

            try:
                if getattr(peopleportal, "stage2_offline", False):
                    content = _read_pool_sow_file(postgres, project_pk, season_type, season_year, sha256)
                    validate_download({"sow_id": sow_id, "file_name": file_name,
                                       "content_type": content_type, "sha256": sha256,
                                       "size_bytes": len(content)}, content)
                else:
                    fresh = peopleportal.get_sows(season_type, season_year)
                    metadata = next((doc for doc in fresh if doc["sow_id"] == sow_id), None)
                    if metadata is None or metadata["sha256"] != sha256 or metadata["project_pk"] != project_pk:
                        raise ValueError("Fresh People Portal metadata no longer matches the selected SOW source ID and SHA.")
                    content = peopleportal.download_sow(metadata["download_url"])
                    validate_download(metadata, content)
                # A uniquely owned short-lived file makes cleanup explicit even if
                # parsing or the model call raises. No path crosses the asset edge.
                suffix = Path(file_name).suffix.lower()
                with tempfile.TemporaryDirectory(prefix="horizon-sow-") as temp_dir:
                    path = Path(temp_dir) / ("source" + suffix)
                    path.write_bytes(content)
                    private_text = document_text(file_name, content_type, path.read_bytes())
                    if private_text is None:
                        from pypdf import PdfReader
                        private_text = "\n".join(page.extract_text() or "" for page in PdfReader(path).pages)
                    term = academic_semester(project_run.season_type, project_run.season_year)
                    pace_window = schedule_window(term, window_start) if term is not None else None
                    system, messages = build_messages(file_name=file_name, content_type=content_type,
                        content=path.read_bytes(), project_name=project_name, window_start=window_start,
                        window_end=window_end, today=project_run.as_of.astimezone(ZoneInfo("America/New_York")).date(),
                        calendar=term.describe() if term is not None else None, schedule_window=pace_window,
                        weeks=teaching_weeks(term, pace_window) if term is not None else None,
                        prompt_version=season_prompt)
            except Exception:
                if reuse_latest_completed():
                    continue
                raise
            used_models: list[str] = []
            result, raw = structured_call(breakdown_client.client(), model=model, messages=messages,
                system=system, window_start=window_start, window_end=window_end, used_models=used_models,
                term=term, pace_window=pace_window)
            answered_model = used_models[-1] if used_models else model  # a fallback model may have answered
            task_records = []
            all_warnings = list(result.warnings)
            schedule = schedule_tasks(result.tasks, term, pace_window) if term is not None else [
                (task.due_date, "sow", None) for task in result.tasks]
            for order, task in enumerate(result.tasks):
                pks, assignee_evidence, assignee_warnings = _resolve_assignees(task, private_text or "", roster)
                all_warnings.extend(assignee_warnings)
                task_records.append((task, order, pks, assignee_evidence, schedule[order]))
            inserted_sow = False
            inserted_task_count = 0
            with postgres.connect() as connection:
                inserted = connection.execute(
                    """INSERT INTO horizon_projects.sow_breakdowns
                       (sow_id,sha256,model,prompt_version,warnings,raw_output,status)
                       VALUES (%s,%s,%s,%s,%s,%s,'complete')
                       ON CONFLICT (sow_id,sha256,prompt_version) WHERE status='complete' DO NOTHING
                       RETURNING breakdown_id""",
                    (sow_id, sha256, answered_model, season_prompt, Jsonb(all_warnings), Jsonb(raw)),
                ).fetchone()
                if inserted:
                    inserted_sow = True
                    breakdown_id = inserted[0]
                    for task, order, assignee_pks, assignee_evidence, (due, basis, note) in task_records:
                        # due_date_source keeps what the SOW says; schedule_basis records when the
                        # date is Horizon's recommended pace instead (due_date_source is then 'none').
                        connection.execute(
                            """INSERT INTO horizon_projects.sow_tasks
                               (breakdown_id,project_pk,task_key,title,description,acceptance_criteria,
                                deliverable_type,milestone,due_date,due_date_source,source_ref,sort_order,
                                assignee_pks,assignee_evidence,schedule_basis,schedule_note)
                               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                            (breakdown_id, project_pk, task.task_key, task.title, task.description,
                             task.acceptance_criteria, task.deliverable_type, task.milestone,
                             due, task.due_date_source, task.source_ref, order,
                             assignee_pks, Jsonb(assignee_evidence), basis, note),
                        )
                        inserted_task_count += 1
            # Count attempted inserts only after their transaction has
            # committed. A later row error rolls back every task for this SOW.
            if inserted_sow:
                counts["broken_down"] += 1
                newly_inserted_tasks += inserted_task_count
        except Exception as exc:
            counts["failed_projects"] += 1
            reason = f"{type(exc).__name__}: structured breakdown failed"
            failures.append(f"{project_pk}: {reason}")
            # Keep a private failed-attempt record. It does not occupy the
            # successful cache key, so a later weekly run can retry it.
            try:
                with postgres.connect() as connection:
                    connection.execute(
                        """INSERT INTO horizon_projects.sow_breakdowns
                           (sow_id,sha256,model,prompt_version,warnings,raw_output,status,failure_reason)
                           VALUES (%s,%s,%s,%s,'[]'::jsonb,NULL,'failed',%s)""",
                        (sow_id, sha256, model, season_prompt, reason[:1000]),
                    )
            except Exception as db_exc:
                context.log.error(f"Could not persist private failure record for {project_pk}: {type(db_exc).__name__}")
            context.log.warning(f"T5.3 breakdown failed for project {project_pk}; continuing ({type(exc).__name__}).")
    with postgres.connect() as connection:
        snapshot = connection.execute(
            """SELECT count(DISTINCT d.sow_id),count(DISTINCT b.breakdown_id),count(t.task_id),
                      coalesce(sum(cardinality(t.assignee_pks)),0),
                      coalesce(sum((SELECT count(*) FROM jsonb_array_elements(t.assignee_evidence) e
                                     WHERE e->>'status'<>'resolved')),0),
                      count(t.task_id) FILTER (WHERE t.due_date IS NULL),
                      count(DISTINCT d.sow_id) FILTER (WHERE b.breakdown_id IS NULL),
                      count(t.task_id) FILTER (WHERE t.task_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM unnest(t.assignee_pks) assigned(pk)
                         WHERE NOT EXISTS (SELECT 1 FROM horizon_gt_features.project_members pm
                                            WHERE pm.project_pk=t.project_pk AND pm.authentik_user_pk=assigned.pk))),
                      count(t.task_id) FILTER (WHERE t.due_date IS NOT NULL AND t.schedule_basis='sow' AND
                        (t.due_date<p.window_start OR t.due_date>p.window_end)),
                      count(t.task_id) FILTER (WHERE t.task_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM jsonb_array_elements(t.assignee_evidence) e
                         WHERE e->>'status' NOT IN ('resolved','unresolved','ambiguous')))
                 FROM horizon_projects.sow_documents d
                 JOIN horizon_gt_features.projects p USING (project_pk)
                 LEFT JOIN LATERAL (
                   SELECT candidate.breakdown_id FROM horizon_projects.sow_breakdowns candidate
                    WHERE candidate.sow_id=d.sow_id AND candidate.sha256=d.sha256 AND candidate.status='complete'
                    ORDER BY (candidate.prompt_version=horizon_projects.breakdown_prompt_version(d.season_type,d.season_year,%s)) DESC,candidate.created_at DESC,candidate.breakdown_id DESC
                    LIMIT 1
                 ) b ON TRUE
                 LEFT JOIN horizon_projects.sow_tasks t ON t.breakdown_id=b.breakdown_id
                WHERE d.season_type=%s AND d.season_year=%s AND d.is_current AND p.archived=FALSE""",
            (PROMPT_VERSION, project_run.season_type, project_run.season_year),
        ).fetchone()
        (current_sows, selected_breakdowns, selected_tasks, owner_count, unresolved_evidence,
         null_dates, missing_breakdowns, invalid_assignees, invalid_dates, invalid_evidence) = snapshot
        (current_sows, selected_breakdowns, selected_tasks, owner_count, unresolved_evidence,
         null_dates, missing_breakdowns, invalid_assignees, invalid_dates, invalid_evidence) = map(
            int, (current_sows, selected_breakdowns, selected_tasks, owner_count, unresolved_evidence,
                  null_dates, missing_breakdowns, invalid_assignees, invalid_dates, invalid_evidence)
        )
    counts.update({"current_sows": current_sows,
                   "cached": max(0, selected_breakdowns - counts["broken_down"]),
                   "selected_breakdowns": selected_breakdowns,
                   "tasks": selected_tasks,
                   "newly_inserted_tasks": newly_inserted_tasks,
                   "resolved_assignees": owner_count,
                   "unresolved_assignees": unresolved_evidence,
                   "missing_breakdowns": missing_breakdowns,
                   "null_due_dates": null_dates,
                   "invalid_assignee_roster_refs": invalid_assignees,
                   "invalid_due_dates": invalid_dates,
                   "invalid_assignee_evidence": invalid_evidence})
    context.add_output_metadata({"run_id": MetadataValue.text(project_run.run_id),
        "current_sows": MetadataValue.int(current_sows), "selected_breakdowns": MetadataValue.int(selected_breakdowns),
        "cached_sha_prompt_matches": MetadataValue.int(counts["cached"]),
        "reused_stale_breakdowns": MetadataValue.int(counts["reused_stale"]),
        "broken_down": MetadataValue.int(counts["broken_down"]), "failed_projects": MetadataValue.int(counts["failed_projects"]),
        "tasks": MetadataValue.int(selected_tasks), "newly_inserted_tasks": MetadataValue.int(newly_inserted_tasks),
        "missing_breakdowns": MetadataValue.int(missing_breakdowns), "null_due_dates": MetadataValue.int(null_dates),
        "invalid_assignee_roster_refs": MetadataValue.int(invalid_assignees),
        "invalid_due_dates": MetadataValue.int(invalid_dates),
        "invalid_assignee_evidence": MetadataValue.int(invalid_evidence),
        "resolved_assignees": MetadataValue.int(owner_count),
        "unresolved_assignees": MetadataValue.int(counts["unresolved_assignees"]),
        "project_failures": MetadataValue.json(failures)})
    return counts


def _selected_tasks(connection, project_run: ProjectRun) -> list[dict[str, Any]]:
    names = ("task_id", "project_pk", "task_key", "title", "description",
             "acceptance_criteria", "due_date", "assignee_pks", "breakdown_id")
    rows = connection.execute(
        """SELECT t.task_id,t.project_pk,t.task_key,t.title,t.description,t.acceptance_criteria,
                  t.due_date,t.assignee_pks,t.breakdown_id
             FROM horizon_projects.sow_tasks t
             JOIN horizon_projects.sow_breakdowns b USING (breakdown_id)
             JOIN horizon_projects.sow_documents d USING (sow_id)
            WHERE d.is_current AND d.uploaded_at<=%s AND d.season_type=%s AND d.season_year=%s
              AND b.sha256=d.sha256 AND b.status='complete'
              AND b.breakdown_id=(SELECT candidate.breakdown_id
                    FROM horizon_projects.sow_breakdowns candidate
                   WHERE candidate.sow_id=d.sow_id AND candidate.sha256=d.sha256 AND candidate.status='complete'
                   ORDER BY (candidate.prompt_version=horizon_projects.breakdown_prompt_version(d.season_type,d.season_year,%s)) DESC,candidate.created_at DESC,candidate.breakdown_id DESC
                   LIMIT 1)
            ORDER BY t.project_pk,t.sort_order,t.task_key""",
        (project_run.as_of, project_run.season_type, project_run.season_year, PROMPT_VERSION)).fetchall()
    return [dict(zip(names, row)) for row in rows]


def _matching_provenance(project_run: ProjectRun, tasks: list[dict[str, Any]]) -> dict[str, Any]:
    """Bind in-memory model output to one immutable project run and task snapshot."""
    task_scope = sorted((str(t["project_pk"]), str(t["task_id"]), t["task_key"],
                         str(t["breakdown_id"])) for t in tasks)
    task_fingerprint = hashlib.sha256(json.dumps(task_scope, separators=(",", ":"),
        ensure_ascii=False).encode("utf-8")).hexdigest()
    return {"run_id": project_run.run_id, "season_type": project_run.season_type,
            "season_year": project_run.season_year, "as_of": project_run.as_of.isoformat(),
            "source_runs": dict(sorted(project_run.source_runs.items())),
            "task_fingerprint": task_fingerprint, "judgment_version": list(_judgment_version())}


def _canonical_commit_links(rows: Any, task_ids: set[str]) -> list[tuple[str, str, str, str, str, str]]:
    if not isinstance(rows, list):
        raise Failure(description="SOW matching output has invalid commit match facts.")
    result = []
    for row in rows:
        if (not isinstance(row, dict) or row.get("task_id") not in task_ids
                or row.get("confidence") not in {"low", "medium", "high"}
                or not all(isinstance(row.get(k), str) for k in ("organization", "repository", "commit_sha", "reason"))):
            raise Failure(description="SOW matching output has out-of-scope or malformed commit match facts.")
        result.append((row["task_id"], row["organization"], row["repository"], row["commit_sha"],
                       row["confidence"], row["reason"]))
    return sorted(result)


def _persisted_commit_links(connection, run_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        """SELECT task_id,organization,repository,commit_sha,committed_at,confidence,reason
             FROM horizon_projects.sow_task_commit_matches WHERE run_id=%s
            ORDER BY task_id,organization,repository,commit_sha """, (run_id,)).fetchall()
    return [{"task_id": str(r[0]), "organization": r[1], "repository": r[2], "commit_sha": r[3],
             "committed_at": r[4], "confidence": r[5], "reason": r[6]} for r in rows]


def _validated_status_input(payload: Any, project_run: ProjectRun, tasks: list[dict[str, Any]],
                            match_rows: list[dict[str, Any]],
                            commit_rows: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Fail closed unless matching IO belongs to this run and matches persisted SQL facts."""
    if not isinstance(payload, dict) or payload.get("provenance") != _matching_provenance(project_run, tasks):
        raise Failure(description="SOW matching output is missing or belongs to a different run/task snapshot.")
    task_ids = {str(task["task_id"]) for task in tasks}

    def canonical_matches(rows: Any) -> list[tuple[str, str, str, int, str, str]]:
        if not isinstance(rows, list):
            raise Failure(description="SOW matching output has invalid match facts.")
        result = []
        for row in rows:
            if not isinstance(row, dict):
                raise Failure(description="SOW matching output has invalid match facts.")
            task_id, organization, repository = row.get("task_id"), row.get("organization"), row.get("repository")
            number, confidence, reason = (row.get("pr_number"), row.get("confidence"), row.get("reason"))
            if (not isinstance(task_id, str) or task_id not in task_ids or
                    not isinstance(organization, str) or not isinstance(repository, str) or
                    isinstance(number, bool) or not isinstance(number, int) or number <= 0 or
                    not isinstance(confidence, str) or confidence not in {"low", "medium", "high"} or
                    not isinstance(reason, str)):
                raise Failure(description="SOW matching output has out-of-scope or malformed match facts.")
            result.append((task_id, organization, repository, number, confidence, reason))
        return sorted(result)

    if canonical_matches(payload.get("validated_matches")) != canonical_matches(match_rows):
        raise Failure(description="SOW matching output does not reconcile to this run's persisted matches.")
    if commit_rows is not None and (_canonical_commit_links(payload.get("validated_commit_matches"), task_ids)
                                    != _canonical_commit_links(commit_rows, task_ids)):
        raise Failure(description="SOW matching output does not reconcile to this run's persisted commit matches.")
    proposals = payload.get("completion_proposals")
    if not isinstance(proposals, list):
        raise Failure(description="SOW matching output has invalid completion provenance.")
    for proposal in proposals:
        if (not isinstance(proposal, dict) or not isinstance(proposal.get("task_id"), str) or
                proposal["task_id"] not in task_ids or
                not isinstance(proposal.get("completion"), str) or
                proposal["completion"] not in {"done", "partial", "not_done"} or
                not isinstance(proposal.get("rationale"), str) or not proposal["rationale"].strip()):
            raise Failure(description="SOW completion proposal is outside this run's selected task set.")
    return proposals


def _canonical_proposals(proposals: list[dict[str, Any]]) -> list[tuple[str, str, str]]:
    return sorted((p["task_id"], p["completion"], p["rationale"]) for p in proposals)


def _candidate_prs(connection, project_run: ProjectRun, project_pk: str) -> list[dict[str, Any]]:
    project = connection.execute(
        "SELECT window_start,window_end FROM horizon_gt_features.projects WHERE project_pk=%s AND archived=FALSE",
        (project_pk,)).fetchone()
    if not project:
        return []
    start, end = work_window(project_run.season_type, project_run.season_year, *project)
    repositories = connection.execute(
        "SELECT organization,repository FROM horizon_gt_features.project_repositories WHERE project_pk=%s ORDER BY organization,repository",
        (project_pk,)).fetchall()
    result = []
    for organization, repository in repositories:
        pinned = project_run.source_runs.get(f"{organization}/{repository}")
        if not pinned:
            continue
        rows = connection.execute(
            """SELECT organization,repository,number,title,body,state,merged,merged_at,closed_at,created_at,author_pk,html_url
                 FROM horizon_gt_features.gitea_pull_requests
                WHERE organization=%s AND repository=%s AND created_at::date BETWEEN %s AND %s
                  AND created_at<=%s ORDER BY organization,repository,number""",
            (organization, repository, start, end, project_run.as_of)).fetchall()
        for row in rows:
            org, repo, number, title, body, state, merged, merged_at, closed_at, created_at, author_pk, html_url = row
            commits = connection.execute(
                """SELECT authentik_user_pk,committed_at,message FROM horizon_gt_features.pr_linked_commit_messages
                    WHERE dagster_run_id=%s AND organization=%s AND repository=%s AND pull_request_number=%s
                      AND committed_at<=%s ORDER BY committed_at,commit_sha""",
                (pinned, org, repo, number, project_run.as_of)).fetchall()
            merged_as_of = bool(merged and merged_at is not None and merged_at <= project_run.as_of)
            closed_as_of = bool(closed_at is not None and closed_at <= project_run.as_of)
            effective_state = "closed" if merged_as_of or (state == "closed" and closed_as_of) else "open"
            result.append({"organization": org, "repository": repo, "number": number, "title": title,
                           "body": body[:1500], "state": effective_state, "merged": merged_as_of,
                           "merged_at": merged_at if merged_as_of else None,
                           "created_at": created_at, "author_pk": author_pk, "url": html_url,
                           "as_of": project_run.as_of,
                           "commit_messages": [{"author_pk": c[0], "committed_at": c[1], "message": c[2][:300]}
                                               for c in commits]})
    return sorted(result, key=lambda p: (p["organization"], p["repository"], p["number"]))


def _candidate_commits(connection, project_run: ProjectRun, project_pk: str) -> list[dict[str, Any]]:
    """Direct commits (no PR) in the project's run-pinned repositories, inside its work window."""
    project = connection.execute(
        "SELECT window_start,window_end FROM horizon_gt_features.projects WHERE project_pk=%s AND archived=FALSE",
        (project_pk,)).fetchone()
    if not project:
        return []
    start, end = work_window(project_run.season_type, project_run.season_year, *project)
    repositories = [(o, r) for o, r in connection.execute(
        "SELECT organization,repository FROM horizon_gt_features.project_repositories WHERE project_pk=%s ORDER BY organization,repository",
        (project_pk,)).fetchall() if project_run.source_runs.get(f"{o}/{r}")]
    return commit_evidence.candidate_commits(connection, repositories, start, end, project_run.as_of)


def _commit_as_evidence(commit_links: list[dict[str, Any]], commits: list[dict[str, Any]]
                        ) -> tuple[list[dict[str, Any]], dict[tuple[str, str, Any], dict[str, Any]]]:
    """Commit links in the shape of PR links, and each commit as a PR merged at its commit time,
    so completion, evidence and owners follow the same rules for both kinds of evidence."""
    lookup = {(c["organization"], c["repository"], f'commit:{c["sha"]}'): {
        "organization": c["organization"], "repository": c["repository"], "number": f'commit:{c["sha"]}',
        "state": "closed", "merged": True, "merged_at": c["committed_at"], "created_at": c["committed_at"],
        "author_pk": c["author_pk"], "commit_messages": []} for c in commits}
    rows = [{"task_id": m["task_id"], "organization": m["organization"], "repository": m["repository"],
             "pr_number": f'commit:{m["commit_sha"]}', "confidence": m["confidence"], "reason": m["reason"]}
            for m in commit_links]
    return rows, lookup


MATCH_MAX_TOKENS = 16384  # every contributing PR with a reason; 4096 truncated large batches
MATCH_RETRY_PAUSE_SECONDS = 90.0  # wait before the second pass over projects the provider refused


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


def _warn(context: Any, message: str) -> None:
    log = getattr(context, "log", None)
    if log is not None:
        log.warning(message)


MATCH_PROMPT_FILE = Path(__file__).parent / "prompts" / "sow_match_v3.md"
MATCH_TOOL = {"name": "sow_match", "description": "Match supplied tasks and pull requests",
              "input_schema": {"type": "object", "additionalProperties": False,
                  "properties": {
                      "matches": {"type": "array", "items": {"type": "object", "additionalProperties": False,
                          "required": ["task_key", "pr_number", "repository", "confidence", "reason"],
                          "properties": {"task_key": {"type": "string"}, "pr_number": {"type": "integer"},
                              "repository": {"type": "string"}, "confidence": {"enum": ["high", "medium", "low"]},
                              "reason": {"type": "string"}}}},
                      "completion": {"type": "array", "items": {"type": "object", "additionalProperties": False,
                          "required": ["task_key", "completion", "rationale"],
                          "properties": {"task_key": {"type": "string"}, "completion": {"enum": ["done", "partial", "not_done"]},
                              "rationale": {"type": "string"}}}}}, "required": ["matches", "completion"]}}
JUDGMENT_INSERT_CHUNK = 5000


def _judgment_version(project_note: str = "") -> tuple[str, str]:
    """(prompt_version, sha256 of the prompt text and tool schema) that a cached judgment answers.

    The model that answered is recorded on each row but is deliberately not part of the key:
    Gemini often falls back to a lighter model, and that must not invalidate the cache. A project's
    note is part of it, so editing one note re-judges that project only.
    """
    return MATCH_PROMPT_VERSION, content_sha256({"prompt_version": MATCH_PROMPT_VERSION, "tool": MATCH_TOOL,
        "prompt": with_project_prompt(MATCH_PROMPT_FILE.read_text(), project_note), **proof.contract()})


def _matching_call(client: Any, model: str, tasks: list[dict[str, Any]], prs: list[dict[str, Any]],
                   *, stop_reasons: list[str] | None = None, answered_models: list[str] | None = None,
                   project_note: str = "") -> Any:
    prompt = with_project_prompt(MATCH_PROMPT_FILE.read_text(), project_note)
    task_input = [task_model_input(t) for t in tasks]
    pr_input = [{"organization": p["organization"], "repository": p["repository"], "number": p["number"],
                 "title": p["title"], "body": p["body"][:1500], "state": p["state"],
                 "merged_at": p["merged_at"].isoformat() if p["merged_at"] else None,
                 "commit_messages": [c["message"][:300] for c in p["commit_messages"]]} for p in prs]
    response = client.messages.create(model=model, max_tokens=output_budget(client, MATCH_MAX_TOKENS),
        system=prompt, tools=[MATCH_TOOL],
        tool_choice={"type": "tool", "name": "sow_match"},
        messages=[{"role": "user", "content": json.dumps({"tasks": task_input, "pull_requests": pr_input})}],
        **thinking(client, "high"))
    stop = str(getattr(response, "stop_reason", "") or "")
    if stop_reasons is not None:
        stop_reasons.append(stop)
    if answered_models is not None:
        answered_models.append(str(getattr(response, "model", None) or model))  # a fallback may answer
    if stop == "max_tokens":
        return None  # cut short: the arguments may be incomplete, so never use them
    for block in response.content:
        if getattr(block, "type", None) == "tool_use" and getattr(block, "name", None) == "sow_match":
            return block.input
    return None


def _load_judgments(connection, version: tuple[str, str],
                    evidence: set[tuple[str, str]]) -> dict[tuple[str, str, str, str], dict[str, Any]]:
    """Stored judgments for these (evidence_kind, evidence_id) items under one prompt contract.

    Rows for older content of the same item come back too; callers look pairs up by full
    content key, so they are simply not hit.
    """
    result: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for kind in sorted({k for k, _ in evidence}):
        ids = sorted(i for k, i in evidence if k == kind)
        rows = connection.execute(
            """SELECT evidence_kind,evidence_id,evidence_sha256,task_sha256,matched,confidence,reason,answered_model
                 FROM horizon_projects.sow_match_judgments
                WHERE prompt_version=%s AND prompt_sha256=%s AND evidence_kind=%s AND evidence_id=ANY(%s)""",
            (version[0], version[1], kind, ids)).fetchall()
        for row in rows:
            result[(row[0], row[1], row[2], row[3])] = {"matched": row[4], "confidence": row[5],
                                                        "reason": row[6], "answered_model": row[7]}
    return result


def _store_judgments(connection, version: tuple[str, str], judgments: dict[tuple[str, str, str, str], dict[str, Any]],
                     *, requested_model: str, run_id: str) -> None:
    """Insert new judgments; an existing row for the same content key always wins."""
    items = sorted(judgments.items())
    for start in range(0, len(items), JUDGMENT_INSERT_CHUNK):
        chunk = items[start:start + JUDGMENT_INSERT_CHUNK]
        columns = list(zip(*[(*key, j["matched"], j["confidence"], j["reason"], j["answered_model"])
                             for key, j in chunk]))
        connection.execute(
            """INSERT INTO horizon_projects.sow_match_judgments
                 (prompt_version,prompt_sha256,evidence_kind,evidence_id,evidence_sha256,task_sha256,
                  matched,confidence,reason,answered_model,requested_model,judged_run_id)
               SELECT %s,%s,k,i,e,t,m,c,r,a,%s,%s
                 FROM unnest(%s::text[],%s::text[],%s::text[],%s::text[],%s::boolean[],%s::text[],%s::text[],%s::text[])
                   AS u(k,i,e,t,m,c,r,a)
               ON CONFLICT DO NOTHING""",
            (version[0], version[1], requested_model, run_id, *[list(column) for column in columns]))


def _lock_project_run(connection, expected: ProjectRun) -> None:
    row = connection.execute("SELECT season_type,season_year,as_of,source_runs,status FROM horizon_projects.project_runs WHERE run_id=%s FOR UPDATE",
                             (expected.run_id,)).fetchone()
    if row is None or row[4] != "running":
        raise Failure(description="Project run is missing or is not mutable.")
    actual_sources = dict(row[3])
    if (row[0], row[1], row[2], actual_sources) != (
            expected.season_type, expected.season_year, expected.as_of, expected.source_runs):
        raise Failure(description="Project run scope changed; refusing to write against a different snapshot.")


@asset(key=AssetKey(["horizon_projects", "sow_task_matches"]),
       ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
            "sow_tasks": AssetIn(["horizon_projects", "sow_tasks"])},
       group_name="11_project_matching", kinds={"anthropic", "postgres", "python"},
       owners=["team:innovateshah"], tags={"spec": "T5.4"},
       description="T5.4: match selected SOW tasks to project-run-pinned PR and commit evidence.",
       metadata={"table": "horizon_projects.sow_task_matches", "prompt_version": MATCH_PROMPT_VERSION,
                 "privacy": "private"})
def sow_task_matches(context: AssetExecutionContext, project_run: ProjectRun, sow_tasks: dict[str, int],
                     breakdown_client: SowBreakdownClient, postgres: PostgresResource) -> dict[str, Any]:
    """Link tasks to PRs from content-keyed cached judgments; ask the model only about new content.

    Each (task, PR) pair is judged once per prompt contract and task/PR content, then reused, so
    unchanged inputs give identical links with no model call. A PR with any unjudged pair is sent
    (with the full task list); only its unjudged pairs are stored, so its cached links never churn.
    """
    del sow_tasks
    if project_run.status != "running":
        raise Failure(description="SOW matching requires a running immutable project run.")
    model = breakdown_client.require_model()
    base_version = _judgment_version()
    with postgres.connect() as connection:
        tasks = _selected_tasks(connection, project_run)
        prs_by_project = {pk: _candidate_prs(connection, project_run, pk) for pk in sorted({t["project_pk"] for t in tasks})}
        evidence = {pr_evidence_key(pr)[:2] for prs in prs_by_project.values() for pr in prs}
        notes = load_project_prompts(connection, project_run.season_type, project_run.season_year)
        # The project's note is part of its judgment key, so each project reads and writes its own version.
        versions = {pk: _judgment_version(notes.get(pk, "")) for pk in prs_by_project}
        commit_versions = {pk: commit_evidence.judgment_version(notes.get(pk, "")) for pk in prs_by_project}
        cached_by_project = {pk: _load_judgments(connection, versions[pk], evidence) for pk in prs_by_project}
        commits_by_project = {pk: _candidate_commits(connection, project_run, pk) for pk in prs_by_project}
        commit_items = {commit_evidence.evidence_key(c)[:2] for commits in commits_by_project.values() for c in commits}
        commit_cached_by_project = {pk: _load_judgments(connection, commit_versions[pk], commit_items)
                                    for pk in prs_by_project}
        # Retrieved context is not part of the judgment key: a README edit or a new correction shapes the
        # next judgments and leaves stored ones alone (``scripts/corrections.py rejudge`` asks again).
        documents = {pk: retrieval.load_documents(connection, pk, project_run.as_of) for pk in prs_by_project}
        lessons = retrieval.load_lessons(connection, project_run.as_of)
    warnings: list[str] = []
    client = breakdown_client.client()  # one client (one connection pool) for the whole asset
    embedding_model = getattr(breakdown_client, "embedding_model", "")
    context_notes: dict[str, str] = {}

    def vectors_for(texts: list[str], stats: dict[str, Any], warnings_out: list[str], project_pk: str) -> dict[str, Any]:
        vectors, warning = retrieval.embed(postgres.connect, client, embedding_model, texts)
        stats["embedded_texts"] = stats.get("embedded_texts", 0) + len(vectors)
        if warning:
            warnings_out.append(f"{project_pk}: {warning}")
        return vectors

    def add_background(project_pk: str, project_tasks: list[dict[str, Any]], stats: dict[str, Any],
                       warnings_out: list[str]) -> None:
        """The project's note plus the most useful parts of its own documents, for this run's calls.

        Without a hand-written note Horizon drafts one. Like the documents, a drafted note is not part of
        the judgment key: it shapes the judgments made in this run and leaves stored ones alone."""
        chunks = documents.get(project_pk, [])
        note = notes.get(project_pk, "")
        if not note:
            note, calls = auto_note.draft(client, model, project_tasks, chunks, prs_by_project[project_pk],
                                          commits_by_project.get(project_pk, []))
            stats["calls"] += calls
            stats["drafted_note"] = note
        vectors = vectors_for([*chunks, *map(retrieval.query_text, project_tasks)], stats, warnings_out,
                              project_pk) if chunks else {}
        context_notes[project_pk] = "\n\n".join(filter(None, [
            note, retrieval.background(chunks, project_tasks, vectors)]))
        stats["document_chunks"] = len(chunks)
    per_project: dict[str, dict[str, Any]] = {}
    new_by_project: dict[str, dict[tuple[str, str, str, str], dict[str, Any]]] = {}
    new_commits_by_project: dict[str, dict[tuple[str, str, str, str], dict[str, Any]]] = {}

    def match_commits(project_pk: str, project_tasks: list[dict[str, Any]], stats: dict[str, Any],
                      warnings_out: list[str]) -> dict[tuple[str, str, str, str], dict[str, Any]]:
        commits = commits_by_project.get(project_pk, [])
        commit_cached = commit_cached_by_project[project_pk]
        keys = {c["sha"]: commit_evidence.judgment_keys(project_tasks, c) for c in commits}
        to_judge = [c for c in commits if any(key not in commit_cached for key in keys[c["sha"]].values())]
        stats.update({"candidate_commits": len(commits), "judged_commits": len(to_judge),
                      "commit_pairs": sum(len(k) for k in keys.values()),
                      "cached_commit_pairs": sum(key in commit_cached for k in keys.values() for key in k.values())})
        new: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        pending = list(enumerate(commit_evidence.batches(to_judge)))
        while pending:
            batch_index, batch = pending.pop(0)
            stops: list[str] = []
            raw = commit_evidence.call(client, model, project_tasks, batch, stop_reasons=stops,
                                       answered_models=stats["answered_by"], project_note=context_notes[project_pk])
            stats["calls"] += 1
            if raw is None and stops and stops[-1] == "max_tokens" and len(batch) > 1:
                half = len(batch) // 2
                stats["truncated_splits"] += 1
                pending[:0] = [(batch_index, batch[:half]), (batch_index, batch[half:])]
                continue
            links, batch_warnings = commit_evidence.validate(raw, project_tasks, batch, batch_index=batch_index)
            warnings_out.extend([f"{project_pk}: {warning}" for warning in batch_warnings])
            if links is None:
                stats["dropped_batches"] += 1
                continue
            answered = stats["answered_by"][-1] if stats["answered_by"] else model
            for key, judgment in commit_evidence.pair_judgments(links, project_tasks, batch).items():
                if key not in commit_cached:
                    new[key] = {**judgment, "answered_model": answered}
        return new

    def prove_links(project_pk: str, project_tasks: list[dict[str, Any]], new: dict[tuple[str, str, str, str], dict[str, Any]],
                    new_commits: dict[tuple[str, str, str, str], dict[str, Any]], stats: dict[str, Any],
                    warnings_out: list[str]) -> None:
        """Check this run's new judgments task by task and correct them in place, before they are stored."""
        entries = [(proof.pr_item(p), judgment_keys(project_tasks, p), new, True)
                   for p in prs_by_project[project_pk] if proof.can_count(p)]
        entries += [(proof.commit_item(c), commit_evidence.judgment_keys(project_tasks, c), new_commits,
                     commit_evidence.can_prove(c)) for c in commits_by_project.get(project_pk, [])]
        entries = [entry for entry in entries if any(key in entry[2] for key in entry[1].values())]
        leads = {t["task_key"]: [index for index, (_item, keys, judgments, _provable) in enumerate(entries)
                                 if judgments.get(keys[str(t["task_id"])], {}).get("matched")] for t in project_tasks}
        # Look twice at what the first pass linked and at every task that nothing has proven yet.
        proven = {key[3] for stored in (cached_by_project[project_pk], commit_cached_by_project[project_pk])
                  for key, judgment in stored.items() if judgment["confidence"] == "high"}
        expected = {t["task_key"] for t in project_tasks if leads[t["task_key"]] or task_sha256(t) not in proven}
        items = [entry[0] for entry in entries]
        vectors = vectors_for([*(text for item in items for text in retrieval.evidence_pieces(item)),
                               *map(retrieval.query_text, [*project_tasks, *lessons])], stats, warnings_out,
                              project_pk) if entries else {}
        verdicts, calls = proof.check(client, model, project_tasks, items, expected=expected,
                                      retriever=retrieval.Retriever(items, leads, lessons, vectors),
                                      project_note=context_notes[project_pk])
        stats["lessons"] = len(retrieval.lessons_for(project_tasks, lessons, vectors)) if entries else 0
        stats["calls"] += calls
        stats["proof_calls"] = calls
        stats["proven_tasks"] = sum(v["verdict"] == "proven" for v in verdicts.values())
        abandoned = [judgment_keys(project_tasks, p) for p in prs_by_project[project_pk] if not proof.can_count(p)]
        for key in (key for keys in abandoned for key in keys.values() if key in new):
            new[key] = proof.settle(new[key], {"verdict": "partly"}, None)  # never checked, so never "high"
        for task in project_tasks if entries else []:
            verdict = verdicts.get(task["task_key"])
            if verdict is None:
                warnings_out.append(f'{project_pk}: no usable proof answer for {task["task_key"]}; asked again next run')
            for index, (_item, keys, judgments, provable) in enumerate(entries):
                key = keys[str(task["task_id"])]
                if key not in judgments:
                    continue
                if verdict is None:
                    del judgments[key]
                else:
                    judgments[key] = proof.settle(judgments[key], verdict,
                                                  verdict["proofs"].get(index) if provable else None)

    def match_project(project_pk: str, project_tasks: list[dict[str, Any]]) -> None:
        candidates = prs_by_project[project_pk]
        cached = cached_by_project[project_pk]
        keys = {(p["organization"], p["repository"], p["number"]): judgment_keys(project_tasks, p) for p in candidates}
        pairs = sum(len(k) for k in keys.values())
        cached_pairs = sum(key in cached for k in keys.values() for key in k.values())
        to_judge = [p for p in candidates
                    if any(key not in cached for key in keys[(p["organization"], p["repository"], p["number"])].values())]
        stats = {"candidate_prs": len(candidates), "pairs": pairs, "cached_pairs": cached_pairs,
                 "judged_prs": len(to_judge), "judged_pairs": 0, "calls": 0, "truncated_splits": 0,
                 "dropped_batches": 0, "answered_by": []}
        new: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        warnings_out = []
        context_notes[project_pk] = notes.get(project_pk, "")
        commit_keys = [key for c in commits_by_project.get(project_pk, [])
                       for key in commit_evidence.judgment_keys(project_tasks, c).values()]
        if to_judge or any(key not in commit_cached_by_project[project_pk] for key in commit_keys):
            add_background(project_pk, project_tasks, stats, warnings_out)
        pending = [(index, batch) for index, batch in enumerate(match_batches(to_judge))] if to_judge else []
        while pending:
            batch_index, pr_batch = pending.pop(0)
            stops: list[str] = []
            raw = _matching_call(client, model, project_tasks, pr_batch, stop_reasons=stops,
                                 answered_models=stats["answered_by"], project_note=context_notes[project_pk])
            stats["calls"] += 1
            if raw is None and stops and stops[-1] == "max_tokens" and len(pr_batch) > 1:
                # The answer did not fit: judge each half separately instead of losing the batch.
                half = len(pr_batch) // 2
                stats["truncated_splits"] += 1
                pending[:0] = [(batch_index, pr_batch[:half]), (batch_index, pr_batch[half:])]
                continue
            # Model completion proposals are not used: completion is derived from links and merge facts.
            matches, _proposals, batch_warnings = validate_batch_output(raw, project_tasks, pr_batch,
                                                                        batch_index=batch_index)
            warnings_out.extend([f"{project_pk}: {warning}" for warning in batch_warnings])
            if any("malformed matching tool output" in warning for warning in batch_warnings):
                # Never cache an unusable answer as "no match": these pairs are asked again next run.
                stats["dropped_batches"] += 1
                continue
            answered = stats["answered_by"][-1] if stats["answered_by"] else model
            # A link whose repository could not be read is not a "no match": ask about those PRs again next run.
            unresolved = unresolved_pr_numbers(raw, pr_batch)
            matched_prs = {(m["organization"], m["repository"], m["pr_number"]) for m in matches}
            settled = [p for p in pr_batch if p["number"] not in unresolved
                       or (p["organization"], p["repository"], p["number"]) in matched_prs]
            for key, judgment in pair_judgments(matches, project_tasks, settled).items():
                if key not in cached:  # a stored judgment always wins, so cached links never churn
                    new[key] = {**judgment, "answered_model": answered}
        new_commits = match_commits(project_pk, project_tasks, stats, warnings_out)
        prove_links(project_pk, project_tasks, new, new_commits, stats, warnings_out)
        # Commit a project's results only once every batch has an answer, so a retried project
        # never contributes a partial set.
        stats["judged_pairs"] = len(new)
        new_by_project[project_pk] = new
        new_commits_by_project[project_pk] = new_commits
        warnings.extend(warnings_out)
        per_project[project_pk] = stats

    grouped = _group_tasks(tasks)
    refused: dict[str, str] = {}
    for project_pk, project_tasks in grouped.items():
        try:
            match_project(project_pk, project_tasks)
        except Exception as exc:  # noqa: BLE001 -- only provider availability errors are isolated
            if not is_unavailable(exc):
                raise
            refused[project_pk] = type(exc).__name__
            _warn(context, f"T5.4 provider unavailable for {project_pk} ({type(exc).__name__}); "
                           "retrying after the other projects.")
    if refused:
        # One second pass after a pause: overloads are usually minutes long, and a weekly run can wait.
        _sleep(MATCH_RETRY_PAUSE_SECONDS)
        for project_pk in list(refused):
            try:
                match_project(project_pk, grouped[project_pk])
                del refused[project_pk]
            except Exception as exc:  # noqa: BLE001
                if not is_unavailable(exc):
                    raise
                refused[project_pk] = type(exc).__name__
    if refused:
        # Fail closed: without an answer these projects' tasks would read as "no evidence".
        raise Failure(description="T5.4 matching could not reach the model provider for "
                      + ", ".join(f"{pk} ({reason})" for pk, reason in sorted(refused.items()))
                      + " after a second pass; no matches were written.")
    # One transaction: new judgments and the run's links commit together, or neither does.
    with postgres.connect() as connection:
        _lock_project_run(connection, project_run)
        for project_pk in grouped:
            _store_judgments(connection, versions[project_pk], new_by_project[project_pk],
                             requested_model=model, run_id=project_run.run_id)
            _store_judgments(connection, commit_versions[project_pk], new_commits_by_project[project_pk],
                             requested_model=model, run_id=project_run.run_id)
        # Links come from what is stored, so this run's links are exactly what the next run reuses.
        all_links, commit_links = [], []
        for project_pk, project_tasks in grouped.items():
            candidates = prs_by_project[project_pk]
            stored = _load_judgments(connection, versions[project_pk], evidence)
            stored_commits = _load_judgments(connection, commit_versions[project_pk], commit_items)
            links, missing = links_from_judgments(project_tasks, candidates, stored)
            project_commit_links, commit_missing = commit_evidence.links_from_judgments(
                project_tasks, commits_by_project.get(project_pk, []), stored_commits)
            commit_links.extend(project_commit_links)
            stats = per_project[project_pk]
            stats.update({"matches": len(links), "commit_matches": len(project_commit_links),
                          "matched_tasks": len({m["task_id"] for m in [*links, *project_commit_links]}),
                          "unjudged_pairs": missing + commit_missing,
                          "cache_hit_rate": round(stats["cached_pairs"] / stats["pairs"], 4) if stats["pairs"] else 1.0})
            all_links.extend(links)
            if (candidates or commits_by_project.get(project_pk)) and not (links or project_commit_links):
                # Candidates but no link at all is unusual enough to look at; it is reported, not hidden.
                warnings.append(f"{project_pk}: {len(candidates)} candidate PR(s) but no task matched")
                _warn(context, f"T5.4 matched no task for {project_pk} despite {len(candidates)} candidate PR(s).")
        merged = merge_matches(all_links)
        connection.execute("DELETE FROM horizon_projects.sow_task_matches WHERE run_id=%s", (project_run.run_id,))
        for row in merged:
            connection.execute("""INSERT INTO horizon_projects.sow_task_matches
                (run_id,task_id,organization,repository,pr_number,confidence,reason)
                VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (project_run.run_id,row["task_id"],row["organization"],row["repository"],row["pr_number"],row["confidence"],row["reason"]))
        commit_links.sort(key=lambda m: (m["task_id"], m["organization"], m["repository"], m["commit_sha"]))
        connection.execute("DELETE FROM horizon_projects.sow_task_commit_matches WHERE run_id=%s", (project_run.run_id,))
        for row in commit_links:
            connection.execute("""INSERT INTO horizon_projects.sow_task_commit_matches
                (run_id,task_id,organization,repository,commit_sha,committed_at,confidence,reason)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                (project_run.run_id,row["task_id"],row["organization"],row["repository"],row["commit_sha"],
                 row["committed_at"],row["confidence"],row["reason"]))
    # Reconcile committed rows independently; transaction-local write attempts
    # are never reported as persisted output.
    with postgres.connect() as connection:
        count, matched_tasks = connection.execute(
            "SELECT count(*),count(DISTINCT task_id) FROM horizon_projects.sow_task_matches WHERE run_id=%s",
            (project_run.run_id,)).fetchone()
        count, matched_tasks = int(count), int(matched_tasks)
    pr_lookup = {(p["organization"], p["repository"], p["number"]): p
                 for prs in prs_by_project.values() for p in prs}
    commit_rows, commit_lookup = _commit_as_evidence(
        commit_links, [c for commits in commits_by_project.values() for c in commits])
    proposals = derive_completion(tasks, [*merged, *commit_rows], {**pr_lookup, **commit_lookup},
                                  as_of=project_run.as_of)
    selected_tasks = len(tasks)
    total_pairs = sum(p["pairs"] for p in per_project.values())
    cached_total = sum(p["cached_pairs"] for p in per_project.values())
    answered: dict[str, int] = {}
    for stats in per_project.values():
        for name in stats["answered_by"]:
            answered[name] = answered.get(name, 0) + 1
    context.add_output_metadata({"run_id": MetadataValue.text(project_run.run_id), "matches": MetadataValue.int(count),
                                 "selected_tasks": MetadataValue.int(selected_tasks),
                                 "matched_tasks": MetadataValue.int(matched_tasks),
                                 "unmatched_tasks": MetadataValue.int(selected_tasks-matched_tasks),
                                 "unmatched_reason": MetadataValue.text("no eligible PR evidence"),
                                 "candidate_prs": MetadataValue.int(sum(map(len, prs_by_project.values()))),
                                 "candidate_commits": MetadataValue.int(sum(map(len, commits_by_project.values()))),
                                 "commit_matches": MetadataValue.int(len(commit_links)),
                                 "per_project": MetadataValue.json(per_project),
                                 "model_calls": MetadataValue.int(sum(p["calls"] for p in per_project.values())),
                                 "pairs": MetadataValue.int(total_pairs),
                                 "cached_pairs": MetadataValue.int(cached_total),
                                 "judged_pairs": MetadataValue.int(sum(p["judged_pairs"] for p in per_project.values())),
                                 "judged_prs": MetadataValue.int(sum(p["judged_prs"] for p in per_project.values())),
                                 "unjudged_pairs": MetadataValue.int(sum(p["unjudged_pairs"] for p in per_project.values())),
                                 "cache_hit_rate": MetadataValue.float(round(cached_total / total_pairs, 4) if total_pairs else 1.0),
                                 "answered_models": MetadataValue.json(answered),
                                 "dropped_batches": MetadataValue.int(sum(p["dropped_batches"] for p in per_project.values())),
                                 "model_warnings": MetadataValue.json(warnings), "prompt_version": MATCH_PROMPT_VERSION,
                                 "project_prompts": MetadataValue.int(len(notes)),
                                 "judgment_version": MetadataValue.text(base_version[1])})
    return {"matches": count, "selected_tasks": selected_tasks, "matched_tasks": matched_tasks,
            "unmatched_tasks": selected_tasks-matched_tasks,
            "candidate_prs": sum(map(len, prs_by_project.values())), "warnings": len(warnings),
            "validated_matches": merged, "completion_proposals": proposals,
            "validated_commit_matches": commit_links,
            "candidate_prs_by_project": prs_by_project,
            "provenance": _matching_provenance(project_run, tasks)}


def _group_tasks(tasks):
    grouped: dict[str, list[dict[str, Any]]] = {}
    for task in tasks:
        grouped.setdefault(task["project_pk"], []).append(task)
    return grouped


@asset(key=AssetKey(["horizon_projects", "sow_task_status"]),
       ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
            "sow_tasks": AssetIn(["horizon_projects", "sow_tasks"]),
            "sow_task_matches": AssetIn(["horizon_projects", "sow_task_matches"])},
       group_name="11_project_matching", kinds={"postgres", "python"}, owners=["team:innovateshah"],
       tags={"spec": "T5.4"},
       description="T5.4: derive deterministic SOW completion, timeline, evidence and owners.",
       metadata={"table": "horizon_projects.sow_task_status", "privacy": "private"})
def sow_task_status(context: AssetExecutionContext, project_run: ProjectRun, sow_tasks: dict[str, int],
                    sow_task_matches: dict[str, Any], postgres: PostgresResource) -> dict[str, int]:
    del sow_tasks
    if project_run.status != "running":
        raise Failure(description="SOW status requires a running immutable project run.")
    with postgres.connect() as connection:
        tasks = _selected_tasks(connection, project_run)
        persisted = connection.execute("""SELECT task_id,organization,repository,pr_number,confidence,reason
            FROM horizon_projects.sow_task_matches WHERE run_id=%s ORDER BY task_id,organization,repository,pr_number""",
            (project_run.run_id,)).fetchall()
        match_rows = [dict(zip(("task_id","organization","repository","pr_number","confidence","reason"), row))
                      for row in persisted]
        for row in match_rows:
            row["task_id"] = str(row["task_id"])
        commit_rows = _persisted_commit_links(connection, project_run.run_id)
        completion_proposals = _validated_status_input(sow_task_matches, project_run, tasks, match_rows, commit_rows)
        prs_by_project = {pk: _candidate_prs(connection, project_run, pk) for pk in sorted({t["project_pk"] for t in tasks})}
        commit_candidates = [c for pk in prs_by_project for c in _candidate_commits(connection, project_run, pk)]
        overrides = connection.execute("""SELECT DISTINCT ON (o.task_id) o.task_id,o.completion,o.owner_pks,o.reason,o.override_id,o.set_at
            FROM horizon_projects.sow_task_overrides o JOIN horizon_projects.sow_tasks t USING (task_id)
            WHERE o.set_at<=%s ORDER BY o.task_id,o.set_at DESC,o.override_id DESC""", (project_run.as_of,)).fetchall()
        roster_rows = connection.execute("""SELECT project_pk,authentik_user_pk FROM horizon_gt_features.project_members
            WHERE project_pk=ANY(%s) ORDER BY project_pk,authentik_user_pk""", (list({t["project_pk"] for t in tasks}),)).fetchall() if tasks else []
    override_by_task = {str(r[0]): {"completion": r[1], "owner_pks": list(r[2]) if r[2] is not None else None,
                                    "reason": r[3], "override_id": str(r[4]), "set_at": r[5]} for r in overrides}
    roster_by_project: dict[str, set[str]] = {}
    for project_pk, user_pk in roster_rows:
        roster_by_project.setdefault(project_pk, set()).add(user_pk)
    pr_lookup = {}
    linked_by_project: dict[str, dict[tuple[str,str,int],set[str]]] = {}
    for project_pk, rows in prs_by_project.items():
        for pr in rows:
            key = (pr["organization"], pr["repository"], pr["number"])
            pr_lookup[key] = pr
            linked_by_project.setdefault(project_pk, {})[key] = {c["author_pk"] for c in pr["commit_messages"] if c["author_pk"]}
    # Completion is derived from the persisted links and PR merge facts as of the run (never from
    # the model), and the matching asset's copy must agree with it.
    # Direct commits count like PRs merged at their commit time.
    commit_matches, commit_lookup = _commit_as_evidence(commit_rows, commit_candidates)
    if len(commit_lookup) != len(commit_candidates) or any(
            (m["organization"], m["repository"], m["pr_number"]) not in commit_lookup for m in commit_matches):
        raise Failure(description="Persisted commit matches reference a commit outside this run's candidates.")
    evidence_rows, evidence_lookup = [*match_rows, *commit_matches], {**pr_lookup, **commit_lookup}
    derived = derive_completion(tasks, evidence_rows, evidence_lookup, as_of=project_run.as_of)
    if _canonical_proposals(derived) != _canonical_proposals(completion_proposals):
        raise Failure(description="SOW completion does not reconcile to persisted matches and PR merge facts.")
    proposal_by_task: dict[str, list[dict[str, Any]]] = {}
    for proposal in derived:
        proposal_by_task.setdefault(proposal["task_id"], []).append(proposal)
    statuses = []
    for task in tasks:
        statuses.append(build_status(task, evidence_rows, evidence_lookup, proposal_by_task.get(str(task["task_id"]), []),
            as_of=project_run.as_of, linked_owners=linked_by_project.get(task["project_pk"], {}),
            roster=roster_by_project.get(task["project_pk"], set()), override=override_by_task.get(str(task["task_id"]))))
    with postgres.connect() as connection:
        _lock_project_run(connection, project_run)
        current_tasks = _selected_tasks(connection, project_run)
        current_rows = connection.execute("""SELECT task_id,organization,repository,pr_number,confidence,reason
            FROM horizon_projects.sow_task_matches WHERE run_id=%s ORDER BY task_id,organization,repository,pr_number""",
            (project_run.run_id,)).fetchall()
        current_matches = [dict(zip(("task_id","organization","repository","pr_number","confidence","reason"), row))
                          for row in current_rows]
        for row in current_matches:
            row["task_id"] = str(row["task_id"])
        if _matching_provenance(project_run, current_tasks) != _matching_provenance(project_run, tasks):
            raise Failure(description="Selected SOW task snapshot changed before status writes.")
        current_commits = _persisted_commit_links(connection, project_run.run_id)
        _validated_status_input(sow_task_matches, project_run, current_tasks, current_matches, current_commits)
        if current_matches != match_rows or current_commits != commit_rows:
            raise Failure(description="Persisted matching facts changed before status writes.")
        connection.execute("DELETE FROM horizon_projects.sow_task_status WHERE run_id=%s", (project_run.run_id,))
        for row in statuses:
            connection.execute("""INSERT INTO horizon_projects.sow_task_status
                (run_id,task_id,as_of,completion,completion_value,timeline_status,evidence_state,completed_at,owner_pks,rationale)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (project_run.run_id,row.task_id,project_run.as_of,row.completion,row.completion_value,row.timeline_status,
                 row.evidence_state,row.completed_at,list(row.owner_pks),row.rationale))
    with postgres.connect() as connection:
        count, no_match, owner_rows, null_completed = connection.execute(
            """SELECT count(*),count(*) FILTER (WHERE evidence_state='none'),
                      count(*) FILTER (WHERE cardinality(owner_pks)>0),
                      count(*) FILTER (WHERE completed_at IS NULL)
                 FROM horizon_projects.sow_task_status WHERE run_id=%s""", (project_run.run_id,)).fetchone()
        count, no_match, owner_rows, null_completed = map(int, (count, no_match, owner_rows, null_completed))
    context.add_output_metadata({"run_id": MetadataValue.text(project_run.run_id), "status_rows": MetadataValue.int(count),
                                 "selected_tasks": MetadataValue.int(len(tasks)),
                                 "missing_status_rows": MetadataValue.int(len(tasks)-count),
                                 "no_match_rows": MetadataValue.int(no_match),
                                 "no_match_reason": MetadataValue.text("no eligible PR evidence"),
                                 "owner_rows": MetadataValue.int(owner_rows),
                                 "null_completed_at": MetadataValue.int(null_completed)})
    return {"status_rows": count, "selected_tasks": len(tasks), "missing_status_rows": len(tasks)-count,
            "no_match_rows": no_match, "owner_rows": owner_rows}
