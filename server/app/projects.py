"""Public reads from immutable project publications and the live pending projection."""

import hashlib
import json
from datetime import date, datetime, timezone
from typing import Annotated, Generic, Literal, TypeVar

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, Field, field_validator

from .cache import CacheUnavailable, PublicationCache, get_cache
from .db import ReadDatabase
from .errors import PublicationNotFound, ReadUnavailable
from .models import ApiError, Model
from . import demo_fill
from .query import Season
from pipeline.projects.read_models import (
    ProjectDetailDocument,
    ProjectProgress,
    ProjectSow,
    ProjectTask,
    ProjectTimelineDocument,
    SeverityCounts,
)

router = APIRouter(prefix="/api/v1/projects")
RunQuery = Annotated[str, Query(max_length=200)]
ProjectKey = Annotated[str, Path(alias="projectPk", min_length=1, max_length=200)]
PageLimit = Annotated[int, Query(ge=1, le=200)]
PageOffset = Annotated[int, Query(ge=0)]
SeasonOptional = Annotated[
    str | None, Query(pattern=r"^(FALL|SPRING)-(20[0-9]{2}|21[0-9]{2}|2200)$")
]


class ProjectMeta(Model):
    run_id: str
    as_of: AwareDatetime
    published_at: AwareDatetime
    is_final: bool = False
    stale: bool


class ProjectSummary(Model):
    project_pk: str
    friendly_name: str
    window_start: date
    window_end: date
    has_sow: bool
    tasks_total: int = Field(ge=0, strict=True)
    tasks_due: int = Field(ge=0, strict=True)
    tasks_done: int = Field(ge=0, strict=True)
    tasks_partial: int = Field(ge=0, strict=True)
    tasks_overdue: int = Field(ge=0, strict=True)
    percent_complete: float = Field(ge=0, le=1)
    risk_counts: SeverityCounts

    @field_validator("percent_complete", mode="before")
    @classmethod
    def reject_boolean_completion(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not project completion ratios")
        return value


class ProjectDetail(Model):
    summary: ProjectSummary
    detail: ProjectDetailDocument


class ProjectHistoryPoint(Model):
    run_id: str
    as_of: AwareDatetime
    percent_complete: float = Field(ge=0, le=1)
    tasks_overdue: int = Field(ge=0, strict=True)
    risk_counts: SeverityCounts

    @field_validator("percent_complete", mode="before")
    @classmethod
    def reject_boolean_completion(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not project completion ratios")
        return value


Data = TypeVar("Data")


class Publication(Model, Generic[Data]):
    meta: ProjectMeta
    data: Data


class Page(Model):
    limit: int
    offset: int
    total: int


class ProjectList(Model):
    data: list[ProjectSummary]
    meta: ProjectMeta
    page: Page


class HistoryList(Model):
    data: list[ProjectHistoryPoint]
    meta: ProjectMeta
    page: Page


class PendingOverride(Model):
    completion: Literal["done", "partial", "not_done"] | None
    owner_pks: list[str] | None
    reason: str | None
    set_at: AwareDatetime


class TimelineTaskResponse(ProjectTask):
    pending_override: PendingOverride | None = Field(alias="pendingOverride")


class TimelineResponse(Model):
    run_id: str
    as_of: AwareDatetime
    project_pk: str
    sow: ProjectSow | None
    progress: ProjectProgress
    tasks: list[TimelineTaskResponse]


RESPONSE_OPTIONS = {
    400: {"model": ApiError},
    404: {"model": ApiError},
    503: {"model": ApiError},
}


class Selection:
    def __init__(self, season: str | None, run: str = "current"):
        self.season = season
        self.run = run
        self.season_type, self.season_year = (
            season.split("-") if season else (None, None)
        )
        self.season_year = int(self.season_year) if self.season_year else None


def get_project_database(request: Request) -> ReadDatabase:
    database = request.app.state.database
    if database is None:
        raise ReadUnavailable()
    return database


Database = Annotated[ReadDatabase, Depends(get_project_database)]
Cache = Annotated[PublicationCache, Depends(get_cache)]


async def resolve_publication(database: ReadDatabase, connection, selection: Selection):
    if selection.run == "final":
        raise PublicationNotFound()
    if selection.run != "current" and (not selection.run or len(selection.run) > 200):
        raise HTTPException(400, "Invalid run selection.")
    rows = await database.fetch(
        connection,
        "project_publication",
        (
            selection.season_type,
            selection.season_year,
            selection.run,
            selection.run,
            selection.run,
            selection.run,
        ),
    )
    if not rows:
        raise PublicationNotFound()
    return rows[0]


def metadata(run):
    published = run["published_at"]
    return ProjectMeta(
        run_id=str(run["run_id"]),
        as_of=run["as_of"].astimezone(timezone.utc),
        published_at=published.astimezone(timezone.utc),
        is_final=False,
        stale=(datetime.now(timezone.utc) - published).total_seconds() > 8 * 86400,
    )


def _digest(value):
    raw = json.dumps(
        value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False
    )
    return '"' + hashlib.sha256(raw.encode()).hexdigest() + '"'


def conditional_json(request: Request, version, render, *, live=False):
    etag = _digest(version)
    headers = {"ETag": etag, "Cache-Control": "public, max-age=300"}
    validators = [
        v.strip().removeprefix("W/")
        for h in request.headers.getlist("if-none-match")
        for v in h.split(",")
    ]
    if any(v == "*" or v == etag for v in validators):
        return Response(status_code=304, headers=headers)
    return JSONResponse(render(), headers=headers)


def _json(model):
    return model.model_dump(mode="json", by_alias=True)


async def _base(request, database, selection, cache, query, params, key, validate):
    async with database.snapshot() as conn:
        run = await resolve_publication(database, conn, selection)
    meta = metadata(run)

    async def load():
        async with database.snapshot() as conn:
            rows = await database.fetch(conn, query, params(meta))
        return rows

    try:
        rows = await cache.get(
            ("projects", run["season_type"], run["season_year"], meta.run_id, *key),
            load,
            lambda value: validate(value, meta.run_id, run["as_of"]),
        )
    except CacheUnavailable:
        raise ReadUnavailable() from None
    # The cache retains the original immutable SQL payload; this API adapter
    # converts it after every cache read so callers receive validated models.
    return meta, validate(rows, meta.run_id, run["as_of"])


def _validate_summary_rows(rows):
    return [
        ProjectSummary(**row).model_dump(mode="json", by_alias=True) for row in rows
    ]


@router.get("", response_model=ProjectList, responses=RESPONSE_OPTIONS)
async def projects(
    request: Request,
    database: Database,
    cache: Cache,
    season: SeasonOptional = None,
    run: RunQuery = "current",
    limit: PageLimit = 50,
    offset: PageOffset = 0,
):
    selection = Selection(season, run)
    meta, result = await _base(
        request,
        database,
        selection,
        cache,
        "project_list",
        lambda m: (m.run_id, limit, offset),
        ("list", limit, offset),
        _validate_list_result,
    )
    payload = {
        "data": demo_fill.fill_summaries(result["data"]),
        "meta": _json(meta),
        "page": {"limit": limit, "offset": offset, "total": result["total"]},
    }
    return _respond(request, meta, ("list", limit, offset), payload)


def _validate_list_result(rows, _run_id, _as_of):
    if len(rows) != 1:
        raise ValueError("invalid project list result")
    row = rows[0]
    data = _validate_summary_rows(row["data"])
    total = int(row["total"])
    if total < 0:
        raise ValueError("invalid project count")
    return {"data": data, "total": total}


def _respond(request, meta, identity, payload, live=None):
    version = [
        "projects-v1",
        meta.model_dump(mode="json", by_alias=True),
        identity,
        payload,
        live,
    ]
    return conditional_json(request, version, lambda: payload, live=live is not None)


@router.get(
    "/{projectPk}",
    response_model=Publication[ProjectDetail],
    responses=RESPONSE_OPTIONS,
)
async def project(
    request: Request,
    project_pk: ProjectKey,
    database: Database,
    cache: Cache,
    season: SeasonOptional = None,
    run: RunQuery = "current",
):
    selection = Selection(season, run)
    meta, result = await _base(
        request,
        database,
        selection,
        cache,
        "project_detail",
        lambda m: (m.run_id, project_pk),
        ("detail", project_pk),
        lambda rows, run_id, as_of: _validate_detail_rows(
            rows, meta_run=run_id, meta_as_of=as_of, project_pk=project_pk
        ),
    )
    payload = {"data": demo_fill.fill_detail(result), "meta": _json(meta)}
    return _respond(request, meta, ("detail", project_pk), payload)


def _validate_detail_rows(rows, meta_run, meta_as_of, project_pk):
    if len(rows) != 1:
        raise PublicationNotFound()
    row = rows[0]
    summary = ProjectSummary(**row["summary"])
    detail = ProjectDetailDocument.model_validate(row["detail"])
    if (
        summary.project_pk != project_pk
        or detail.project_pk != project_pk
        or (meta_run and detail.run_id != meta_run)
        or detail.as_of.astimezone(timezone.utc) != meta_as_of.astimezone(timezone.utc)
    ):
        raise ReadUnavailable()
    return {
        "summary": _json(summary),
        "detail": detail.model_dump(mode="json", by_alias=True),
    }


@router.get(
    "/{projectPk}/sow-timeline",
    response_model=Publication[TimelineResponse],
    responses=RESPONSE_OPTIONS,
)
async def sow_timeline(
    request: Request,
    project_pk: ProjectKey,
    database: Database,
    cache: Cache,
    season: SeasonOptional = None,
    run: RunQuery = "current",
):
    selection = Selection(season, run)
    async with database.snapshot() as conn:
        publication = await resolve_publication(database, conn, selection)
    meta = metadata(publication)

    async def load():
        async with database.snapshot() as conn:
            return await database.fetch(
                conn, "project_timeline", (meta.run_id, project_pk)
            )

    try:
        rows = await cache.get(
            (
                "projects",
                publication["season_type"],
                publication["season_year"],
                meta.run_id,
                "timeline",
                project_pk,
            ),
            load,
            lambda rs: _validate_timeline_rows(
                rs, meta.run_id, publication["as_of"], project_pk
            ),
        )
    except CacheUnavailable:
        raise ReadUnavailable() from None
    if len(rows) != 1:
        if demo_fill.enabled():
            data = demo_fill.synthetic_timeline(project_pk, meta.run_id, _json(meta)["asOf"])
            return _respond(request, meta, ("timeline", project_pk), {"data": data, "meta": _json(meta)})
        raise PublicationNotFound()
    base = ProjectTimelineDocument.model_validate(rows[0]["document"])
    task_ids = [t.task_id for t in base.tasks]
    pending_rows = []
    if task_ids:
        async with database.snapshot() as conn:
            pending_rows = await database.fetch(
                conn,
                "project_pending_overrides",
                (
                    project_pk,
                    publication["season_type"],
                    publication["season_year"],
                    meta.as_of,
                    task_ids,
                ),
            )
    pending = {
        str(r["task_id"]): {
            "completion": r["completion"],
            "ownerPks": r["owner_pks"],
            "reason": r["reason"],
            "setAt": r["set_at"].astimezone(timezone.utc).isoformat(),
        }
        for r in pending_rows
    }
    data = base.model_dump(mode="json", by_alias=True)
    for task in data["tasks"]:
        task["pendingOverride"] = pending.get(task["taskId"])
    payload = {"data": demo_fill.fill_timeline(data), "meta": _json(meta)}
    return _respond(request, meta, ("timeline", project_pk), payload, pending)


def _validate_timeline_rows(rows, run_id, as_of, project_pk):
    if len(rows) != 1:
        raise PublicationNotFound()
    model = ProjectTimelineDocument.model_validate(rows[0]["document"])
    if (
        model.run_id != run_id
        or model.project_pk != project_pk
        or model.as_of.astimezone(timezone.utc) != as_of.astimezone(timezone.utc)
    ):
        raise ReadUnavailable()
    return rows


@router.get(
    "/{projectPk}/history", response_model=HistoryList, responses=RESPONSE_OPTIONS
)
async def history(
    request: Request,
    project_pk: ProjectKey,
    database: Database,
    season: SeasonOptional = None,
    limit: PageLimit = 50,
    offset: PageOffset = 0,
):
    selection = Selection(season, "current")
    async with database.snapshot() as conn:
        meta_run = await resolve_publication(database, conn, selection)
        meta = metadata(meta_run)
        rows = await database.fetch(
            conn,
            "project_history",
            (
                project_pk,
                meta_run["season_type"],
                meta_run["season_year"],
                limit,
                offset,
            ),
        )
    if not rows or rows[0]["total"] == 0:
        raise PublicationNotFound()
    data = [
        ProjectHistoryPoint(**r["point"]).model_dump(mode="json", by_alias=True)
        for r in rows
        if r["point"] is not None
    ]
    total = rows[0]["total"]
    if demo_fill.enabled():
        async with database.snapshot() as conn:
            current = await database.fetch(conn, "project_detail", (meta.run_id, project_pk))
        tasks_total = current[0]["summary"].get("tasks_total", 0) if current else 0
        data = demo_fill.fill_history(project_pk, data, meta.run_id, tasks_total)
        total = len(data)
    payload = {
        "data": data,
        "meta": _json(meta),
        "page": {"limit": limit, "offset": offset, "total": total},
    }
    return _respond(request, meta, ("history", project_pk, limit, offset), payload)
