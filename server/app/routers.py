"""Public endpoints over the published ranking read models only."""

import hashlib
import json
import math
import re
from uuid import UUID
from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from pydantic import ValidationError

from .cache import CacheUnavailable, PublicationCache, get_cache
from .db import ReadDatabase
from .errors import PublicationNotFound, ReadUnavailable
from .models import (
    ApiError,
    Envelope,
    MemberResponse,
    RankingResponse,
    RankingRow,
    RunOption,
    Semester,
)
from pipeline.ranking.read_models import RankingDocument

router = APIRouter(
    prefix="/api/v1",
    responses={
        400: {"model": ApiError},
        404: {"model": ApiError},
        503: {"model": ApiError},
    },
)


def get_db(request: Request) -> ReadDatabase:
    db = getattr(request.app.state, "database", None)
    if db is None:
        raise ReadUnavailable()
    return db


def parse_season(value: str | None) -> tuple[str | None, int | None]:
    if value is None:
        return None, None
    match = re.fullmatch(r"(FALL|SPRING)-(\d{4})", value)
    if not match:
        raise ValueError("season must use FALL-YYYY or SPRING-YYYY")
    return match.group(1), int(match.group(2))


async def resolve(db, connection, season, run):
    try:
        season_type, year = parse_season(season)
    except ValueError as exc:
        from fastapi import HTTPException

        raise HTTPException(400, str(exc)) from None
    if run not in ("current", "final") and (not run or len(run) > 200):
        from fastapi import HTTPException

        raise HTTPException(400, "Invalid run selection.") from None
    if run not in ("current", "final"):
        try:
            UUID(run)
        except ValueError:
            from fastapi import HTTPException

            raise HTTPException(
                400, "run must be current, final, or a published run id."
            ) from None
    params = (season_type, year, season_type, run, run, run, run)
    rows = await db.fetch(connection, "publications", params)
    if not rows:
        raise PublicationNotFound()
    return rows[0]


def etag_for(run_id, key):
    raw = json.dumps(
        [str(run_id), key], sort_keys=True, separators=(",", ":"), default=str
    )
    return '"' + hashlib.sha256(raw.encode()).hexdigest() + '"'


def metadata(run):
    now = datetime.now(timezone.utc)
    published = run["published_at"]
    return {
        "runId": run["run_id"],
        "asOf": run["as_of"],
        "publishedAt": published,
        "isFinal": run["is_final"],
        "stale": (now - published).total_seconds() > 8 * 86400,
    }


def cache(response, etag, if_none_match):
    response.headers["Cache-Control"] = "public, max-age=300"
    response.headers["ETag"] = etag
    if not if_none_match:
        return False
    normalized = etag.removeprefix("W/")
    for item in if_none_match.split(","):
        candidate = item.strip()
        if candidate == "*" or candidate.removeprefix("W/") == normalized:
            return True
    return False


def not_modified(etag):
    from fastapi.responses import Response

    return Response(
        status_code=304, headers={"Cache-Control": "public, max-age=300", "ETag": etag}
    )


@router.get("/semesters", response_model=Envelope[list[Semester]])
async def semesters(
    response: Response,
    db: Annotated[ReadDatabase, Depends(get_db)],
    if_none_match: Annotated[str | None, Header(alias="If-None-Match")] = None,
):
    async with db.snapshot() as conn:
        rows = await db.fetch(conn, "semesters")
    data = [
        {
            "season": f"{r['season_type']}-{r['season_year']}",
            "seasonType": r["season_type"],
            "seasonYear": r["season_year"],
            "domains": r["domains"],
        }
        for r in rows
    ]
    etag = etag_for("semesters", data)
    if cache(response, etag, if_none_match):
        return not_modified(etag)
    return {"data": data}


@router.get("/rankings/runs", response_model=Envelope[list[RunOption]])
async def ranking_runs(
    db: Annotated[ReadDatabase, Depends(get_db)],
    response: Response,
    season: str | None = None,
    if_none_match: Annotated[str | None, Header(alias="If-None-Match")] = None,
):
    try:
        season_type, year = parse_season(season)
    except ValueError as exc:
        from fastapi import HTTPException

        raise HTTPException(400, str(exc)) from None
    async with db.snapshot() as conn:
        if season is None:
            recent = await db.fetch(conn, "latest_season")
            if not recent:
                raise PublicationNotFound()
            season_type, year = recent[0]["season_type"], recent[0]["season_year"]
        rows = await db.fetch(conn, "runs", (season_type, year))
    data = [
        {
            "runId": r["run_id"],
            "asOf": r["as_of"],
            "isFinal": r["is_final"],
            "isCurrent": r["is_current"],
        }
        for r in rows
    ]
    run_state = [
        {
            "runId": r["run_id"],
            "isFinal": r["is_final"],
            "isCurrent": r["is_current"],
            "asOf": r["as_of"],
        }
        for r in rows
    ]
    etag = etag_for(f"{season_type}-{year}", run_state)
    if cache(response, etag, if_none_match):
        return not_modified(etag)
    return {"data": data}


@router.get("/rankings", response_model=RankingResponse)
async def rankings(
    response: Response,
    db: Annotated[ReadDatabase, Depends(get_db)],
    publication_cache: Annotated[PublicationCache, Depends(get_cache)],
    season: str | None = None,
    run: str = "current",
    role: str | None = Query(None, pattern="^(engineer|tech_lead)$"),
    project_pk: Annotated[
        str | None, Query(alias="projectPk", min_length=1, max_length=200)
    ] = None,
    status: str | None = Query(
        None, pattern="^(ranked|insufficient_data|group_too_small)$"
    ),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    if_none_match: Annotated[str | None, Header(alias="If-None-Match")] = None,
):
    key = {
        "role": role,
        "projectPk": project_pk,
        "status": status,
        "limit": limit,
        "offset": offset,
    }
    async with db.snapshot() as conn:
        publication = await resolve(db, conn, season, run)
        key.update(
            {
                "season": f"{publication['season_type']}-{publication['season_year']}",
                "run": publication["run_id"],
            }
        )
    meta = metadata(publication)
    key["stale"] = meta["stale"]
    key["isFinal"] = publication["is_final"]
    etag = etag_for(publication["run_id"], key)
    cache_key = (
        "ranking",
        key["season"],
        str(publication["run_id"]),
        role,
        project_pk,
        status,
        limit,
        offset,
    )

    async def load_page():
        args = (
            publication["run_id"],
            role,
            role,
            project_pk,
            project_pk,
            status,
            status,
        )
        async with db.snapshot() as conn:
            count = (await db.fetch(conn, "rankings_count", args))[0]["total"]
            rows = await db.fetch(conn, "rankings", args + (limit, offset))
        validated = [RankingRow.model_validate(row) for row in rows]
        return {
            "data": [row.model_dump(mode="json", by_alias=True) for row in validated],
            "total": count,
        }

    def validate_page(payload):
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError("invalid ranking page")
        for row in payload["data"]:
            RankingRow.model_validate(row)
        if not isinstance(payload.get("total"), int) or payload["total"] < 0:
            raise ValueError("invalid ranking total")

    try:
        page = await publication_cache.get(cache_key, load_page, validate_page)
    except (CacheUnavailable, ValidationError, ValueError, TypeError):
        raise ReadUnavailable() from None
    if cache(response, etag, if_none_match):
        return not_modified(etag)
    return {
        "data": page["data"],
        "meta": meta,
        "page": {"limit": limit, "offset": offset, "total": page["total"]},
    }


@router.get("/rankings/shortlist-candidates", response_model=RankingResponse)
async def shortlist_candidates(
    response: Response,
    db: Annotated[ReadDatabase, Depends(get_db)],
    publication_cache: Annotated[PublicationCache, Depends(get_cache)],
    season: str | None = None,
    run: str = "current",
    role: str | None = Query(None, pattern="^(engineer|tech_lead)$"),
    min_score: float = Query(0, alias="minScore", ge=0, le=100),
    min_coverage: float = Query(0, alias="minCoverage", ge=0, le=1),
    project_pk: Annotated[
        str | None, Query(alias="projectPk", min_length=1, max_length=200)
    ] = None,
    min_tenure: int = Query(0, alias="minTenure", ge=0),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    if_none_match: Annotated[str | None, Header(alias="If-None-Match")] = None,
):
    if not math.isfinite(min_score) or not math.isfinite(min_coverage):
        from fastapi import HTTPException

        raise HTTPException(400, "Minimum filters must be finite numbers.")

    async with db.snapshot() as conn:
        publication = await resolve(db, conn, season, run)
    normalized_season = f"{publication['season_type']}-{publication['season_year']}"
    meta = metadata(publication)
    filters = {
        "season": normalized_season,
        "run": str(publication["run_id"]),
        "role": role,
        "minScore": min_score,
        "minCoverage": min_coverage,
        "projectPk": project_pk,
        "minTenure": min_tenure,
        "limit": limit,
        "offset": offset,
        "stale": meta["stale"],
        "isFinal": publication["is_final"],
    }
    etag = etag_for(publication["run_id"], filters)
    cache_key = (
        "shortlist-candidates",
        normalized_season,
        str(publication["run_id"]),
        role,
        min_score,
        min_coverage,
        project_pk,
        min_tenure,
        limit,
        offset,
    )

    async def load_page():
        args = (
            publication["run_id"],
            min_score,
            min_coverage,
            min_tenure,
            role,
            role,
            project_pk,
            project_pk,
            limit,
            offset,
        )
        async with db.snapshot() as conn:
            records = await db.fetch(conn, "shortlist_candidates", args)
        rows = [record["row"] for record in records if record["row"] is not None]
        total = records[0]["total"] if records else 0
        validated = [RankingRow.model_validate(row) for row in rows]
        return {
            "data": [row.model_dump(mode="json", by_alias=True) for row in validated],
            "total": total,
        }

    def validate_page(payload):
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError("invalid shortlist page")
        for row in payload["data"]:
            RankingRow.model_validate(row)
        if not isinstance(payload.get("total"), int) or payload["total"] < 0:
            raise ValueError("invalid shortlist total")

    try:
        page = await publication_cache.get(cache_key, load_page, validate_page)
    except (CacheUnavailable, ValidationError, ValueError, TypeError):
        raise ReadUnavailable() from None
    if cache(response, etag, if_none_match):
        return not_modified(etag)
    return {
        "data": page["data"],
        "meta": meta,
        "page": {"limit": limit, "offset": offset, "total": page["total"]},
    }


@router.get("/rankings/members/{userPk}", response_model=MemberResponse)
async def member(
    userPk: str,
    response: Response,
    db: Annotated[ReadDatabase, Depends(get_db)],
    publication_cache: Annotated[PublicationCache, Depends(get_cache)],
    season: str | None = None,
    run: str = "current",
    if_none_match: Annotated[str | None, Header(alias="If-None-Match")] = None,
):
    async with db.snapshot() as conn:
        publication = await resolve(db, conn, season, run)
    normalized_season = f"{publication['season_type']}-{publication['season_year']}"
    meta = metadata(publication)
    etag = etag_for(
        publication["run_id"],
        {
            "userPk": userPk,
            "season": normalized_season,
            "run": publication["run_id"],
            "stale": meta["stale"],
            "isFinal": publication["is_final"],
        },
    )
    cache_key = ("member", normalized_season, str(publication["run_id"]), userPk)

    async def load_member():
        async with db.snapshot() as conn:
            rows = await db.fetch(
                conn, "member_documents", (publication["run_id"], userPk)
            )
        if not rows:
            raise PublicationNotFound()
        documents = [row["document"] for row in rows]
        for document in documents:
            RankingDocument.model_validate(document)
        return documents

    def validate_member(documents):
        if not isinstance(documents, list):
            raise ValueError("invalid member documents")
        for document in documents:
            RankingDocument.model_validate(document)

    try:
        documents = await publication_cache.get(cache_key, load_member, validate_member)
    except PublicationNotFound:
        raise
    except (CacheUnavailable, ValidationError, ValueError, TypeError):
        # Invalid published contracts fail closed without exposing document contents.
        raise ReadUnavailable() from None
    if cache(response, etag, if_none_match):
        return not_modified(etag)
    return {"data": documents, "meta": meta}
