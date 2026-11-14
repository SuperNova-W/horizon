"""Public endpoints over the published ranking read models only."""

import hashlib
import json
import re
from uuid import UUID
from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query, Request, Response

from .db import ReadDatabase
from .errors import PublicationNotFound, ReadUnavailable
from .models import (
    ApiError,
    Envelope,
    MemberResponse,
    RankingResponse,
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
    params = (season_type, year, run, run, run, run)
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
    return bool(
        if_none_match
        and (
            "*" in if_none_match.split(",")
            or etag in [item.strip() for item in if_none_match.split(",")]
        )
    )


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
        args = (
            publication["run_id"],
            role,
            role,
            project_pk,
            project_pk,
            status,
            status,
        )
        count = (await db.fetch(conn, "rankings_count", args))[0]["total"]
        data = await db.fetch(conn, "rankings", args + (limit, offset))
    key["stale"] = metadata(publication)["stale"]
    key["isFinal"] = publication["is_final"]
    etag = etag_for(publication["run_id"], key)
    if cache(response, etag, if_none_match):
        return not_modified(etag)
    return {
        "data": data,
        "meta": metadata(publication),
        "page": {"limit": limit, "offset": offset, "total": count},
    }


@router.get("/rankings/members/{userPk}", response_model=MemberResponse)
async def member(
    userPk: str,
    response: Response,
    db: Annotated[ReadDatabase, Depends(get_db)],
    season: str | None = None,
    run: str = "current",
    if_none_match: Annotated[str | None, Header(alias="If-None-Match")] = None,
):
    async with db.snapshot() as conn:
        publication = await resolve(db, conn, season, run)
        rows = await db.fetch(conn, "member_documents", (publication["run_id"], userPk))
    if not rows:
        raise PublicationNotFound()
    try:
        for row in rows:
            RankingDocument.model_validate(row["document"])
    except Exception:
        # Invalid published contracts fail closed without exposing document contents.
        raise ReadUnavailable() from None
    normalized_season = f"{publication['season_type']}-{publication['season_year']}"
    etag = etag_for(
        publication["run_id"],
        {
            "userPk": userPk,
            "season": normalized_season,
            "run": publication["run_id"],
            "stale": metadata(publication)["stale"],
            "isFinal": publication["is_final"],
        },
    )
    if cache(response, etag, if_none_match):
        return not_modified(etag)
    return {"data": [r["document"] for r in rows], "meta": metadata(publication)}
