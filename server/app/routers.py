from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query

from .models import ApiError, MemberDetail, RankingList, Role, SeasonType, Semester
from .ports import ReadStore, get_store
from .services import member_detail, ranking_list, select_run

# Horizon is open to everyone (decided 2026-11-14): no sign-in, no exec-only
# endpoints and no audit log. Every endpoint here is a public read.
router = APIRouter(
    prefix="/api",
    responses={status: {"model": ApiError} for status in (404, 422, 503)},
)
Store = Annotated[ReadStore, Depends(get_store)]


class Selection:
    def __init__(
        self,
        season_type: Annotated[SeasonType, Query(alias="seasonType")],
        season_year: Annotated[int, Query(alias="seasonYear", ge=2000, le=2200)],
        run: Annotated[str, Query(max_length=36)] = "latest",
    ):
        if run not in ("latest", "final"):
            try:
                UUID(run)
            except ValueError:
                raise HTTPException(
                    422, "run must be latest, final, or a UUID."
                ) from None
        self.season_type, self.season_year, self.run = season_type, season_year, run


@router.get("/semesters", response_model=list[Semester])
def semesters(store: Store):
    # Only confirmed persisted project/semester associations may supply this list.
    return store.semesters()


@router.get("/rankings", response_model=RankingList)
def rankings(
    selection: Annotated[Selection, Depends()],
    store: Store,
    role: Role | None = None,
    project_pk: Annotated[
        str | None, Query(alias="projectPk", min_length=1, max_length=200)
    ] = None,
    page: Annotated[int, Query(ge=1, le=1000000)] = 1,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=100)] = 25,
):
    run = select_run(
        store.runs(selection.season_type, selection.season_year), selection.run
    )
    return ranking_list(store, run, role, project_pk, page, page_size)


@router.get("/rankings/members/{userPk}", response_model=MemberDetail)
def member(
    user_pk: Annotated[str, Path(alias="userPk", min_length=1, max_length=200)],
    selection: Annotated[Selection, Depends()],
    store: Store,
):
    runs = store.runs(selection.season_type, selection.season_year)
    run = select_run(runs, selection.run)
    return member_detail(store, run, user_pk, runs)
