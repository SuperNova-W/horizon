"""Integration seams, NOT an assertion that planned database tables exist."""

from collections.abc import Sequence
from typing import Protocol
from uuid import UUID

from .errors import ReadUnavailable
from .models import MemberRow, Run, Semester


class ReadStore(Protocol):
    def semesters(self) -> list[Semester]: ...
    def runs(self, season_type: str, season_year: int) -> Sequence[Run]: ...
    def rows(self, run_id: UUID) -> Sequence[MemberRow]: ...


class UnavailableStore:
    def __getattr__(self, name):
        raise ReadUnavailable()


def get_store() -> ReadStore:
    # Track 4 publications have no checked-in schema yet.
    # Never silently substitute roster/source tables or fictional records here.
    return UnavailableStore()
