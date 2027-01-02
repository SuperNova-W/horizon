"""University of Maryland semester calendars, for pacing SOW work across real teaching weeks.

Source: UMD Academic Catalog, Semester Calendar 2026-2027
https://academiccatalog.umd.edu/about-university/academic-calendar/semester-calendar/
(retrieved 2026-12-03). Add the next academic year here when UMD publishes it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

SOURCE_URL = "https://academiccatalog.umd.edu/about-university/academic-calendar/semester-calendar/"


@dataclass(frozen=True)
class Break:
    name: str
    first: date
    last: date


@dataclass(frozen=True)
class Semester:
    season_type: str
    season_year: int
    first_day: date            # first day of classes
    last_day: date             # last day of classes
    breaks: tuple[Break, ...]  # no classes
    reading_day: date
    finals: tuple[date, date]

    def is_break(self, day: date) -> bool:
        return any(b.first <= day <= b.last for b in self.breaks)

    def is_teaching_day(self, day: date) -> bool:
        return self.first_day <= day <= self.last_day and day.weekday() < 5 and not self.is_break(day)

    def is_over(self, day: date) -> bool:
        """After the last class projects are finished or handed over: nobody is left to act on a warning."""
        return day > self.last_day

    def teaching_days(self, start: date | None = None, end: date | None = None) -> list[date]:
        first = max(self.first_day, start or self.first_day)
        last = min(self.last_day, end or self.last_day)
        return [first + timedelta(days=i) for i in range((last - first).days + 1)
                if self.is_teaching_day(first + timedelta(days=i))]

    def describe(self) -> str:
        """A short plain-text calendar for model prompts."""
        lines = [f"First day of classes: {self.first_day:%A %B %d, %Y}",
                 *[f"{b.name}: {b.first:%a %b %d}" + (f" to {b.last:%a %b %d}" if b.last != b.first else "") + " (no classes)"
                   for b in self.breaks],
                 f"Last day of classes: {self.last_day:%A %B %d, %Y}",
                 f"Reading day: {self.reading_day:%a %b %d}; final exams {self.finals[0]:%a %b %d} to {self.finals[1]:%a %b %d}"]
        return "\n".join(lines)


SEMESTERS: dict[tuple[str, int], Semester] = {
    ("FALL", 2026): Semester(
        "FALL", 2026, date(2026, 8, 31), date(2026, 12, 11),
        (Break("Labor Day", date(2026, 9, 7), date(2026, 9, 7)),
         Break("Fall Break", date(2026, 10, 12), date(2026, 10, 13)),
         Break("Thanksgiving Recess", date(2026, 11, 25), date(2026, 11, 29))),
        date(2026, 12, 12), (date(2026, 12, 14), date(2026, 12, 21))),
    ("SPRING", 2027): Semester(
        "SPRING", 2027, date(2027, 1, 27), date(2027, 5, 11),
        (Break("Spring Break", date(2027, 3, 14), date(2027, 3, 21)),),
        date(2027, 5, 12), (date(2027, 5, 13), date(2027, 5, 20))),
}


def semester(season_type: str, season_year: int) -> Semester | None:
    return SEMESTERS.get((season_type.upper(), int(season_year)))


def schedule_window(term: Semester, team_start: date | None) -> tuple[date, date]:
    """Where a project's recommended pace may place dates.

    Work starts when the team does (never before the first day of classes) and ends
    on UMD's last day of classes. Team end dates are not used: they are often wrong
    in the roster, and the semester end is what the pace has to respect.
    """
    start = max(term.first_day, team_start or term.first_day)
    if start > term.last_day:
        start = term.first_day
    return start, term.last_day


def work_window(season_type: str, season_year: int, window_start, window_end):
    """The project's window, ending no earlier than UMD's last day of classes.

    Roster team end dates are sometimes wrong (two Fall 2026 projects say Sep 11, three days
    after they start); a semester-long project's work runs to the end of classes.
    """
    term = semester(season_type, season_year)
    if term is None or window_end is None:
        return window_start, window_end
    return window_start, max(window_end, term.last_day)


def to_teaching_day(term: Semester, day: date, window: tuple[date, date]) -> date:
    """Move a date onto a teaching day inside the window: back to the latest earlier one,
    or forward when none exists (so nothing lands on a weekend, a break or past classes)."""
    start, end = window
    day = min(max(day, start), end)
    probe = day
    while probe >= start:
        if term.is_teaching_day(probe):
            return probe
        probe -= timedelta(days=1)
    probe = day
    while probe <= end:
        if term.is_teaching_day(probe):
            return probe
        probe += timedelta(days=1)
    return day


def even_pace(term: Semester, window: tuple[date, date], count: int) -> list[date]:
    """Fallback pace: spread ``count`` tasks evenly over the window's teaching days, last one on the last day."""
    days = term.teaching_days(*window)
    if count <= 0 or not days:
        return []
    return [days[max(0, round((i + 1) * len(days) / count) - 1)] for i in range(count)]


def teaching_weeks(term: Semester, window: tuple[date, date]) -> list[tuple[date, date]]:
    """The window's teaching weeks, Monday to Sunday, as (first, last) teaching day of each.

    A week counts when it has at least one teaching day in the window, so a short week
    (Thanksgiving's Monday and Tuesday) still needs work, while a full break week does not.
    """
    weeks: dict[date, list[date]] = {}
    for day in term.teaching_days(*window):
        weeks.setdefault(day - timedelta(days=day.weekday()), []).append(day)
    return [(days[0], days[-1]) for _, days in sorted(weeks.items())]
