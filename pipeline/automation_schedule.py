"""Calendar gate for GitHub's daily tick; keep a four-day cadence across months."""
from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta, timezone
import os
from zoneinfo import ZoneInfo

FIRST_RUN = date(2026, 12, 7)
RUN_TIME = time(23, 59)
RUN_ZONE = ZoneInfo("America/New_York")


def scheduled_date(now: datetime) -> date:
    """Most recent daily tick, including runs delayed past local midnight."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("The schedule clock must include a timezone.")
    local = now.astimezone(RUN_ZONE)
    return local.date() - timedelta(days=local.time() < RUN_TIME)


def is_due(now: datetime) -> bool:
    elapsed = (scheduled_date(now) - FIRST_RUN).days
    return elapsed >= 0 and elapsed % 4 == 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manual", action="store_true")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    due = args.manual or is_due(now)
    output = f"due={str(due).lower()}\n"
    if path := os.environ.get("GITHUB_OUTPUT"):
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(output)
    print(f"Scheduled date: {scheduled_date(now)}; pipeline due: {due}")


if __name__ == "__main__":
    main()
