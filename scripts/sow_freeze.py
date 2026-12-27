"""Admin override for the once-per-semester SOW breakdown.

A semester keeps the tasks of its first SOW breakdown, so progress stays comparable all semester:

* the first project run pins the season's breakdown prompt version, and later prompt changes
  apply to the next semester;
* a revised SOW file for a project that already has a breakdown is held, and the original stays
  current.

Commands:

    status      show the pinned prompt version and any held SOW revisions
    accept      accept a project's held revision; the next pool run makes it current and the
                next signals run breaks it down again
    pin-prompt  move a whole season to another prompt version; every SOW is broken down again
"""
from __future__ import annotations

import argparse
import re
import sys

import psycopg

from pipeline.config import get_pipeline_settings
from pipeline.projects.sow_breakdown import prompt_path


def _season(value: str) -> tuple[str, int]:
    match = re.fullmatch(r"(FALL|SPRING)-(\d{4})", value.upper())
    if not match:
        raise argparse.ArgumentTypeError("Season must look like FALL-2026.")
    return match.group(1), int(match.group(2))


def status(connection, season_type: str, season_year: int) -> list[str]:
    row = connection.execute("""SELECT prompt_version,pinned_at,pinned_by FROM horizon_projects.sow_breakdown_seasons
        WHERE season_type=%s AND season_year=%s""", (season_type, season_year)).fetchone()
    lines = [f"Prompt: {row[0]} (pinned {row[1]:%Y-%m-%d} by {row[2]})" if row
             else "Prompt: not pinned yet (the next project run pins the current version)"]
    for project, file_name, first_seen, accepted, applied in connection.execute(
            """SELECT coalesce(p.friendly_name,r.project_pk),r.pending_file_name,r.first_seen_at,r.accepted_at,r.applied_at
                 FROM horizon_projects.sow_revisions r
                 LEFT JOIN horizon_gt_features.projects p ON p.project_pk=r.project_pk
                WHERE r.season_type=%s AND r.season_year=%s ORDER BY r.first_seen_at""",
            (season_type, season_year)).fetchall():
        state = ("applied" if applied else "accepted, waiting for the next pool run" if accepted else "held")
        lines.append(f"{project}: {file_name} (first seen {first_seen:%Y-%m-%d}) - {state}")
    return lines


def accept(connection, season_type: str, season_year: int, project: str, by: str) -> int:
    """Accept the held revisions of ``project`` (a project key, Gitea org or name)."""
    return connection.execute(
        """UPDATE horizon_projects.sow_revisions r SET accepted_at=now(),accepted_by=%s
             FROM horizon_gt_features.projects p
            WHERE p.project_pk=r.project_pk AND r.season_type=%s AND r.season_year=%s
              AND %s IN (p.project_pk,p.gitea_org,p.friendly_name) AND r.accepted_at IS NULL""",
        (by, season_type, season_year, project)).rowcount


def pin_prompt(connection, season_type: str, season_year: int, version: str, by: str) -> None:
    prompt_path(version)  # refuses a version with no prompt file
    connection.execute(
        """INSERT INTO horizon_projects.sow_breakdown_seasons (season_type,season_year,prompt_version,pinned_by)
           VALUES (%s,%s,%s,%s) ON CONFLICT (season_type,season_year) DO UPDATE
           SET prompt_version=EXCLUDED.prompt_version,pinned_at=now(),pinned_by=EXCLUDED.pinned_by""",
        (season_type, season_year, version, by))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("status", "accept", "pin-prompt"))
    parser.add_argument("--season", type=_season, required=True, help="for example FALL-2026")
    parser.add_argument("--project", help="accept: project key, Gitea org or name")
    parser.add_argument("--version", help="pin-prompt: for example sow-breakdown-v4")
    parser.add_argument("--by", default="admin", help="who made the change, for the record")
    args = parser.parse_args(argv)
    database_url = (get_pipeline_settings().database_url or "").strip()
    if not database_url:
        parser.error("Set HORIZON_DATABASE_URL.")
    season_type, season_year = args.season
    with psycopg.connect(database_url, connect_timeout=10) as connection:
        if args.command == "status":
            print("\n".join(status(connection, season_type, season_year)))
        elif args.command == "accept":
            if not args.project:
                parser.error("accept needs --project.")
            count = accept(connection, season_type, season_year, args.project, args.by)
            print(f"Accepted {count} held revision(s)." if count else "No held revision for that project.")
            return 0 if count else 1
        else:
            if not args.version:
                parser.error("pin-prompt needs --version.")
            pin_prompt(connection, season_type, season_year, args.version, args.by)
            print(f"{season_type}-{season_year} now uses {args.version}; the next signals run breaks every SOW down again.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
