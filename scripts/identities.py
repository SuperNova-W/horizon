"""Link commits to the member who wrote them, when Horizon cannot tell on its own.

Horizon matches a commit by club email, by full name, or by who opened the pull request. A nickname with
a personal email matches nothing, and its owner is then missing from the ranking.

Commands:

    list                          this season's unlinked commit authors, with the teammates who have no commits
    link EMAIL USERNAME --by YOU  record who an author is; used from the next pool run on
    unlink EMAIL                  remove a link

Links hold personal email addresses, so they live only in the database, never in this public repository.
"""
from __future__ import annotations

import argparse
import sys

import psycopg

from pipeline.config import get_pipeline_settings

_SEASON = """WITH season AS (SELECT season_type,season_year FROM horizon_gt_features.projects WHERE NOT archived
  ORDER BY season_year DESC,season_type DESC LIMIT 1),
project AS (SELECT p.* FROM horizon_gt_features.projects p JOIN season USING (season_type,season_year) WHERE NOT p.archived),
commits AS (SELECT p.project_pk,p.friendly_name,g.author_name,lower(g.author_email) AS email,g.authentik_user_pk
  FROM project p JOIN horizon_gt_features.project_repositories r USING (project_pk)
  JOIN horizon_gt_features.git_commits g ON (g.organization,g.repository)=(r.organization,r.repository)
 WHERE g.committed_at>=p.window_start)"""
_UNLINKED = _SEASON + """ SELECT friendly_name,min(author_name),email,count(*) FROM commits c
 WHERE authentik_user_pk IS NULL AND NOT EXISTS (SELECT 1 FROM horizon_gt_features.git_identity_links l WHERE l.author_email=c.email)
 GROUP BY 1,3 ORDER BY 1,4 DESC"""
_WITHOUT = _SEASON + """ SELECT p.friendly_name,m.display_name,m.username FROM project p
  JOIN horizon_gt_features.project_members m USING (project_pk)
 WHERE m.roles && ARRAY['engineer','tech_lead']::text[]
   AND EXISTS (SELECT 1 FROM commits c WHERE c.project_pk=p.project_pk)
   AND NOT EXISTS (SELECT 1 FROM commits c WHERE c.project_pk=p.project_pk AND c.authentik_user_pk=m.authentik_user_pk)
   AND NOT EXISTS (SELECT 1 FROM horizon_gt_features.git_identity_links l WHERE l.authentik_user_pk=m.authentik_user_pk)
 ORDER BY 1,2"""


def report(connection) -> list[str]:
    authors, members = connection.execute(_UNLINKED).fetchall(), connection.execute(_WITHOUT).fetchall()
    lines = []
    for project in dict.fromkeys(row[0] for row in [*authors, *members]):
        lines.append(project)
        lines += [f"  unlinked author: {name} <{email}>, {count} commits" for p, name, email, count in authors if p == project]
        lines += [f"  no commits yet:  {name} ({login})" for p, name, login in members if p == project]
    return lines or ["Every commit author is linked."]


def link(connection, email: str, username: str, by: str) -> str:
    email = email.strip().lower()
    if not connection.execute("SELECT 1 FROM horizon_gt_features.git_commits WHERE lower(author_email)=%s LIMIT 1", (email,)).fetchone():
        raise ValueError(f"No commit uses {email}; see `list`.")
    found = connection.execute("""SELECT DISTINCT ON (authentik_user_pk) authentik_user_pk,display_name
        FROM horizon_gt_features.member_roster_snapshot WHERE lower(username)=lower(%s)
        ORDER BY authentik_user_pk,retrieved_at DESC""", (username.strip(),)).fetchall()
    if len(found) != 1:
        raise ValueError(f"No single member has the username {username!r}.")
    connection.execute("""INSERT INTO horizon_gt_features.git_identity_links (author_email,authentik_user_pk,set_by)
        VALUES (%s,%s,%s) ON CONFLICT (author_email) DO UPDATE
        SET authentik_user_pk=EXCLUDED.authentik_user_pk,set_by=EXCLUDED.set_by,set_at=now()""", (email, found[0][0], by))
    return f"{email} -> {found[0][1]}, from the next pool run on"


def unlink(connection, email: str) -> str:
    removed = connection.execute("DELETE FROM horizon_gt_features.git_identity_links WHERE author_email=%s",
                                 (email.strip().lower(),)).rowcount
    return "Link removed." if removed else "There was no such link."


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    linker = commands.add_parser("link")
    linker.add_argument("email")
    linker.add_argument("username")
    linker.add_argument("--by", required=True, help="who confirmed it")
    commands.add_parser("unlink").add_argument("email")
    options = parser.parse_args(argv)
    database_url = (get_pipeline_settings().database_url or "").strip()
    if not database_url:
        print("HORIZON_DATABASE_URL is not set.", file=sys.stderr)
        return 1
    with psycopg.connect(database_url, connect_timeout=10) as connection:
        print(f"Database: {connection.info.dbname} on {connection.info.host}", file=sys.stderr)
        try:
            print("\n".join(report(connection)) if options.command == "list"
                  else unlink(connection, options.email) if options.command == "unlink"
                  else link(connection, options.email, options.username, options.by))
        except ValueError as error:
            print(error, file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
