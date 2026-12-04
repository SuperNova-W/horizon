"""Freeze source activity into a project publication, without querying Gitea at read time."""
from datetime import datetime, timezone


def aggregate_activity(repositories: list[tuple[str, str]], snapshots: dict[tuple[str, str], dict]) -> dict:
    """Sum counts only with complete repository coverage; retain real zeros.

    Oldest PR is the maximum age among open PRs, measured at source retrieval.
    Missing a repository makes its project unknown rather than a partial total.
    """
    rows = [snapshots.get(pair) for pair in repositories]
    complete = all(row is not None for row in rows)
    result = {"openPrs": None, "oldestPrDays": None, "branchesAhead": None,
              "openIssues": None, "sourceAsOf": None}
    if not complete:
        return result
    for public, source in (("openPrs", "open_prs"), ("branchesAhead", "branches_ahead"),
                           ("openIssues", "open_issues")):
        values = [row[source] for row in rows]
        if all(value is not None for value in values):
            result[public] = sum(values)
    if rows:
        result["sourceAsOf"] = min(row["retrieved_at"] for row in rows).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        if result["openPrs"]:
            result["oldestPrDays"] = max(
                (row["retrieved_at"] - row["oldest_open_pr_at"]).days
                for row in rows if row["oldest_open_pr_at"] is not None)
    return result


def freeze_project_activity(connection, project_pks: list[str], repositories: list[tuple],
                            season_type: str, season_year: int, as_of: datetime) -> dict:
    """Use only the latest completed season source run at/before the project cutoff.

    Never fall back to an older repository snapshot when a newer ingest could
    not observe it. The result joins the immutable analysis input and its hash.
    """
    rows = connection.execute("""SELECT a.organization,a.repository,a.retrieved_at,
            a.open_prs,a.oldest_open_pr_at,a.branches_ahead,a.open_issues
        FROM horizon_gt_features.repository_activity a
        WHERE a.dagster_run_id = (
            SELECT dagster_run_id FROM horizon_gt_features.project_source_runs
            WHERE season_type=%s AND season_year=%s AND status='complete' AND completed_at<=%s
            ORDER BY completed_at DESC,dagster_run_id DESC LIMIT 1)
          AND a.retrieved_at<=%s""", (season_type, season_year, as_of, as_of)).fetchall()
    snapshots = {(r[0], r[1]): dict(zip(("retrieved_at", "open_prs", "oldest_open_pr_at",
                                       "branches_ahead", "open_issues"), r[2:])) for r in rows}
    return {pk: aggregate_activity([(org, repo) for project, org, repo in repositories if project == pk],
                                   snapshots) for pk in project_pks}
