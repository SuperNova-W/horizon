"""Asset checks: the places where "it ran" is not the same as "it worked".

Every check here exists because the legacy run passed without one. It recorded
``blame_lines: 0`` for all 132 members and reported ``blame_status: complete``,
because nothing threw -- so completeness was inferred from the absence of an
exception rather than from the presence of data. These assert the presence of
data.
"""

# No `from __future__ import annotations` in this module: Dagster resolves the
# context and asset-input annotations at decoration time, and PEP 563 turns them
# into strings it then refuses.
from datetime import datetime, timezone

from dagster import AssetCheckExecutionContext, AssetCheckResult, AssetCheckSeverity, AssetIn, AssetKey, asset_check
from psycopg import sql

from .assets import (
    BlameCapture,
    gitea_pull_requests,
    peopleportal_projects,
    persist_survey_responses,
    project_repositories,
    authentik_users,
    blame_capture,
    blame_records,
    identity_clusters,
    member_pr_review_counts,
    persist_project_sources,
    ranking_run as ranking_run_asset,
    ranked_members as ranked_members_asset,
)
from .assets.persistence import persist_blame_commit_summary
from .blame_parser import BlameRecord
from .blame_summary import BlameCommitSummary, summarize_blame
from .identity import IdentityCluster
from .ownership import EngineeringContribution
from .pull_requests import PullRequestReviewCounts
from .project_sources import ProjectRepositoryRow, ProjectSources, PullRequestSources
from .resources import AuthentikRoster
from .storage import PostgresResource
from .monitoring import (
    complete_pipeline_run_manifest,
    is_fresh,
    pr_manifest_is_complete,
    sow_source_timestamp,
    survey_source_timestamp,
)
from .ranking.members import RankedMember, select_ranked_members, tech_lead_selection_evidence
from .ranking.sources import check_source_freshness
from .ranking import store as ranking_store
from .projects.assets import sow_task_matches, sow_task_status
from .assets.ranking import RankingRun
from .projects.assets import ProjectRun, SowDocumentRef, project_run as project_run_asset, sow_documents, sow_tasks
from .projects.sow_breakdown import PROMPT_VERSION


def _snapshot_mismatches(
    expected: list[RankedMember],
    actual: list[tuple],
    expected_evidence: dict,
    actual_evidence: dict,
    reported_count: int,
) -> dict:
    expected_rows = [
        (
            row.authentik_user_pk, row.project_pk, row.role, row.display_name,
            row.role_title, row.project_name, row.comparison_group,
            row.tenure_semesters, row.window_start, row.window_end,
        )
        for row in expected
    ]
    expected_rows.sort(key=lambda row: (row[1], row[0]))
    actual_rows = sorted(actual, key=lambda row: (row[1], row[0]))
    tech_lead_pks = [row[0] for row in actual if row[2] == "tech_lead"]
    invalid_groups = [
        (row[0], row[1], row[2], row[6])
        for row in actual
        if row[2] not in {"engineer", "tech_lead"}
        or (row[2] == "tech_lead" and row[6] != "club:tech_lead")
        or (row[2] == "engineer" and row[6] != f"project:{row[1]}:engineer")
    ]
    null_rows = sum(
        any(row[index] is None for index in (0, 1, 3, 5, 6, 8, 9)) for row in actual
    )
    return {
        "expected_row_count": len(expected),
        "actual_row_count": len(actual),
        "reported_row_count": reported_count,
        "rows_match_roster": actual_rows == expected_rows,
        "one_tech_lead_row_per_person": len(tech_lead_pks) == len(set(tech_lead_pks)),
        "valid_role_comparison_groups": not invalid_groups,
        "selection_evidence_matches": expected_evidence == actual_evidence,
        "invalid_groups": invalid_groups,
        "null_rows": null_rows,
    }


@asset_check(
    asset=ranking_run_asset,
    name="ranking_source_provenance",
    blocking=False,
    description=(
        "Checks the ranking run's persisted source IDs against the latest complete "
        "repository runs at its persisted as_of and verifies the eight-day freshness window."
    ),
    metadata={
        "spec": "T4.1", "owner": "team:MichaelHiddenMB",
        "track_owner": "team:MichaelHiddenMB",
    },
)
def ranking_source_provenance(
    ranking_run: RankingRun,
    postgres: PostgresResource,
) -> AssetCheckResult:
    with postgres.connect() as connection:
        record = ranking_store.read_ranking_run_by_id(connection, ranking_run.ranking_run_id)
        if record is None:
            return AssetCheckResult(
                passed=False, severity=AssetCheckSeverity.ERROR,
                description="The ranking run row is missing after materialization.",
                metadata={"ranking_run_id": ranking_run.ranking_run_id,
                          "ranking_run_rows": 0, "source_repo_count": 0,
                          "stale_repo_count": 0, "null_rows": 1},
            )
        repositories = ranking_store.read_project_repositories(
            connection, record.season_type, record.season_year
        )
        latest = ranking_store.latest_complete_runs(connection, record.as_of)
        freshness = check_source_freshness(repositories, latest, record.as_of)
        matches = freshness.source_runs == record.source_runs
        passed = bool(repositories) and freshness.is_fresh and matches
        return AssetCheckResult(
            passed=passed,
            severity=AssetCheckSeverity.ERROR,
            description=(
                "Persisted repository provenance is complete and fresh."
                if passed else
                "Persisted source provenance is incomplete, stale, or does not match source manifests."
            ),
            metadata={
                "ranking_run_id": record.ranking_run_id,
                "ranking_run_rows": 1,
                "source_repo_count": len(repositories),
                "persisted_source_count": len(record.source_runs),
                "stale_repo_count": len(freshness.stale),
                "source_runs_match_latest": matches,
                "null_rows": int(not bool(record.source_runs)),
                "stale_repositories": list(freshness.stale),
            },
        )


@asset_check(
    asset=ranked_members_asset,
    name="ranked_member_snapshot_integrity",
    blocking=False,
    description=(
        "Checks persisted snapshot rows against the run roster, role/group contract, "
        "capped project windows, club-wide tech-lead uniqueness and private selection evidence."
    ),
    additional_ins={"ranking_run": AssetIn(AssetKey(["horizon_ranking", "ranking_run"]))},
    metadata={
        "spec": "T4.1", "owner": "team:MichaelHiddenMB",
        "track_owner": "team:MichaelHiddenMB",
    },
)
def ranked_member_snapshot_integrity(
    ranked_members: int,
    ranking_run: RankingRun,
    postgres: PostgresResource,
) -> AssetCheckResult:
    with postgres.connect() as connection:
        record = ranking_store.read_ranking_run_by_id(connection, ranking_run.ranking_run_id)
        if record is None:
            return AssetCheckResult(
                passed=False, severity=AssetCheckSeverity.ERROR,
                description="The ranking run row is missing for the member snapshot.",
                metadata={"ranking_run_id": ranking_run.ranking_run_id,
                          "expected_row_count": ranked_members,
                          "actual_row_count": 0, "null_rows": 1},
            )
        projects = ranking_store.read_season_projects(connection, record.season_type, record.season_year)
        members = ranking_store.read_season_members(connection, record.season_type, record.season_year)
        expected = select_ranked_members(projects, members, record.as_of)
        actual = connection.execute(
            """SELECT authentik_user_pk, project_pk, role, display_name, role_title,
                      project_name, comparison_group, tenure_semesters, window_start, window_end
               FROM horizon_ranking.ranked_members WHERE ranking_run_id = %s
               ORDER BY project_pk, authentik_user_pk""",
            (record.ranking_run_id,),
        ).fetchall()
        mismatch = _snapshot_mismatches(
            expected, actual, tech_lead_selection_evidence(projects, members),
            record.selection_evidence, ranked_members,
        )
        passed = (
            mismatch["rows_match_roster"]
            and mismatch["one_tech_lead_row_per_person"]
            and mismatch["valid_role_comparison_groups"]
            and mismatch["selection_evidence_matches"]
            and mismatch["actual_row_count"] == mismatch["reported_row_count"]
            and mismatch["null_rows"] == 0
        )
        return AssetCheckResult(
            passed=passed,
            severity=AssetCheckSeverity.ERROR,
            description=(
                "Ranked member rows match the roster and snapshot contract."
                if passed else "Ranked member snapshot failed an integrity check."
            ),
            metadata={"ranking_run_id": record.ranking_run_id, **mismatch},
        )


@asset_check(
    asset=persist_blame_commit_summary,
    blocking=True,
    description="Checks T2.5 summary line conservation and reconciliation with engineering features.",
    additional_ins={
        "blame_records": AssetIn("blame_records"),
        "identity_clusters": AssetIn("identity_clusters"),
        "engineering_contribution": AssetIn("engineering_contribution"),
    },
)
def summary_matches_blame(
    context: AssetCheckExecutionContext,
    persist_blame_commit_summary: int,
    blame_records: list[BlameRecord],
    identity_clusters: list[IdentityCluster],
    engineering_contribution: list[EngineeringContribution],
    postgres: PostgresResource,
) -> AssetCheckResult:
    summary = summarize_blame(blame_records, identity_clusters)
    eligible_by_pk: dict[str, int] = {}
    non_boundary_by_pk: dict[str, int] = {}
    for row in summary:
        if row.authentik_user_pk is not None and row.eligible:
            pk = row.authentik_user_pk
            eligible_by_pk[pk] = eligible_by_pk.get(pk, 0) + row.line_count
            if not row.reaches_history_boundary:
                non_boundary_by_pk[pk] = non_boundary_by_pk.get(pk, 0) + row.line_count
    feature_eligible: dict[str, int] = {}
    feature_non_boundary: dict[str, int] = {}
    for row in engineering_contribution:
        if row.authentik_user_pk is not None:
            pk = row.authentik_user_pk
            feature_eligible[pk] = feature_eligible.get(pk, 0) + row.eligible_source_lines
            feature_non_boundary[pk] = feature_non_boundary.get(pk, 0) + row.non_boundary_surviving_lines
    with postgres.connect() as connection:
        persisted = connection.execute("""
            SELECT count(*), coalesce(sum(line_count), 0),
                   coalesce(sum(line_count) FILTER (WHERE eligible AND authentik_user_pk IS NOT NULL), 0),
                   coalesce(sum(line_count) FILTER (WHERE eligible AND NOT reaches_history_boundary AND authentik_user_pk IS NOT NULL), 0)
            FROM horizon_gt_features.blame_commit_summary WHERE run_id = %s
        """, (context.run.run_id,)).fetchone()
        persisted_by_pk = connection.execute("""
            SELECT authentik_user_pk,
                   coalesce(sum(line_count) FILTER (WHERE eligible), 0),
                   coalesce(sum(line_count) FILTER (WHERE eligible AND NOT reaches_history_boundary), 0)
            FROM horizon_gt_features.blame_commit_summary
            WHERE run_id = %s AND authentik_user_pk IS NOT NULL
            GROUP BY authentik_user_pk
        """, (context.run.run_id,)).fetchall()
    persisted_eligible = {r[0]: r[1] for r in persisted_by_pk}
    persisted_non_boundary = {r[0]: r[2] for r in persisted_by_pk}
    mismatches = {
        "line_total": {"summary": sum(r.line_count for r in summary), "blame": len(blame_records)},
        "eligible_by_pk": {pk: (eligible_by_pk.get(pk, 0), feature_eligible.get(pk, 0)) for pk in set(eligible_by_pk) | set(feature_eligible) if eligible_by_pk.get(pk, 0) != feature_eligible.get(pk, 0)},
        "non_boundary_by_pk": {pk: (non_boundary_by_pk.get(pk, 0), feature_non_boundary.get(pk, 0)) for pk in set(non_boundary_by_pk) | set(feature_non_boundary) if non_boundary_by_pk.get(pk, 0) != feature_non_boundary.get(pk, 0)},
        "persisted_rows": {"summary": persist_blame_commit_summary, "calculated": len(summary)},
        "persisted_line_total": {"persisted": persisted[1], "blame": len(blame_records)},
        "persisted_row_count": {"persisted": persisted[0], "calculated": len(summary)},
        "persisted_eligible_by_pk": {pk: (persisted_eligible.get(pk, 0), eligible_by_pk.get(pk, 0)) for pk in set(persisted_eligible) | set(eligible_by_pk) if persisted_eligible.get(pk, 0) != eligible_by_pk.get(pk, 0)},
        "persisted_non_boundary_by_pk": {pk: (persisted_non_boundary.get(pk, 0), non_boundary_by_pk.get(pk, 0)) for pk in set(persisted_non_boundary) | set(non_boundary_by_pk) if persisted_non_boundary.get(pk, 0) != non_boundary_by_pk.get(pk, 0)},
    }
    passed = (mismatches["line_total"]["summary"] == mismatches["line_total"]["blame"]
        and not mismatches["eligible_by_pk"] and not mismatches["non_boundary_by_pk"]
        and not mismatches["persisted_eligible_by_pk"] and not mismatches["persisted_non_boundary_by_pk"]
        and mismatches["persisted_rows"]["summary"] == mismatches["persisted_rows"]["calculated"]
        and persisted[0] == len(summary) and persisted[1] == len(blame_records))
    return AssetCheckResult(passed=passed, severity=AssetCheckSeverity.ERROR, description="Summary conserves every blame line and reconciles resolved eligible metrics." if passed else "Blame summary does not conserve or reconcile.", metadata={"mismatches": mismatches})


@asset_check(
    asset=authentik_users,
    description="The People Portal-managed Authentik roster contains members.",
)
def roster_is_non_empty(authentik_users: AuthentikRoster) -> AssetCheckResult:
    count = len(authentik_users.users)
    return AssetCheckResult(
        passed=count > 0,
        severity=AssetCheckSeverity.ERROR,
        description=(
            f"Roster contains {count} user(s)."
            if count
            else "The roster is empty; refusing to treat this as a valid member snapshot."
        ),
        metadata={"users": count, "retrieved_at": authentik_users.retrieved_at.isoformat()},
    )


@asset_check(
    asset=identity_clusters,
    description=(
        "Unmatched and ambiguous Git author emails stay visible for human review."
    ),
)
def git_identity_mappings_need_review(
    identity_clusters: list[IdentityCluster],
) -> AssetCheckResult:
    unresolved = [row for row in identity_clusters if row.authentik_user_pk is None]
    unmatched = sum(row.match_method == "unmatched" for row in unresolved)
    ambiguous = sum(row.match_method == "ambiguous_email" for row in unresolved)
    passed = bool(identity_clusters) and not unresolved
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.WARN,
        description=(
            f"All {len(identity_clusters)} Git identities resolve to one roster PK."
            if passed
            else f"{unmatched} unmatched and {ambiguous} ambiguous Git identity(ies) need review."
        ),
        metadata={
            "identities": len(identity_clusters),
            "resolved": len(identity_clusters) - len(unresolved),
            "unmatched": unmatched,
            "ambiguous": ambiguous,
        },
    )


@asset_check(
    asset=member_pr_review_counts,
    description=(
        "Submitted PR reviews map to a unique Authentik username; unresolved "
        "Gitea logins stay visible for manual review."
    ),
)
def pr_reviewers_resolve_or_need_review(
    member_pr_review_counts: PullRequestReviewCounts,
) -> AssetCheckResult:
    unresolved = member_pr_review_counts.unresolved_reviewers
    logins = sorted({review.reviewer_login for review in unresolved})
    return AssetCheckResult(
        passed=not unresolved,
        severity=AssetCheckSeverity.WARN,
        description=(
            "Every submitted review maps to one roster member."
            if not unresolved
            else f"{len(unresolved)} submitted review(s) from {len(logins)} "
            "unresolved or ambiguous Gitea login(s) need review."
        ),
        metadata={
            "unresolved_reviews": len(unresolved),
            "unresolved_reviewer_logins": logins,
            "submitted_reviews_observed": member_pr_review_counts.submitted_reviews_observed,
        },
    )


@asset_check(
    asset=blame_capture,
    description="A capture that blamed no files at all is a failure, not an empty repo.",
)
def capture_is_non_empty(blame_capture: BlameCapture) -> AssetCheckResult:
    passed = blame_capture.files_captured > 0 and blame_capture.files_failed == 0

    if passed:
        description = (
            f"{blame_capture.files_captured} of {blame_capture.files_tracked} tracked "
            f"files captured ({blame_capture.files_skipped_binary} binary, "
            f"{blame_capture.files_empty} empty, 0 failed; "
            f"{blame_capture.bytes_written} bytes)."
        )
    else:
        description = (
            f"{blame_capture.slug} has an unusable capture: "
            f"{blame_capture.files_tracked} tracked files "
            f"({blame_capture.files_captured} captured, "
            f"{blame_capture.files_skipped_binary} binary, "
            f"{blame_capture.files_empty} empty, "
            f"{blame_capture.files_failed} failed). A failed or empty capture "
            "cannot be used for attribution."
        )

    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        description=description,
        metadata={
            "files_tracked": blame_capture.files_tracked,
            "files_captured": blame_capture.files_captured,
            "files_skipped_binary": blame_capture.files_skipped_binary,
            "files_empty": blame_capture.files_empty,
            "files_failed": blame_capture.files_failed,
            "bytes_written": blame_capture.bytes_written,
        },
    )


@asset_check(
    asset=blame_capture,
    description="Every tracked path is accounted for exactly once in the capture result.",
)
def capture_accounts_for_every_tracked_file(
    blame_capture: BlameCapture,
) -> AssetCheckResult:
    accounted = (
        blame_capture.files_captured
        + blame_capture.files_skipped_binary
        + blame_capture.files_empty
        + blame_capture.files_failed
    )
    passed = (
        accounted == blame_capture.files_tracked
        and len(blame_capture.captured_paths) == blame_capture.files_captured
    )
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        description=(
            f"{accounted} of {blame_capture.files_tracked} tracked files accounted for; "
            f"{len(blame_capture.captured_paths)} captured paths recorded."
        ),
        metadata={
            "files_tracked": blame_capture.files_tracked,
            "files_accounted_for": accounted,
            "captured_paths": len(blame_capture.captured_paths),
        },
    )


# The 14 fields git blame emits that the coverage matrix maps to a column.
# Required fields must be present on every blamed line. The parser rejects
# missing porcelain keys; these checks also catch invalid values after parsing.
_REQUIRED_FIELDS = {
    "header sha": lambda r: bool(r.commit_sha),
    "final line number": lambda r: r.line_number_in_file > 0,
    "origin line number": lambda r: r.line_number_at_origin > 0,
    "author": lambda r: bool(r.author_name.strip()),
    "author-mail": lambda r: bool(r.author_email.strip()),
    "author-time": lambda r: r.authored_at_epoch is not None,
    "author-tz": lambda r: bool(r.author_utc_offset.strip()),
    "committer": lambda r: bool(r.committer_name.strip()),
    "committer-mail": lambda r: bool(r.committer_email.strip()),
    "committer-time": lambda r: r.committed_at_epoch is not None,
    "committer-tz": lambda r: bool(r.committer_utc_offset.strip()),
    "filename": lambda r: bool(r.origin_file_path),
    "blamed path": lambda r: bool(r.blamed_file_path),
}

# The other two are conditional on the repository's shape, not on the parser.
# `previous` is absent when every surviving line comes from a commit with no
# parent -- true of any young repo. `boundary` is absent when no surviving line
# reaches the root commit. Failing a run for either would mean a correct parse
# of a small repository reports as broken, so they warn instead.
_CONDITIONAL_FIELDS = {
    "previous": lambda r: r.previous_commit_sha,
    "boundary": lambda r: r.reaches_history_boundary,
}


@asset_check(
    asset=blame_records,
    description="Every git blame field the schema stores is populated by at least one record.",
)
def records_carry_every_field(blame_records: list[BlameRecord]) -> AssetCheckResult:
    if not blame_records:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            description="no records at all, so no field is populated.",
        )

    def invalid_required(fields):
        return sorted(
            name
            for name, read in fields.items()
            if not all(read(record) for record in blame_records)
        )

    missing = invalid_required(_REQUIRED_FIELDS)
    absent = sorted(
        name
        for name, read in _CONDITIONAL_FIELDS.items()
        if not any(read(record) for record in blame_records)
    )

    if missing:
        description = f"never populated: {', '.join(missing)}."
    elif absent:
        description = (
            f"all {len(_REQUIRED_FIELDS)} always-present fields populated; "
            f"{', '.join(absent)} absent, which this repository's history can "
            "explain -- no surviving line has one."
        )
    else:
        description = (
            f"all {len(_REQUIRED_FIELDS) + len(_CONDITIONAL_FIELDS)} blame fields populated."
        )

    return AssetCheckResult(
        passed=not missing,
        severity=AssetCheckSeverity.ERROR if missing else AssetCheckSeverity.WARN,
        description=description,
        metadata={
            "records": len(blame_records),
            "fields_required": len(_REQUIRED_FIELDS),
            "fields_invalid_or_missing": len(missing),
            "conditional_fields_absent": ", ".join(absent) if absent else "none",
        },
    )


@asset_check(
    asset=blame_records,
    additional_ins={"blame_capture": AssetIn("blame_capture")},
    description="Every file the capture wrote a section for yields at least one record.",
)
def records_parse_completely(
    blame_records: list[BlameRecord],
    blame_capture: BlameCapture,
) -> AssetCheckResult:
    """A file that reached the capture but parsed to nothing is a parser bug.

    The capture layer already drops files that blame to nothing, so every
    section it wrote must come back out. Counting sections rather than trusting
    the record count is the point: 36,653 records from 240 of 241 files looks
    like a success until someone asks about the missing file.
    """

    parsed_paths = {record.blamed_file_path for record in blame_records}
    expected_paths = set(blame_capture.captured_paths)
    missing_paths = expected_paths - parsed_paths
    unexpected_paths = parsed_paths - expected_paths
    passed = not missing_paths and not unexpected_paths
    expected = len(expected_paths)

    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        description=(
            f"All {expected} captured files parsed."
            if passed
            else (
                f"Capture/parser path mismatch: {len(missing_paths)} captured file(s) "
                f"yielded no records and {len(unexpected_paths)} unexpected path(s) parsed."
            )
        ),
        metadata={
            "records": len(blame_records),
            "files_captured": expected,
            "files_parsed": len(parsed_paths),
            "missing_paths": sorted(missing_paths)[:20],
            "unexpected_paths": sorted(unexpected_paths)[:20],
        },
    )


@asset_check(
    asset=peopleportal_projects,
    blocking=True,
    description="People Portal returned at least one project for the semester (T1.1).",
)
def projects_are_non_empty(peopleportal_projects: ProjectSources) -> AssetCheckResult:
    count = len(peopleportal_projects.projects)
    return AssetCheckResult(
        passed=count > 0,
        severity=AssetCheckSeverity.ERROR,
        description=(
            f"{count} project(s) for {peopleportal_projects.season_type} "
            f"{peopleportal_projects.season_year}."
            if count
            else "People Portal returned zero projects; refusing to treat this as a real semester."
        ),
        metadata={"projects": count, "members": len(peopleportal_projects.members)},
    )


@asset_check(
    asset=project_repositories,
    blocking=True,
    additional_ins={"peopleportal_projects": AssetIn(["horizon_gt_features", "peopleportal_projects"])},
    description=(
        "Every non-archived project organization has at least one usable repository (T1.1)."
    ),
)
def project_orgs_have_repositories(
    project_repositories: list[ProjectRepositoryRow],
    peopleportal_projects: ProjectSources,
) -> AssetCheckResult:
    with_repos = {row.project_pk for row in project_repositories}
    missing = sorted(
        project.gitea_org
        for project in peopleportal_projects.projects
        if not project.archived
        and project.project_pk not in with_repos
    )
    # A team that has not created a repository yet is real data, not a broken
    # source: report it (WARN) but let the week run, so the other projects still
    # publish. Such projects simply get no code metrics.
    return AssetCheckResult(
        passed=not missing,
        severity=AssetCheckSeverity.WARN,
        description=(
            "Every non-archived project organization has repositories."
            if not missing
            else f"{len(missing)} non-archived project org(s) have no usable repository yet."
        ),
        metadata={"orgs_without_repositories": missing, "repositories": len(project_repositories)},
    )


@asset_check(
    asset=gitea_pull_requests,
    blocking=True,
    description=(
        "For every repository, the PRs fetched match the total Gitea reported (T1.1)."
    ),
)
def pull_request_pages_are_complete(
    gitea_pull_requests: PullRequestSources,
) -> AssetCheckResult:
    mismatched = {
        slug: {"reported": reported, "fetched": fetched}
        for slug, (reported, fetched) in gitea_pull_requests.pull_request_totals.items()
        if reported != fetched
    }
    return AssetCheckResult(
        passed=not mismatched,
        severity=AssetCheckSeverity.ERROR,
        description=(
            "PR page counts match for every repository."
            if not mismatched
            else f"PR count mismatch in {len(mismatched)} repositories."
        ),
        metadata={"mismatched": mismatched, "repositories": len(gitea_pull_requests.pull_request_totals)},
    )


def _check_as_of(context: AssetCheckExecutionContext) -> datetime | None:
    """Use an explicit zoned instant; reject malformed or timezone-naive tags."""
    value = context.run.tags.get("horizon/as_of")
    if value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo and parsed.utcoffset() is not None else None
    return datetime.now(timezone.utc)


@asset_check(
    asset=peopleportal_projects,
    blocking=True,
    description="People Portal project roster was retrieved within eight days of horizon/as_of.",
)
def project_source_freshness(
    context: AssetCheckExecutionContext,
    peopleportal_projects: ProjectSources,
) -> AssetCheckResult:
    retrieved_at = peopleportal_projects.retrieved_at
    as_of = _check_as_of(context)
    passed = as_of is not None and is_fresh(retrieved_at, as_of)
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        description="Project source is fresh." if passed else "Project source is missing, stale, or future-dated.",
        metadata={
            "as_of": as_of.isoformat() if as_of else "invalid or timezone-naive",
            "retrieved_at": retrieved_at.isoformat() if retrieved_at else "unavailable",
        },
    )


@asset_check(
    asset=gitea_pull_requests,
    blocking=True,
    description="Gitea pull request fetch is complete and fresh within eight days of horizon/as_of.",
    additional_ins={
        "project_repositories": AssetIn(["horizon_gt_features", "project_repositories"]),
    },
)
def pull_request_source_freshness(
    context: AssetCheckExecutionContext,
    gitea_pull_requests: PullRequestSources,
    project_repositories: list[ProjectRepositoryRow],
) -> AssetCheckResult:
    retrieved_at = gitea_pull_requests.retrieved_at
    as_of = _check_as_of(context)
    expected = {(r.organization, r.repository) for r in project_repositories}
    pages_complete = pr_manifest_is_complete(expected, gitea_pull_requests.pull_request_totals)
    passed = as_of is not None and is_fresh(retrieved_at, as_of) and pages_complete
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        description=(
            "Pull request source is fresh and complete."
            if passed else "Pull request source is missing, stale, future-dated, or incomplete."
        ),
        metadata={
            "as_of": as_of.isoformat() if as_of else "invalid or timezone-naive",
            "retrieved_at": retrieved_at.isoformat() if retrieved_at else "unavailable",
            "complete_repository_manifests": pages_complete,
            "repositories": len(gitea_pull_requests.pull_request_totals),
        },
    )


def _unavailable_check(reason: str) -> AssetCheckResult:
    return AssetCheckResult(
        passed=False, severity=AssetCheckSeverity.ERROR,
        description=reason, metadata={"contract_available": False},
    )


@asset_check(
    asset=persist_project_sources,
    blocking=False,
    description="Checks every expected repository has a complete fresh pipeline run.",
    additional_ins={
        "peopleportal_projects": AssetIn(["horizon_gt_features", "peopleportal_projects"]),
        "project_repositories": AssetIn(["horizon_gt_features", "project_repositories"]),
    },
)
def expected_repository_pipeline_freshness(
    context: AssetCheckExecutionContext,
    persist_project_sources: dict[str, int],
    peopleportal_projects: ProjectSources,
    project_repositories: list[ProjectRepositoryRow],
    postgres: PostgresResource,
) -> AssetCheckResult:
    del persist_project_sources
    as_of = _check_as_of(context)
    expected = {(row.organization, row.repository) for row in project_repositories}
    if as_of is None:
        return _unavailable_check("Repository freshness check rejected invalid or timezone-naive horizon/as_of.")
    if not expected or not peopleportal_projects.projects:
        return AssetCheckResult(
            passed=False, severity=AssetCheckSeverity.ERROR,
            description="Repository freshness unavailable: project or repository manifest is empty.",
            metadata={"expected_repositories": len(expected)},
        )
    with postgres.connect() as connection:
        exists = connection.execute(
            "SELECT to_regclass('horizon_gt_features.pipeline_runs') IS NOT NULL"
        ).fetchone()[0]
        if not exists:
            return _unavailable_check("Repository freshness unavailable: pipeline_runs contract missing.")
        rows = connection.execute(
            "SELECT organization, repository, status, completed_at "
            "FROM horizon_gt_features.pipeline_runs WHERE completed_at <= %s",
            (as_of,),
        ).fetchall()
    completed = complete_pipeline_run_manifest(
        expected,
        [{"organization": row[0], "repository": row[1], "status": row[2], "completed_at": row[3]}
         for row in rows],
        as_of,
    )
    invalid = sorted(
        repo for repo in expected
        if repo not in completed or not is_fresh(completed[repo], as_of)
    )
    fresh_count = sum(is_fresh(value, as_of) for value in completed.values())
    return AssetCheckResult(
        passed=not invalid,
        severity=AssetCheckSeverity.ERROR,
        description=("Every expected repository has a fresh complete run."
                     if not invalid else f"{len(invalid)} expected repository pipeline run(s) are missing or stale."),
        metadata={"as_of": as_of.isoformat(), "expected_repositories": len(expected),
                  "fresh_complete_runs": fresh_count, "invalid_repositories": len(invalid)},
    )


@asset_check(
    asset=persist_survey_responses,
    blocking=False,
    description="Checks the exact T3.4 survey source contracts when available.",
    additional_ins={"peopleportal_projects": AssetIn(["horizon_gt_features", "peopleportal_projects"])},
)
def survey_source_contract_freshness(
    context: AssetCheckExecutionContext,
    persist_survey_responses: dict[str, int],
    peopleportal_projects: ProjectSources,
    postgres: PostgresResource,
) -> AssetCheckResult:
    del persist_survey_responses
    as_of = _check_as_of(context)
    if as_of is None:
        return _unavailable_check("Survey freshness rejected invalid or timezone-naive horizon/as_of.")
    season_type, season_year = peopleportal_projects.season_type, peopleportal_projects.season_year
    with postgres.connect() as connection:
        if not all(connection.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()[0]
                   for table in ("horizon_gt_features.survey_rounds", "horizon_gt_features.survey_answers")):
            return _unavailable_check("Survey source unavailable: T3.4 survey_rounds/survey_answers tables missing.")
        proof = connection.execute("""SELECT dagster_run_id,retrieved_at,row_counts FROM horizon_gt_features.source_fetch_runs
            WHERE source_key='survey' AND season_type=%s AND season_year=%s AND status='complete'
            ORDER BY completed_at DESC,dagster_run_id DESC LIMIT 1""", (season_type, season_year)).fetchone()
        if proof is None:
            return _unavailable_check("Survey source has no successful validated fetch proof.")
        proof_run, timestamp, counts = proof
        actual_rounds = connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE season_type=%s AND season_year=%s AND last_seen_fetch_run_id=%s", (season_type, season_year, proof_run)).fetchone()[0]
        actual_answers = connection.execute("""SELECT count(*) FROM horizon_gt_features.survey_answers a
            JOIN horizon_gt_features.survey_rounds r USING(round_id)
            WHERE r.season_type=%s AND r.season_year=%s AND a.last_seen_fetch_run_id=%s""", (season_type, season_year, proof_run)).fetchone()[0]
        counts_match = counts == {"survey_rounds": actual_rounds, "survey_answers": actual_answers}
    passed = counts_match and is_fresh(timestamp, as_of)
    return AssetCheckResult(
        passed=passed, severity=AssetCheckSeverity.ERROR,
        description=("Survey source is fresh; zero answers is valid when season rounds prove fetch."
                     if passed else "Survey source unavailable or stale: season fetch proof/rounds are missing or invalid."),
        metadata={"as_of": as_of.isoformat(), "season": f"{season_type}-{season_year}",
                  "rounds": actual_rounds, "answers": actual_answers, "fetch_run_id": proof_run,
                  "counts_reconciled": counts_match},
    )


@asset_check(
    asset=persist_project_sources,
    blocking=False,
    description="Checks the exact T5.3 sow_documents source contract when available.",
    additional_ins={
        "peopleportal_projects": AssetIn(["horizon_gt_features", "peopleportal_projects"]),
    },
)
def sow_source_contract_freshness(
    context: AssetCheckExecutionContext,
    persist_project_sources: dict[str, int],
    peopleportal_projects: ProjectSources,
    postgres: PostgresResource,
) -> AssetCheckResult:
    del persist_project_sources
    as_of = _check_as_of(context)
    if as_of is None:
        return _unavailable_check("SOW freshness rejected invalid or timezone-naive horizon/as_of.")
    season_type, season_year = peopleportal_projects.season_type, peopleportal_projects.season_year
    with postgres.connect() as connection:
        if not connection.execute(
            "SELECT to_regclass('horizon_projects.sow_documents') IS NOT NULL"
        ).fetchone()[0]:
            return _unavailable_check("SOW source unavailable: T5.3 sow_documents table missing.")
        docs = connection.execute(
            "SELECT sow_id, project_pk, season_type, season_year, retrieved_at "
            "FROM horizon_projects.sow_documents WHERE season_type=%s AND season_year=%s",
            (season_type, season_year),
        ).fetchall()
    doc_rows = [{"sow_id": d[0], "project_pk": d[1], "season_type": d[2],
                 "season_year": d[3], "retrieved_at": d[4]} for d in docs]
    timestamp = sow_source_timestamp(
        doc_rows, season_type=season_type, season_year=season_year, as_of=as_of,
    )
    passed = is_fresh(timestamp, as_of)
    return AssetCheckResult(
        passed=passed, severity=AssetCheckSeverity.ERROR,
        description=("Season SOW export is fresh; projects without a SOW remain valid."
                     if passed else "SOW export freshness unavailable or stale; empty exports lack fetch provenance."),
        metadata={"as_of": as_of.isoformat(), "season": f"{season_type}-{season_year}",
                  "documents": len(docs), "projects_checked": len(peopleportal_projects.projects)},
    )


@asset_check(
    asset=sow_documents,
    blocking=False,
    description="Reconciles the T5.3 SOW fetch proof against rows written by this Dagster run; empty exports are valid.",
)
def sow_fetch_integrity(
    context: AssetCheckExecutionContext,
    sow_documents: list[SowDocumentRef],
    postgres: PostgresResource,
) -> AssetCheckResult:
    run_id = context.run.run_id
    with postgres.connect() as connection:
        proof = connection.execute(
            """SELECT season_type,season_year,row_counts FROM horizon_gt_features.source_fetch_runs
                 WHERE dagster_run_id=%s AND source_key='sows' AND status='complete'""", (run_id,)
        ).fetchone()
        if proof is None:
            return AssetCheckResult(passed=False, severity=AssetCheckSeverity.ERROR,
                description="SOW materialization has no completed same-run source proof.",
                metadata={"run_id": run_id, "missing_proof": 1, "rows": len(sow_documents)})
        season_type, season_year, row_counts = proof
        persisted = connection.execute(
            """SELECT count(*) FROM horizon_projects.sow_documents
                 WHERE sow_id=ANY(%s) AND season_type=%s AND season_year=%s""",
            ([row.sow_id for row in sow_documents], season_type, season_year),
        ).fetchone()[0]
        current = connection.execute(
            """SELECT count(*) FROM horizon_projects.sow_documents
                 WHERE season_type=%s AND season_year=%s AND is_current""", (season_type, season_year)
        ).fetchone()[0]
        wrong_roster = connection.execute(
            """SELECT count(*) FROM horizon_projects.sow_documents d
                 WHERE d.sow_id=ANY(%s) AND NOT EXISTS (
                   SELECT 1 FROM horizon_gt_features.projects p WHERE p.project_pk=d.project_pk
                     AND p.season_type=d.season_type AND p.season_year=d.season_year)""",
            ([row.sow_id for row in sow_documents],)
        ).fetchone()[0]
    expected = {"sow_documents": len(sow_documents)}
    passed = row_counts == expected and persisted == len(sow_documents) and wrong_roster == 0
    return AssetCheckResult(passed=passed, severity=AssetCheckSeverity.ERROR,
        description=("SOW proof and fetched rows reconcile; empty exports are valid." if passed
                     else "SOW proof, row count, or semester project association does not reconcile."),
        metadata={"run_id": run_id, "sow_documents": int(persisted), "proof_rows": row_counts.get("sow_documents", -1),
                  "current_documents": current, "missing_proof": 0, "wrong_roster_projects": wrong_roster,
                  "valid_empty_export": persisted == 0})


@asset_check(
    asset=sow_tasks,
    blocking=False,
    description="Reconciles selected current breakdowns, task rows, due dates and private assignee roster references.",
    additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"])},
)
def sow_task_integrity(
    context: AssetCheckExecutionContext,
    sow_tasks: dict[str, int],
    project_run: ProjectRun,
    postgres: PostgresResource,
) -> AssetCheckResult:
    del sow_tasks
    with postgres.connect() as connection:
        row = connection.execute(
            """SELECT count(DISTINCT d.sow_id),count(DISTINCT b.breakdown_id),count(t.task_id),
                      count(DISTINCT d.sow_id) FILTER (WHERE b.breakdown_id IS NULL),
                      count(t.task_id) FILTER (WHERE t.due_date IS NOT NULL AND
                        (t.due_date<p.window_start OR t.due_date>p.window_end)),
                      count(t.task_id) FILTER (WHERE t.task_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM unnest(t.assignee_pks) assigned(pk)
                         WHERE NOT EXISTS (SELECT 1 FROM horizon_gt_features.project_members pm
                           WHERE pm.project_pk=t.project_pk AND pm.authentik_user_pk=assigned.pk))),
                      count(t.task_id) FILTER (WHERE t.task_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM jsonb_array_elements(t.assignee_evidence) e
                         WHERE e->>'status' NOT IN ('resolved','unresolved','ambiguous'))),
                      count(t.task_id) FILTER (WHERE t.due_date IS NULL),
                      coalesce(sum(cardinality(t.assignee_pks)),0)
                 FROM horizon_projects.sow_documents d
                 JOIN horizon_gt_features.projects p USING (project_pk)
                 LEFT JOIN horizon_projects.sow_breakdowns b
                   ON b.sow_id=d.sow_id AND b.sha256=d.sha256 AND b.prompt_version=%s AND b.status='complete'
                 LEFT JOIN horizon_projects.sow_tasks t ON t.breakdown_id=b.breakdown_id
                WHERE d.season_type=%s AND d.season_year=%s AND d.is_current AND p.archived=FALSE""",
            (PROMPT_VERSION, project_run.season_type, project_run.season_year),
        ).fetchone()
        current_sows, selected_breakdowns, tasks, missing, bad_dates, bad_assignees, bad_evidence, null_dates, owners = row
    passed = not (bad_dates or bad_assignees or bad_evidence or selected_breakdowns + missing != current_sows)
    owners = int(owners)
    return AssetCheckResult(passed=passed, severity=AssetCheckSeverity.ERROR,
        description=("Current SOW breakdown and task rows reconcile; failed model calls remain explicit missing rows."
                     if passed else "Current SOW breakdowns, dates, task rows, or private assignee evidence failed integrity checks."),
        metadata={"run_id": context.run.run_id, "current_sows": current_sows, "selected_breakdowns": selected_breakdowns,
                  "tasks": tasks, "missing_breakdowns": missing, "null_due_dates": null_dates,
                  "resolved_assignees": owners, "invalid_due_dates": bad_dates,
                  "invalid_assignee_roster_refs": bad_assignees, "invalid_assignee_evidence": bad_evidence})


@asset_check(asset=sow_task_matches, blocking=True,
             description="Every SOW match references a selected task and a repository-scoped candidate PR.",
             additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"])})
def sow_matches_integrity(context: AssetCheckExecutionContext, sow_task_matches: dict,
                          project_run: ProjectRun, postgres: PostgresResource) -> AssetCheckResult:
    del sow_task_matches
    with postgres.connect() as connection:
        row = connection.execute("""SELECT count(*),
          count(*) FILTER (WHERE t.task_id IS NULL OR p.organization IS NULL OR pr.number IS NULL
            OR d.sow_id IS NULL OR pr.created_at>%s OR pr.created_at::date NOT BETWEEN project.window_start AND project.window_end
            OR project.project_pk IS NULL
            OR (r.source_runs->>(m.organization||'/'||m.repository)) IS NULL),
          count(*) FILTER (WHERE pr.number IS NOT NULL AND pr.created_at>%s)
          FROM horizon_projects.sow_task_matches m
          JOIN horizon_projects.project_runs r USING (run_id)
          LEFT JOIN horizon_projects.sow_tasks t ON t.task_id=m.task_id
          LEFT JOIN horizon_gt_features.project_repositories p ON p.project_pk=t.project_pk
            AND p.organization=m.organization AND p.repository=m.repository
          LEFT JOIN horizon_gt_features.gitea_pull_requests pr ON pr.organization=m.organization
            AND pr.repository=m.repository AND pr.number=m.pr_number
          LEFT JOIN horizon_projects.sow_breakdowns b ON b.breakdown_id=t.breakdown_id
          LEFT JOIN horizon_projects.sow_documents d ON d.sow_id=b.sow_id AND d.is_current
            AND d.uploaded_at<=r.as_of AND b.sha256=d.sha256 AND b.prompt_version=%s
          LEFT JOIN horizon_gt_features.projects project ON project.project_pk=t.project_pk
            AND project.season_type=r.season_type AND project.season_year=r.season_year AND NOT project.archived
          WHERE m.run_id=%s""", (project_run.as_of, project_run.as_of, PROMPT_VERSION,
                                     project_run.run_id)).fetchone()
        count, invalid, future = map(int, row)
        invalid_owners = connection.execute("""SELECT count(*) FROM horizon_projects.sow_task_matches m
          JOIN horizon_projects.sow_tasks t USING (task_id)
          JOIN horizon_projects.project_runs r USING (run_id)
          JOIN horizon_gt_features.projects p ON p.project_pk=t.project_pk
          JOIN horizon_gt_features.project_repositories pr ON pr.project_pk=t.project_pk
            AND pr.organization=m.organization AND pr.repository=m.repository
          WHERE m.run_id=%s AND (p.season_type<>r.season_type OR p.season_year<>r.season_year)""",
          (project_run.run_id,)).fetchone()[0]
    passed = invalid == 0 and future == 0 and int(invalid_owners) == 0
    return AssetCheckResult(passed=passed, severity=AssetCheckSeverity.ERROR,
        description="SOW matches remain within selected project and source PR scope." if passed else
                     "SOW matching contains an invalid task, repository, season or future PR reference.",
        metadata={"run_id": project_run.run_id, "matches": count, "invalid_references": invalid,
                  "future_prs": future, "wrong_season": int(invalid_owners)})


@asset_check(asset=sow_task_status, blocking=True,
             description="One deterministic status per selected SOW task with valid owners and evidence state.",
             additional_ins={"project_run": AssetIn(["horizon_projects", "project_run"]),
                             "sow_task_matches": AssetIn(["horizon_projects", "sow_task_matches"])})
def sow_status_integrity(context: AssetCheckExecutionContext, sow_task_status: dict,
                         project_run: ProjectRun, sow_task_matches: dict,
                         postgres: PostgresResource) -> AssetCheckResult:
    del sow_task_status, sow_task_matches
    with postgres.connect() as connection:
        row = connection.execute("""WITH selected AS (
          SELECT t.task_id,t.project_pk,t.due_date FROM horizon_projects.sow_tasks t
          JOIN horizon_projects.sow_breakdowns b USING (breakdown_id)
          JOIN horizon_projects.sow_documents d USING (sow_id)
          WHERE d.is_current AND d.uploaded_at<=%s AND d.season_type=%s AND d.season_year=%s
            AND b.sha256=d.sha256 AND b.prompt_version=%s AND b.status='complete'),
          stats AS (SELECT count(*) AS expected FROM selected),
          bad AS (SELECT count(*) FILTER (WHERE x.task_id IS NOT NULL AND (s.as_of<>%s OR
               (s.completion='done' AND (s.completion_value<>1 OR s.timeline_status<>'done')) OR
               (s.completion='partial' AND (s.completion_value<>0.5 OR s.timeline_status NOT IN ('in_progress','overdue'))) OR
               (s.completion='not_done' AND s.completion_value<>0) OR
               s.evidence_state<>CASE WHEN EXISTS (SELECT 1 FROM horizon_projects.sow_task_matches m
                    WHERE m.run_id=s.run_id AND m.task_id=s.task_id AND m.confidence='high') THEN 'supported'
                  WHEN EXISTS (SELECT 1 FROM horizon_projects.sow_task_matches m
                    WHERE m.run_id=s.run_id AND m.task_id=s.task_id) THEN 'uncertain' ELSE 'none' END OR
               s.timeline_status<>CASE WHEN s.completion='done' THEN 'done'
                 WHEN x.due_date<(s.as_of AT TIME ZONE 'America/New_York')::date THEN 'overdue'
                 WHEN s.completion='partial' OR EXISTS (SELECT 1 FROM horizon_projects.sow_task_matches m
                    JOIN horizon_gt_features.gitea_pull_requests pr ON pr.organization=m.organization
                      AND pr.repository=m.repository AND pr.number=m.pr_number
                    WHERE m.run_id=s.run_id AND m.task_id=s.task_id AND pr.created_at<=s.as_of
                      AND (pr.state='open' OR (pr.closed_at>s.as_of AND NOT (pr.merged AND pr.merged_at<=s.as_of))))
                 THEN 'in_progress' ELSE 'not_started' END OR
               s.completed_at IS DISTINCT FROM (SELECT max(pr.merged_at)
                 FROM horizon_projects.sow_task_matches m JOIN horizon_gt_features.gitea_pull_requests pr
                   ON pr.organization=m.organization AND pr.repository=m.repository AND pr.number=m.pr_number
                 WHERE m.run_id=s.run_id AND m.task_id=s.task_id AND s.completion='done'
                   AND m.confidence IN ('high','medium') AND pr.merged AND pr.merged_at<=s.as_of) OR
               EXISTS (SELECT 1 FROM unnest(s.owner_pks) o(pk) WHERE NOT EXISTS (
                  SELECT 1 FROM horizon_gt_features.project_members pm WHERE pm.project_pk=x.project_pk
                    AND pm.authentik_user_pk=o.pk)))) AS invalid,
             count(*) FILTER (WHERE x.task_id IS NOT NULL) AS actual,
             count(*) FILTER (WHERE x.task_id IS NULL) AS extra
          FROM horizon_projects.sow_task_status s LEFT JOIN selected x USING (task_id) WHERE s.run_id=%s)
          SELECT stats.expected,bad.actual,bad.invalid,bad.extra FROM stats CROSS JOIN bad""",
            (project_run.as_of, project_run.season_type, project_run.season_year,
             PROMPT_VERSION, project_run.as_of, project_run.run_id)).fetchone()
        expected, actual, invalid, extra = map(int, row)
    passed = expected == actual and invalid == 0 and extra == 0
    return AssetCheckResult(passed=passed, severity=AssetCheckSeverity.ERROR,
        description="SOW status rows reconcile to selected tasks and canonical project owners." if passed else
                     "SOW statuses are missing, inconsistent, or reference an invalid owner.",
        metadata={"run_id": project_run.run_id, "selected_tasks": expected, "status_rows": actual,
                  "invalid_rows": invalid, "extra_rows": extra})
