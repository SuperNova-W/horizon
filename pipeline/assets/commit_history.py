"""Default-branch history parsing, exact shared identity resolution and storage."""

from dataclasses import dataclass
from datetime import datetime

from dagster import AssetExecutionContext, AssetIn, MetadataValue, asset

from ..commit_log_parser import GitCommit, GitCommitCoauthor, parse_commit_log, require_complete_commit_history
from ..identity import IdentityCluster
from ..resources import Repository
from ..storage import PostgresResource
from .capture import BlameCapture


@dataclass(frozen=True)
class ResolvedCoauthor:
    name: str
    email: str
    authentik_user_pk: str | None
    identity_resolution: str


@dataclass(frozen=True)
class ResolvedCommit:
    commit: GitCommit
    authentik_user_pk: str | None
    identity_resolution: str
    coauthors: tuple[ResolvedCoauthor, ...]


def _resolve(raw_name: str, email: str, identities: list[IdentityCluster]):
    row = next((item for item in identities if (item.author_name, item.author_email) == (raw_name, email)), None)
    if row is None:
        raise ValueError(f"shared identity resolver omitted Git history identity {raw_name!r} <{email}>")
    return row.authentik_user_pk, row.match_method


@asset(group_name="03_parse", kinds={"git"},
       owners=["yash.ponnaganti@gmail.com"], tags={"spec": "T2.6"},
       description="T2.6: parses the captured default-branch Git log and resolves every author through the shared roster identity clusters.",
       metadata={"schema":"horizon_gt_features", "spec":"T2.6", "grain":"one row per default-branch commit", "null_semantics":"unmatched or ambiguous author identity remains NULL"})
def git_commit_history(context: AssetExecutionContext, blame_capture: BlameCapture,
                       identity_clusters: list[IdentityCluster]) -> list[ResolvedCommit]:
    context.add_output_metadata({"dagster_run_id": context.run.run_id})
    raw_log = blame_capture.commit_log_path.read_text(encoding="utf-8")
    commits = parse_commit_log(raw_log)
    require_complete_commit_history(raw_log, commits, blame_capture.files_captured)
    resolved = []
    malformed = sum(c.malformed_trailers for c in commits)
    coauthor_count = 0
    duplicate_coauthor_count = sum(c.duplicate_coauthors for c in commits)
    for commit in commits:
        pk, method = _resolve(commit.author_name, commit.author_email, identity_clusters)
        coauthors = []
        for coauthor in commit.coauthors:
            cpk, cmethod = _resolve(coauthor.name, coauthor.email, identity_clusters)
            coauthors.append(ResolvedCoauthor(coauthor.name, coauthor.email, cpk, cmethod))
        coauthor_count += len(coauthors)
        resolved.append(ResolvedCommit(commit, pk, method, tuple(coauthors)))
    context.add_output_metadata({"run_id": MetadataValue.text(context.run.run_id),
        "parsed_records": MetadataValue.int(len(commits)), "capture_records": MetadataValue.int(blame_capture.commit_log_records),
        "unresolved_authors": MetadataValue.int(sum(r.authentik_user_pk is None for r in resolved)),
        "unresolved_coauthors": MetadataValue.int(sum(c.authentik_user_pk is None for r in resolved for c in r.coauthors)),
        "coauthor_rows": MetadataValue.int(coauthor_count), "malformed_trailers": MetadataValue.int(malformed),
        "duplicate_coauthor_trailers": MetadataValue.int(duplicate_coauthor_count),
        "null_semantics": MetadataValue.text("ambiguous and unmatched identities remain NULL")})
    return resolved


@asset(group_name="07_database", kinds={"postgres"},
       owners=["yash.ponnaganti@gmail.com"], tags={"spec":"T2.6"},
       description="T2.6: atomically upserts latest default-branch commits and replaces co-author rows for the repository.",
       metadata={"schema":"horizon_gt_features", "spec":"T2.6", "grain":"latest state per organization, repository, commit", "run_column":"last_seen_run_id", "null_semantics":"unresolved authors and co-authors retain NULL Authentik PKs"})
def persist_git_commit_history(context: AssetExecutionContext, feature_store_schema: str,
        pipeline_run_started: str, gitea_repository: Repository,
        git_commit_history: list[ResolvedCommit], blame_capture: BlameCapture,
        postgres: PostgresResource) -> dict[str, int]:
    context.add_output_metadata({"dagster_run_id": context.run.run_id})
    if feature_store_schema != "horizon_gt_features":
        raise ValueError("feature store schema must be applied before commit history persistence")
    if pipeline_run_started != context.run.run_id:
        raise ValueError("history run ID does not match Dagster run")
    expected = postgres.write_git_commit_history(pipeline_run_started, gitea_repository.org,
                                                   gitea_repository.name, git_commit_history)
    postgres.write_repository_documents(pipeline_run_started, gitea_repository.org, gitea_repository.name,
                                        blame_capture.documents)
    with postgres.connect() as connection:
        commit_rows = connection.execute("SELECT count(*) FROM horizon_gt_features.git_commits WHERE last_seen_run_id=%s", (pipeline_run_started,)).fetchone()[0]
        coauthor_rows = connection.execute("""SELECT count(*) FROM horizon_gt_features.git_commit_coauthors c
            JOIN horizon_gt_features.git_commits g USING (organization,repository,commit_sha)
            WHERE g.last_seen_run_id=%s""", (pipeline_run_started,)).fetchone()[0]
        inactive_rows = connection.execute("""SELECT count(*) FROM horizon_gt_features.git_commits
            WHERE organization=%s AND repository=%s AND NOT on_default_branch""",
            (gitea_repository.org, gitea_repository.name)).fetchone()[0]
    if expected["git_commits"] != commit_rows or expected["git_commit_coauthors"] != coauthor_rows:
        raise RuntimeError("persisted commit/co-author rows do not match the resolved history input")
    unresolved_authors = sum(row.authentik_user_pk is None for row in git_commit_history)
    unresolved_coauthors = sum(author.authentik_user_pk is None for row in git_commit_history for author in row.coauthors)
    context.add_output_metadata({"run_id": MetadataValue.text(pipeline_run_started),
        "persisted_rows": MetadataValue.int(expected["git_commits"]),
        "git_commits": MetadataValue.int(expected["git_commits"]),
        "documents": MetadataValue.int(len(blame_capture.documents)),
        "git_commit_coauthors": MetadataValue.int(expected["git_commit_coauthors"]),
        "unresolved_authors": MetadataValue.int(unresolved_authors),
        "unresolved_coauthors": MetadataValue.int(unresolved_coauthors),
        "last_seen_run_id": MetadataValue.text(pipeline_run_started),
        "inactive_historical_commits": MetadataValue.int(inactive_rows),
        "null_semantics": MetadataValue.text("unmatched and ambiguous identities remain NULL")})
    return expected

from dagster import AssetCheckExecutionContext, AssetCheckResult, AssetCheckSeverity, asset_check


@asset_check(asset=git_commit_history, name="commit_log_parses_completely", blocking=True,
             additional_ins={"blame_capture": AssetIn(key="blame_capture")},
             description="T2.6: every captured record separator yields exactly one parsed Git commit.")
def commit_log_parses_completely(blame_capture: BlameCapture,
                                 git_commit_history: list[ResolvedCommit]) -> AssetCheckResult:
    passed = blame_capture.commit_log_records == len(git_commit_history)
    return AssetCheckResult(passed=passed, metadata={
        "capture_records": blame_capture.commit_log_records,
        "parsed_commits": len(git_commit_history),
    })


@asset_check(asset=git_commit_history, name="blame_summary_commits_in_history",
             additional_ins={
                 "persist_git_commit_history": AssetIn(key=["horizon_gt_features", "persist_git_commit_history"]),
                 "persist_blame_commit_summary": AssetIn(key=["horizon_gt_features", "persist_blame_commit_summary"]),
             },
             description="Warns when a persisted non-boundary blame summary has no matching persisted commit; merge commits may be omitted.")
def blame_summary_commits_in_history(context: AssetCheckExecutionContext,
        persist_git_commit_history: dict[str, int], persist_blame_commit_summary: int,
        postgres: PostgresResource) -> AssetCheckResult:
    with postgres.connect() as connection:
        missing = [row[0] for row in connection.execute("""SELECT DISTINCT s.commit_sha
            FROM horizon_gt_features.blame_commit_summary s
            LEFT JOIN horizon_gt_features.git_commits g
              ON g.organization=s.organization AND g.repository=s.repository
             AND g.commit_sha=s.commit_sha AND g.last_seen_run_id=s.run_id
            WHERE s.run_id=%s AND NOT s.reaches_history_boundary AND g.commit_sha IS NULL
            ORDER BY s.commit_sha""", (context.run.run_id,)).fetchall()]
    return AssetCheckResult(passed=not missing, severity=AssetCheckSeverity.WARN,
        metadata={"missing_commits": len(missing), "missing_non_boundary_shas": missing,
                  "explanation": "Merge commits can legitimately be absent from --no-merges history."})
