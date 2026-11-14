"""Default-branch history parsing, exact shared identity resolution and storage."""

from dataclasses import dataclass
from datetime import datetime

from dagster import AssetExecutionContext, AssetIn, MetadataValue, asset

from ..commit_log_parser import GitCommit, GitCommitCoauthor, parse_commit_log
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


@asset(key_prefix=["horizon_gt_features"], group_name="03_parse", kinds={"git"},
       owners=["yash.ponnaganti@gmail.com"], tags={"spec": "T2.6"},
       description="Parses the captured default-branch Git log and resolves every author through the shared roster identity clusters.",
       metadata={"schema":"horizon_gt_features", "spec":"T2.6", "grain":"one row per default-branch commit", "null_semantics":"unmatched or ambiguous author identity remains NULL"})
def git_commit_history(context: AssetExecutionContext, blame_capture: BlameCapture,
                       identity_clusters: list[IdentityCluster]) -> list[ResolvedCommit]:
    commits = parse_commit_log(blame_capture.commit_log_path.read_text(encoding="utf-8"))
    if blame_capture.commit_log_records != len(commits):
        raise ValueError(f"commit log record accounting mismatch: {blame_capture.commit_log_records} records, {len(commits)} parsed")
    resolved = []
    malformed = sum(c.malformed_trailers for c in commits)
    coauthor_count = 0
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
        "null_semantics": MetadataValue.text("ambiguous and unmatched identities remain NULL")})
    return resolved


@asset(ins={"git_commit_history": AssetIn(key=["horizon_gt_features", "git_commit_history"])}, key_prefix=["horizon_gt_features"], group_name="07_database", kinds={"postgres"},
       owners=["yash.ponnaganti@gmail.com"], tags={"spec":"T2.6"},
       description="Atomically upserts latest default-branch commits and replaces co-author rows for the repository.",
       metadata={"schema":"horizon_gt_features", "spec":"T2.6", "grain":"latest state per organization, repository, commit", "run_column":"last_seen_run_id", "null_semantics":"unresolved authors and co-authors retain NULL Authentik PKs"})
def persist_git_commit_history(context: AssetExecutionContext, feature_store_schema: str,
        pipeline_run_started: str, gitea_repository: Repository,
        git_commit_history: list[ResolvedCommit], postgres: PostgresResource) -> int:
    if feature_store_schema != "horizon_gt_features":
        raise ValueError("feature store schema must be applied before commit history persistence")
    if pipeline_run_started != context.run.run_id:
        raise ValueError("history run ID does not match Dagster run")
    persisted = postgres.write_git_commit_history(pipeline_run_started, gitea_repository.org,
                                                   gitea_repository.name, git_commit_history)
    with postgres.connect() as connection:
        coauthor_rows = connection.execute("""SELECT count(*) FROM horizon_gt_features.git_commit_coauthors c
            JOIN horizon_gt_features.git_commits g USING (organization,repository,commit_sha)
            WHERE g.last_seen_run_id=%s""", (pipeline_run_started,)).fetchone()[0]
        inactive_rows = connection.execute("""SELECT count(*) FROM horizon_gt_features.git_commits
            WHERE organization=%s AND repository=%s AND NOT on_default_branch""",
            (gitea_repository.org, gitea_repository.name)).fetchone()[0]
    context.add_output_metadata({"run_id": MetadataValue.text(pipeline_run_started),
        "persisted_rows": MetadataValue.int(persisted), "git_commits": MetadataValue.int(persisted),
        "git_commit_coauthors": MetadataValue.int(coauthor_rows),
        "last_seen_run_id": MetadataValue.text(pipeline_run_started),
        "inactive_historical_commits": MetadataValue.int(inactive_rows),
        "null_semantics": MetadataValue.text("unmatched and ambiguous identities remain NULL")})
    return persisted

from dagster import AssetCheckExecutionContext, AssetCheckResult, AssetCheckSeverity, asset_check
from ..blame_parser import BlameRecord
from ..blame_summary import summarize_blame


@asset_check(asset=git_commit_history, name="commit_log_parses_completely", blocking=True,
             additional_ins={"blame_capture": AssetIn(key="blame_capture")},
             description="Every captured record separator yields exactly one parsed Git commit.")
def commit_log_parses_completely(blame_capture: BlameCapture,
                                 git_commit_history: list[ResolvedCommit]) -> AssetCheckResult:
    passed = blame_capture.commit_log_records == len(git_commit_history)
    return AssetCheckResult(passed=passed, metadata={
        "capture_records": blame_capture.commit_log_records,
        "parsed_commits": len(git_commit_history),
    })


@asset_check(asset=git_commit_history, name="blame_summary_commits_in_history",
             additional_ins={"blame_capture": AssetIn(key="blame_capture"),
                             "blame_records": AssetIn(key="blame_records"),
                             "identity_clusters": AssetIn(key="identity_clusters")},
             description="Warns when non-boundary blame summaries are absent from captured commit history; merge commits may be omitted.")
def blame_summary_commits_in_history(blame_capture: BlameCapture,
        git_commit_history: list[ResolvedCommit], blame_records: list[BlameRecord],
        identity_clusters: list[IdentityCluster]) -> AssetCheckResult:
    history = {row.commit.commit_sha for row in git_commit_history}
    summaries = summarize_blame(blame_records, identity_clusters)
    missing = sorted({row.commit_sha for row in summaries
                      if not row.reaches_history_boundary and row.commit_sha not in history})
    return AssetCheckResult(passed=not missing, severity=AssetCheckSeverity.WARN,
        metadata={"missing_non_boundary_shas": missing,
                  "explanation": "Merge commits can legitimately be absent from --no-merges history."})
