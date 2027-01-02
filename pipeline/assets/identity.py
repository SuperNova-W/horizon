"""Identity mapping from Git authors to canonical Authentik member IDs."""

# Keep annotations evaluated at decoration time; Dagster uses them to resolve
# asset inputs and resources.
import json
from dataclasses import asdict

from dagster import AssetExecutionContext, MetadataValue, TableRecord, asset

from ..blame_parser import BlameRecord
from ..commit_log_parser import GitCommit, parse_commit_log
from .capture import BlameCapture
from ..identity import IdentityCluster, resolve_git_identities
from ..metadata import table_schema_from
from ..resources import AuthentikRoster, PullRequestCommit, PushedCommit


IDENTITY_CLUSTER_SCHEMA = table_schema_from(
    IdentityCluster,
    {
        "author_name": ("string", "Raw Git author name, retained for traceability."),
        "author_email": ("string", "Raw Git author email; compared without regard to case."),
        "authentik_user_pk": ("string?", "The member who wrote the commits; null when nothing links them."),
        "match_method": ("string", "directory_email (linked), ambiguous_email, or unmatched."),
        "candidate_count": ("int", "Number of members found."),
        "evidence_sources": (
            "string",
            "JSON-encoded Git source surfaces containing this identity.",
        ),
        "blame_line_count": ("int", "Blamed lines carrying this Git author identity."),
        "pull_request_commit_count": ("int", "PR-linked commits carrying this identity."),
        "git_commit_count": ("int", "Default-branch commits carrying this identity."),
        "source_name": ("string", "Which fact linked the author: club email, push records or PR authorship."),
        "source_retrieved_at": ("datetime", "UTC time of the roster snapshot used."),
    },
)


@asset(
    group_name="04_identity",
    kinds={"python"},
    description=(
        "T1.3: links each Git author to a member by club email, then by the Gitea account that pushed the "
        "commits, then by who opened their pull requests. Authors nothing links stay visible with a null PK."
    ),
    metadata={
        "dagster/column_schema": IDENTITY_CLUSTER_SCHEMA,
        "grain": "one row per run and distinct Git author name/email pair",
        "source": "blame_records + gitea_pushed_commits + gitea_pull_request_commits + authentik_users",
        "automatic_match": "club email; else Gitea push records; else one rostered PR author",
    },
)
def identity_clusters(
    context: AssetExecutionContext,
    blame_records: list[BlameRecord],
    authentik_users: AuthentikRoster,
    gitea_pull_request_commits: list[PullRequestCommit],
    gitea_pushed_commits: list[PushedCommit],
    blame_capture: BlameCapture,
) -> list[IdentityCluster]:
    context.add_output_metadata({"dagster_run_id": context.run.run_id})
    commit_history = parse_commit_log(blame_capture.commit_log_path.read_text(encoding="utf-8"))
    rows = resolve_git_identities(
        blame_records,
        authentik_users,
        gitea_pull_request_commits,
        commit_history,
        gitea_pushed_commits,
    )

    resolved = sum(row.authentik_user_pk is not None for row in rows)
    ambiguous = sum(row.match_method == "ambiguous_email" for row in rows)
    unmatched = sum(row.match_method == "unmatched" for row in rows)
    context.add_output_metadata(
        {
            "rows": MetadataValue.int(len(rows)),
            "resolved": MetadataValue.int(resolved),
            "ambiguous": MetadataValue.int(ambiguous),
            "unmatched": MetadataValue.int(unmatched),
            "blame_identities": MetadataValue.int(
                sum(row.blame_line_count > 0 for row in rows)
            ),
            "pr_commit_identities": MetadataValue.int(
                sum(row.pull_request_commit_count > 0 for row in rows)
            ),
            "git_log_identities": MetadataValue.int(sum(row.git_commit_count > 0 for row in rows)),
            "roster_users": MetadataValue.int(len(authentik_users.users)),
            "roster_retrieved_at": MetadataValue.text(
                authentik_users.retrieved_at.isoformat()
            ),
            "sample": MetadataValue.table(
                records=[
                    TableRecord(
                        {
                            **asdict(row),
                            "evidence_sources": json.dumps(row.evidence_sources),
                            "source_retrieved_at": row.source_retrieved_at.isoformat(),
                        }
                    )
                    for row in rows[:10]
                ],
                schema=IDENTITY_CLUSTER_SCHEMA,
            ),
        }
    )
    return rows
