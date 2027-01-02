"""T7.3 presentation metadata for the one real Horizon asset graph.

Key replacement uses Dagster's dependency-aware API and retains compute node
names, so existing repository run configuration remains valid.
"""

from dagster import AssetKey

OWNER = "yash.ponnaganti@gmail.com"
SCHEMA = "horizon_gt_features"
HORIZON_SCHEMAS = frozenset({SCHEMA, "horizon_projects", "horizon_ranking", "horizon_api"})

# name: (ordered stage, owning specification, plain-English purpose)
LAYOUT = {
    "feature_store_schema": ("00_prepare_database", "T7.2", "Prepare additive private feature tables and public read-model permissions before writes."),
    "peopleportal_projects": ("01_collect_club_data", "T1.1", "Fetch the semester project roster from People Portal for shared downstream sources."),
    "project_repositories": ("01_collect_club_data", "T1.1", "Discover each project's repositories so weekly processing covers the complete manifest."),
    "gitea_pull_requests": ("01_collect_club_data", "T1.1", "Fetch every project pull request, review and review request with pagination evidence."),
    "persist_project_sources": ("01_collect_club_data", "T1.1", "Commit the six current project source tables and their complete fetch manifest atomically."),
    "gitea_repository": ("02_read_repository", "T2.1", "Fetch clone location and default-branch metadata for the selected repository."),
    "authentik_users": ("02_read_repository", "T1.2", "Fetch the canonical roster used by the shared identity resolver."),
    "gitea_pull_request_reviews": ("02_read_repository", "T2.3", "Fetch repository review activity for deterministic collaboration counts."),
    "gitea_pull_request_commits": ("02_read_repository", "T2.4", "Fetch PR-linked commits so squash merges retain contribution evidence."),
    "gitea_pushed_commits": ("02_read_repository", "T1.3", "Fetch who pushed each commit first, so commits made with a personal email find their author."),
    "blame_capture": ("02_read_repository", "T2.1", "Clone the selected repository and capture tracked files, blame output and default-branch history."),
    "blame_records": ("02_read_repository", "T2.1", "Parse captured blame into auditable surviving-line records."),
    "git_commit_history": ("03_link_authors", "T2.6", "Parse default-branch commits and resolve authors through the shared roster."),
    "pipeline_run_started": ("02_read_repository", "T2.1", "Open an incomplete repository manifest that remains unavailable until every required write succeeds."),
    "identity_clusters": ("03_link_authors", "T1.2", "Resolve Git author identities using the shared resolver and preserve ambiguous or unmatched evidence."),
    "persist_authentik_roster_snapshot": ("03_link_authors", "T1.2", "Persist the canonical roster snapshot used by this repository run."),
    "persist_git_identity_mapping": ("03_link_authors", "T1.2", "Persist resolved and unresolved Git identity evidence for transparent attribution."),
    "persist_blame_records": ("03_link_authors", "T2.1", "Persist this run's captured surviving-line records for deterministic ownership analysis."),
    "persist_blame_commit_summary": ("03_link_authors", "T2.5", "Retain compact per-file and per-commit summaries before line-level retention."),
    "persist_git_commit_history": ("03_link_authors", "T2.6", "Persist default-branch history and replace co-author evidence without duplicating credits."),
    "file_ownership": ("04_code_ownership", "T2.2", "Calculate raw surviving-line ownership per file from parsed blame evidence."),
    "member_repository_ownership": ("04_code_ownership", "T2.2", "Aggregate raw ownership across files within the selected repository."),
    "member_ownership": ("04_code_ownership", "T2.2", "Combine raw member ownership evidence for downstream deterministic features."),
    "eligible_file_ownership": ("04_code_ownership", "T2.2", "Calculate eligible file ownership using resolved identities and explicit unresolved cases."),
    "engineering_contribution": ("04_code_ownership", "T2.2", "Calculate eligible engineering contribution while preserving real zeros and missing identity evidence."),
    "persist_file_ownership": ("04_code_ownership", "T2.2", "Persist raw per-file ownership for this complete repository snapshot."),
    "persist_member_repository_ownership": ("04_code_ownership", "T2.2", "Persist member ownership totals within this repository run."),
    "persist_member_ownership": ("04_code_ownership", "T2.2", "Persist the run's member ownership evidence for downstream consumers."),
    "persist_eligible_file_ownership": ("04_code_ownership", "T2.2", "Persist eligible file ownership with unresolved identity evidence visible."),
    "persist_engineering_contribution": ("04_code_ownership", "T2.2", "Persist deterministic engineering contribution without inventing missing delivery data."),
    "member_pr_review_counts": ("05_reviews_and_commits", "T2.3", "Count repository reviews by resolved member using the shared roster."),
    "pr_linked_commit_messages": ("05_reviews_and_commits", "T2.4", "Build PR-linked commit evidence for future SOW matching without computing project status."),
    "persist_member_pr_review_counts": ("05_reviews_and_commits", "T2.3", "Persist resolved review counts for this repository run."),
    "persist_pr_linked_commit_messages": ("05_reviews_and_commits", "T2.4", "Persist run-scoped PR commit evidence without overwriting earlier complete runs."),
    "pipeline_run_completed": ("06_finish_repository", "T2.6", "Mark the repository manifest complete only after every required feature and history write succeeds."),
    "prune_blame_lines": ("06_finish_repository", "T2.5", "Apply configured line retention only after complete summaries and manifests exist."),
}


MICHAEL = "team:MichaelHiddenMB"

# Track 4 assets written without a schema prefix (Michael's T4.1-T4.4 and the
# T4.5/T4.6 stack built on them). The layout gives them the same keys, stages,
# owners and ordering dependencies the integrated graph expects, so their source
# files stay as their authors wrote them.
# name: (schema, ordered stage, owning specification, extra upstream keys)
TEAM_LAYOUT = {
    "ranking_run": ("horizon_ranking", "10_rank_members", "T4.1", [
        AssetKey([SCHEMA, "persist_project_sources"]),
        AssetKey([SCHEMA, "pipeline_run_completed"]),
        # ranking_run reads the projects publication pointer (T4.4 delivery); in a
        # combined run the same cycle's project publication must land first.
        AssetKey(["horizon_projects", "publish_projects"]),
    ]),
    "ranked_members": ("horizon_ranking", "10_rank_members", "T4.1", []),
    "code_and_tenure_metrics": ("horizon_ranking", "10_rank_members", "T4.2", [
        AssetKey([SCHEMA, "persist_engineering_contribution"]),
        AssetKey([SCHEMA, "persist_blame_commit_summary"]),
        AssetKey([SCHEMA, "persist_git_commit_history"]),
    ]),
    "review_and_rating_metrics": ("horizon_ranking", "10_rank_members", "T4.3", [
        AssetKey([SCHEMA, "persist_survey_responses"]),
        AssetKey([SCHEMA, "persist_project_sources"]),
        AssetKey([SCHEMA, "persist_pr_linked_commit_messages"]),
        AssetKey([SCHEMA, "persist_authentik_roster_snapshot"]),
    ]),
    "delivery_metrics": ("horizon_ranking", "10_rank_members", "T4.4", [
        AssetKey(["horizon_projects", "sow_task_status"]),
    ]),
    "member_scores": ("horizon_ranking", "10_rank_members", "T4.5", []),
    "member_explanations": ("horizon_ranking", "10_rank_members", "T4.6", []),
    "publish_ranking": ("horizon_api", "11_publish_ranking", "T4.5", [AssetKey(["horizon_ranking", "member_scores"])]),
}


def key_replacements(assets):
    """Prefix legacy source keys while preserving explicitly declared domains."""
    replacements = {}
    for asset in assets:
        for key in asset.keys:
            if len(key.path) > 1 and key.path[0] in HORIZON_SCHEMAS:
                replacements[key] = key
            elif len(key.path) == 1 and key.path[0] in LAYOUT:
                replacements[key] = AssetKey([SCHEMA, key.path[0]])
            elif len(key.path) == 1 and key.path[0] in TEAM_LAYOUT:
                replacements[key] = AssetKey([TEAM_LAYOUT[key.path[0]][0], key.path[0]])
            else:
                raise ValueError(f"New Horizon asset needs an explicit supported schema prefix: {key}")
    return replacements


def normalize_assets(assets):
    """Retain real computation and dependencies while providing consistent UI labels."""
    replacements = key_replacements(assets)
    normalized = []
    for asset in assets:
        renamed = asset.with_attributes(asset_key_replacements=replacements)

        def describe(spec):
            name = spec.key.path[-1]
            schema = spec.key.path[0]
            if name in TEAM_LAYOUT and schema == TEAM_LAYOUT[name][0]:
                _, group, feature, extra_deps = TEAM_LAYOUT[name]
                description = spec.description or ""
                if not description.startswith(feature + ": "):
                    description = f"{feature}: {description}"
                known = {dep.asset_key for dep in spec.deps}
                return spec.replace_attributes(
                    group_name=group,
                    description=description,
                    owners=[MICHAEL],
                    kinds=set(spec.kinds) | {"python"} | ({"gemini"} if name == "member_explanations" else set()),
                    tags={**spec.tags, "spec": feature},
                    deps=[*spec.deps, *(key for key in extra_deps if key not in known)],
                    metadata={**spec.metadata, "schema": schema, "stage": group,
                              "track_owner": MICHAEL},
                )
            if schema != SCHEMA or name not in LAYOUT:
                feature = spec.tags.get("spec", "")
                group = spec.group_name
                if (not feature.startswith("T") or not spec.description
                        or not spec.owners or not spec.kinds
                        or len(group) < 4 or not group[:2].isdigit() or group[2] != "_"):
                    raise ValueError(
                        f"New Horizon asset needs spec, description, owners, kinds and an ordered group: {spec.key}"
                    )
                description = spec.description
                if not description.startswith(feature + ": "):
                    description = f"{feature}: {description}"
                return spec.replace_attributes(
                    description=description,
                    kinds=set(spec.kinds) | {"python"},
                    metadata={**spec.metadata, "schema": schema, "stage": group},
                )
            group, feature, purpose = LAYOUT[name]
            kinds = set(spec.kinds) | {"python"}
            if name.startswith("persist_") or name in {"feature_store_schema", "pipeline_run_started", "pipeline_run_completed", "prune_blame_lines"}:
                kinds.add("postgres")
            return spec.replace_attributes(
                group_name=group,
                description=f"{feature}: {purpose}",
                owners=[OWNER],
                kinds=kinds,
                tags={**spec.tags, "spec": feature},
                metadata={**spec.metadata, "schema": SCHEMA, "stage": group},
            )

        normalized.append(renamed.map_asset_specs(describe))
    return normalized


def normalize_checks(checks, original_assets):
    """Keep every existing check attached to the same renamed real asset."""
    replacements = key_replacements(original_assets)
    return [check.with_attributes(asset_key_replacements=replacements) for check in checks]
