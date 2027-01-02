"""Project roster and Gitea pull request sources (T1.1).

Four assets form one contract: peopleportal_projects -> project_repositories ->
gitea_pull_requests -> persist_project_sources. They are season-wide (every
project of the semester), unlike the per-repository blame assets.
"""

# No `from __future__ import annotations`: Dagster resolves asset annotations
# at decoration time.
from collections.abc import Iterator, Sequence
from dataclasses import replace
from datetime import datetime, timezone
from typing import Optional

from dagster import (
    AssetExecutionContext,
    Config,
    Failure,
    MetadataValue,
    RunRequest,
    asset,
)

from ..config import get_pipeline_settings
from ..monitoring import SOURCE_RETRY_POLICY
from ..identity import resolve_gitea_login
from ..project_settings import leave_out, load_project_settings
from ..project_sources import (
    ProjectRepositoryRow,
    ProjectSources,
    PullRequestSources,
    load_repository_overrides,
)
from ..repository_discovery import OutsideCandidate, decide, roster_logins
from ..resources import GiteaClient, PeoplePortalClient
from ..storage import PostgresResource


class ProjectSourcesConfig(Config):
    """Semester to ingest; defaults to HORIZON_SEASON_TYPE / HORIZON_SEASON_YEAR."""

    season_type: Optional[str] = None
    season_year: Optional[int] = None


def _season(config: ProjectSourcesConfig) -> tuple[str, int]:
    settings = get_pipeline_settings()
    season_type = (config.season_type or settings.season_type or "").strip().upper()
    season_year = config.season_year or settings.season_year
    if season_type not in ("FALL", "SPRING") or not season_year:
        raise Failure(
            description=(
                "Set the semester: season_type FALL or SPRING and season_year, in the "
                "run config or as HORIZON_SEASON_TYPE / HORIZON_SEASON_YEAR."
            )
        )
    return season_type, int(season_year)


@asset(
    retry_policy=SOURCE_RETRY_POLICY,
    group_name="01_sources",
    kinds={"peopleportal", "python"},
    owners=["yash.ponnaganti@gmail.com"],
    tags={"spec": "T1.1"},
    description=(
        "T1.1: every semester project and its members with roles from People "
        "Portal's T3.1 API; malformed projects or members fail the source run. Projects switched "
        "off in pipeline/project_settings.yaml are stored as archived, which every later stage skips."
    ),
    metadata={"endpoint": "GET /api/horizon/projects", "tables": "projects, project_members"},
)
def peopleportal_projects(
    context: AssetExecutionContext,
    config: ProjectSourcesConfig,
    peopleportal: PeoplePortalClient,
) -> ProjectSources:
    context.add_output_metadata({"dagster_run_id": context.run.run_id})
    season_type, season_year = _season(config)
    sources = peopleportal.get_projects(season_type, season_year)
    settings = load_project_settings()
    left_out = sorted(p.name for p in sources.projects if not settings.in_horizon(p.name))
    sources = replace(sources, projects=leave_out(sources.projects, settings))
    context.add_output_metadata(
        {
            "season": MetadataValue.text(f"{season_type} {season_year}"),
            "dagster_run_id": MetadataValue.text(context.run_id),
            "projects": MetadataValue.int(len(sources.projects)),
            "archived_projects": MetadataValue.int(sum(p.archived for p in sources.projects)),
            "left_out_by_settings": MetadataValue.json(left_out),
            "members": MetadataValue.int(len(sources.members)),
            "role_mapping_version": MetadataValue.text(sources.role_mapping_version),
        }
    )
    return sources


@asset(
    retry_policy=SOURCE_RETRY_POLICY,
    group_name="01_sources",
    kinds={"gitea", "python"},
    owners=["yash.ponnaganti@gmail.com"],
    tags={"spec": "T1.1"},
    description=(
        "T1.1: repositories of each non-archived project's Gitea organization, plus personal "
        "repositories outside the orgs whose owner and collaborators are mostly that project's "
        "members (pipeline/repository_discovery.py) or that pipeline/project_repositories.yaml "
        "includes; forks, archived and empty repositories are skipped."
    ),
    metadata={"endpoint": "GET /api/v1/orgs/{org}/repos, /repos/search, /repos/{owner}/{repo}/collaborators",
              "table": "project_repositories", "config": "pipeline/project_repositories.yaml"},
)
def project_repositories(
    context: AssetExecutionContext,
    peopleportal_projects: ProjectSources,
    gitea: GiteaClient,
) -> list[ProjectRepositoryRow]:
    context.add_output_metadata({"dagster_run_id": context.run.run_id})
    rows: list[ProjectRepositoryRow] = []
    listed: dict[str, int] = {}
    overrides = load_repository_overrides()
    active = [project for project in peopleportal_projects.projects if not project.archived]
    taken: set[str] = set()

    def add(project_pk: str, owner: str, name: str, branch: str, source: str) -> None:
        rows.append(ProjectRepositoryRow(project_pk=project_pk, organization=owner, repository=name,
                                         default_branch=branch, source=source))
        taken.add(f"{owner}/{name}".casefold())

    for project in active:
        repositories = gitea.list_org_repositories(project.gitea_org)
        listed[project.gitea_org] = len(repositories)
        for repo in repositories:
            if repo.archived or repo.empty or not repo.default_branch:
                continue
            add(project.project_pk, repo.org, repo.name, repo.default_branch, "org")

    # Repositories listed by hand. A missing one fails the run rather than publishing "No code yet".
    configured: dict[str, list[str]] = {}
    for project in active:
        for owner, name in overrides.include.get(project.name, ()):
            if f"{owner}/{name}".casefold() in taken:
                continue
            repo = gitea.get_repository(owner, name)
            if repo.empty:
                context.log.warning(f"{owner}/{name} (included for {project.name}) is empty; skipped.")
                continue
            add(project.project_pk, repo.org, repo.name, repo.default_branch, "configured")
            configured.setdefault(project.name, []).append(f"{repo.org}/{repo.name}")

    # Personal repositories outside the orgs that belong to one project (repository_discovery).
    logins = roster_logins(peopleportal_projects.members)
    everyone = frozenset().union(*logins.values()) if logins else frozenset()
    organizations = gitea.list_organization_names()
    discovered: dict[str, list[str]] = {}
    unclear: list[dict] = []
    for listing in gitea.list_all_repositories():
        slug = f"{listing.owner}/{listing.name}"
        if (listing.owner.casefold() in organizations or listing.fork or listing.empty or listing.archived
                or not listing.default_branch or slug.casefold() in taken
                or overrides.excluded(listing.owner, listing.name)
                or listing.owner.casefold() not in everyone):  # only members' repositories can match
            continue
        people = frozenset({listing.owner.casefold()} | {
            login.casefold() for login in gitea.list_repository_collaborators(listing.owner, listing.name)})
        decision = decide(OutsideCandidate(listing.owner, listing.name, listing.default_branch,
                                           listing.updated_at, people), active, logins)
        if decision is None:
            continue
        if decision.project_pk is None:
            unclear.append({"repository": slug, "project": decision.project_name, "members": decision.members,
                            "people": len(people), "reason": decision.reason})
            context.log.warning(f"{slug} may belong to {decision.project_name} ({decision.reason}: "
                                f"{decision.members} of {len(people)} people are members); not attached. "
                                "Add it to pipeline/project_repositories.yaml to include or exclude it.")
            continue
        add(decision.project_pk, listing.owner, listing.name, listing.default_branch, "discovered")
        discovered.setdefault(decision.project_name, []).append(slug)
        context.log.info(f"{slug} attached to {decision.project_name}: {decision.members} of {len(people)} "
                         "owner/collaborators are project members.")

    context.add_output_metadata(
        {
            "repositories": MetadataValue.int(len(rows)),
            "dagster_run_id": MetadataValue.text(context.run_id),
            "listed_per_org": MetadataValue.json(listed),
            "discovered_outside_org": MetadataValue.json(discovered),
            "configured_outside_org": MetadataValue.json(configured),
            "unclear_outside_org": MetadataValue.json(unclear),
        }
    )
    return rows


@asset(
    retry_policy=SOURCE_RETRY_POLICY,
    group_name="01_sources",
    kinds={"gitea", "python"},
    owners=["yash.ponnaganti@gmail.com"],
    tags={"spec": "T1.1"},
    description=(
        "T1.1: every pull request, review and review request in the project "
        "repositories. Logins resolve to Authentik pks only through "
        "identity.resolve_gitea_login; unresolved logins stay NULL."
    ),
    metadata={
        "endpoints": "pulls?state=all, pulls/{n}/reviews, issues/{n}/timeline",
        "tables": "gitea_pull_requests, gitea_pr_reviews, gitea_pr_review_requests",
    },
)
def gitea_pull_requests(
    context: AssetExecutionContext,
    peopleportal_projects: ProjectSources,
    project_repositories: list[ProjectRepositoryRow],
    gitea: GiteaClient,
) -> PullRequestSources:
    context.add_output_metadata({"dagster_run_id": context.run.run_id})
    roster = peopleportal_projects.members
    pulls, reviews, requests, totals = [], [], [], {}
    activity = {}
    for repo in project_repositories:
        fetched = gitea.get_repository_pull_requests(repo.organization, repo.repository)
        slug = f"{repo.organization}/{repo.repository}"
        activity[slug] = gitea.get_repository_activity(repo.organization, repo.repository, repo.default_branch)
        if any(value is None for value in activity[slug].values()):
            context.log.warning(f"Repository activity is partially unavailable for {slug}; missing counts stay NULL.")
        totals[f"{repo.organization}/{repo.repository}"] = (
            fetched.pull_request_total,
            len(fetched.pull_requests),
        )
        pulls += [
            replace(row, author_pk=resolve_gitea_login(row.author_login, roster))
            for row in fetched.pull_requests
        ]
        reviews += [
            replace(row, reviewer_pk=resolve_gitea_login(row.reviewer_login, roster))
            for row in fetched.reviews
        ]
        requests += [
            replace(row, requested_pk=resolve_gitea_login(row.requested_login, roster))
            for row in fetched.review_requests
        ]
    unresolved = sorted(
        {p.author_login for p in pulls if p.author_pk is None}
        | {r.reviewer_login for r in reviews if r.reviewer_pk is None}
        | {r.requested_login for r in requests if r.requested_pk is None}
    )
    context.add_output_metadata(
        {
            "pull_requests": MetadataValue.int(len(pulls)),
            "reviews": MetadataValue.int(len(reviews)),
            "review_requests": MetadataValue.int(len(requests)),
            "unresolved_logins": MetadataValue.int(len(unresolved)),
            "dagster_run_id": MetadataValue.text(context.run_id),
        }
    )
    return PullRequestSources(
        pull_requests=pulls,
        reviews=reviews,
        review_requests=requests,
        pull_request_totals=totals,
        retrieved_at=datetime.now(timezone.utc),
        repository_activity=activity,
    )


@asset(
    group_name="07_database",
    kinds={"postgres", "python"},
    owners=["yash.ponnaganti@gmail.com"],
    tags={"spec": "T1.1"},
    description=(
        "T1.1: upserts all six latest-state project and PR source tables atomically."
    ),
    metadata={"schema": "horizon_gt_features"},
)
def persist_project_sources(
    context: AssetExecutionContext,
    feature_store_schema: str,
    peopleportal_projects: ProjectSources,
    project_repositories: list[ProjectRepositoryRow],
    gitea_pull_requests: PullRequestSources,
    postgres: PostgresResource,
) -> dict[str, int]:
    context.add_output_metadata({"dagster_run_id": context.run.run_id})
    counts = postgres.write_project_sources(
        peopleportal_projects, project_repositories, gitea_pull_requests,
        dagster_run_id=context.run_id,
    )
    context.add_output_metadata({
        **{name: MetadataValue.int(n) for name, n in counts.items()},
        "dagster_run_id": MetadataValue.text(context.run_id),
        "run_status": MetadataValue.text("complete"),
    })
    return counts


def blame_run_requests(
    repositories: Sequence[tuple[str, str]],
    job_name: str = "blame_ownership",
) -> Iterator[RunRequest]:
    """One RunRequest per project repository for the blame/ownership job, keyed org/repo.

    T7.3 feeds this from PostgresResource.read_project_repositories(season) to
    schedule a full-club run.
    """

    for organization, repository in repositories:
        slug = f"{organization}/{repository}"
        yield RunRequest(
            run_key=slug,
            job_name=job_name,
            run_config={
                "ops": {"gitea_repository": {"config": {"org": organization, "repo": repository}}}
            },
            tags={"horizon/repository": slug},
        )
