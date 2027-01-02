"""Shared resources. None of these is an asset.

A clone is an ephemeral working directory and a connection is a handle, not a
data artifact, so neither belongs in the asset graph -- keeping them here is
what lets assets return records instead of tempdir paths.

``GiteaClient`` and ``GitWorkspace`` are the source and capture resources;
``PostgresResource`` is imported from the storage boundary for the L4 feature
assets.
"""

from __future__ import annotations

import dataclasses
import json
import ipaddress
import logging
import os
import re
import shutil
import subprocess
import tempfile
import threading
from functools import wraps
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, quote, urlparse
from uuid import uuid4

import httpx
from dagster import ConfigurableResource

from .config import PipelineConfigError, PipelineSettings, get_pipeline_settings
from .project_sources import (
    GiteaPRReviewRequestRow,
    GiteaPRReviewRow,
    GiteaPullRequestRow,
    PeoplePortalPayloadError,
    ProjectSources,
    parse_project_sources,
)
from .storage import PostgresResource
from .safe_http import UpstreamProtectionAbort, UpstreamUnhealthy, max_pages, paced_clone, safe_client

# The blame invocation, in one place because two things depend on it agreeing:
# the flags git is run with, and the header line written above each captured
# file. -M and -C follow moves and copies, so a refactor that relocates a block
# does not silently reassign its lines to whoever moved them. -w ignores
# whitespace-only changes, so a reformat does not do the same.
BLAME_FLAGS: tuple[str, ...] = ("--line-porcelain", "-w", "-M", "-C")

# git is run without a terminal, so anything that would prompt must fail
# instead of hanging a materialization forever. BatchMode covers the ssh key
# passphrase and password prompts; GIT_TERMINAL_PROMPT covers git's own.
# StrictHostKeyChecking is deliberately left alone: an unknown host should be
# an error a human sees, not something the pipeline quietly accepts.
_GIT_ENV = {
    "GIT_TERMINAL_PROMPT": "0",
    "GIT_SSH_COMMAND": "ssh -o BatchMode=yes",
}

# Listing a clone's files is local and instant. This is a guard against a
# wedged process, not a knob worth exposing as resource config.
_LS_FILES_TIMEOUT_SECONDS = 120.0
_PEOPLEPORTAL_USER_PATH = "peopleportal.atheesh.org/onboardeduser"
_GITEA_PAGE_SIZE = 50
_GITEA_LOG = logging.getLogger("horizon.gitea")
_AUTHENTIK_ROSTER_CACHE: dict[str, AuthentikRoster] = {}
_AUTHENTIK_ROSTER_LOCK = threading.RLock()


def _synchronize_roster(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        with _AUTHENTIK_ROSTER_LOCK:
            return function(*args, **kwargs)
    return wrapped


def clear_authentik_roster_cache() -> None:
    """Clear process memoization, primarily for isolated tests."""
    with _AUTHENTIK_ROSTER_LOCK:
        _AUTHENTIK_ROSTER_CACHE.clear()


class GiteaError(RuntimeError):
    """Gitea answered, but not with what was asked for."""


class GiteaRevisionUnavailable(GiteaError):
    """Gitea cannot resolve a PR's revision range (its source branch is gone)."""


class AuthentikError(RuntimeError):
    """Authentik answered, but not with a complete People Portal roster."""


class PeoplePortalError(RuntimeError):
    """People Portal answered, but not with a usable projects payload."""


class SowSourceUnavailable(PeoplePortalError):
    """No SOW source is configured or reachable; callers must keep stored SOWs as they are."""


class SowBreakdownClient(ConfigurableResource):
    """Bounded LLM resource for T5.3, T5.4 and T5.9; the client is built only at operation time.

    ``provider`` is HORIZON_LLM_PROVIDER (anthropic or gemini); see pipeline/llm.py.
    """

    api_key: str | None = None
    model_name: str = "claude-sonnet-5-5"
    timeout_seconds: float = 180.0  # matching thinks at a high level; 90 s cut long answers off
    provider: str = "anthropic"
    fallback_models: str = ""
    embedding_model: str = ""  # empty: retrieval ranks by keywords alone

    def llm(self):
        from .llm import LLMConfig, _split_models
        try:
            return LLMConfig(provider=(self.provider or "anthropic").strip().lower(),
                             api_key=(self.api_key or "").strip(), model=(self.model_name or "").strip(),
                             fallback_models=_split_models(self.fallback_models))
        except ValueError as exc:
            raise PipelineConfigError(str(exc)) from exc

    def require_model(self) -> str:
        model = (self.model_name or "").strip()
        if not model:
            variable = "HORIZON_GEMINI_MODEL" if self.provider == "gemini" else "HORIZON_ANTHROPIC_MODEL"
            raise PipelineConfigError(f"{variable} must name a model.")
        return model

    def client(self):
        config = self.llm()
        if not config.configured:
            raise PipelineConfigError(f"{config.key_variable} is required to break down an uncached SOW.")
        try:
            return config.client(timeout_seconds=self.timeout_seconds)
        except (ValueError, RuntimeError) as exc:
            raise PipelineConfigError(str(exc)) from exc


@dataclass(frozen=True)
class GiteaRepositoryListing:
    """One repository from Gitea's instance-wide search, for outside-org discovery."""

    owner: str
    name: str
    default_branch: str
    fork: bool
    empty: bool
    archived: bool
    updated_at: datetime | None


@dataclass(frozen=True)
class OrgRepository:
    """One repository listed for a project's Gitea organization (T1.1)."""

    org: str
    name: str
    default_branch: str
    archived: bool
    empty: bool


@dataclass(frozen=True)
class RepositoryPullRequests:
    """Every PR, review and user review request of one repository (T1.1)."""

    pull_requests: list[GiteaPullRequestRow]
    reviews: list[GiteaPRReviewRow]
    review_requests: list[GiteaPRReviewRequestRow]
    pull_request_total: int


class GitCommandError(RuntimeError):
    """A git subprocess failed.

    Carries git's stderr, which is the only part of the failure that ever says
    why -- an exit status alone sends you back to the machine to reproduce it.
    """


@dataclass(frozen=True)
class Repository:
    """The three things blame needs about a repo, and nothing else.

    No commit list, no branch list, no per-sha enrichment: that is what makes
    the source layer one API call per repo instead of hundreds.
    """

    org: str
    name: str
    ssh_url: str
    default_branch: str
    empty: bool = False
    clone_url: str = ""  # HTTPS; used when HORIZON_GIT_CLONE_PROTOCOL=https

    @property
    def slug(self) -> str:
        return f"{self.org}/{self.name}"


@dataclass(frozen=True)
class AuthentikUser:
    """One user returned by People Portal's Authentik-backed roster query."""

    authentik_user_pk: str
    username: str
    email: str
    name: str
    active: bool
    retrieved_at: datetime


@dataclass(frozen=True)
class AuthentikRoster:
    """A complete roster snapshot and the time Horizon finished fetching it."""

    users: list[AuthentikUser]
    retrieved_at: datetime


@dataclass(frozen=True)
class PullRequest:
    """The stable identifier needed to read one repository pull request."""

    number: int


@dataclass(frozen=True)
class PullRequestReview:
    """A Gitea review event with only the fields required for deterministic counts."""

    pull_request_number: int
    review_id: int
    reviewer_login: str
    state: str
    submitted_at: datetime | None

    @property
    def is_submitted(self) -> bool:
        return self.state in {"COMMENT", "APPROVED", "REQUEST_CHANGES"}


@dataclass(frozen=True)
class PullRequestCommit:
    """Commit message and author data returned in a pull request's commit list."""

    organization: str
    repository: str
    pull_request_number: int
    commit_sha: str
    author_name: str
    author_email: str
    committed_at: datetime
    message: str
    # Gitea login of the PR's author; evidence for identity resolution only.
    pull_request_author_login: str | None = None


@dataclass(frozen=True)
class PushedCommit:
    """One commit from Gitea's push records and the account that pushed it first."""

    commit_sha: str
    author_email: str
    pushed_by_login: str
    pushed_at: datetime


@dataclass(frozen=True)
class PullRequestReviewSnapshot:
    """Complete review source snapshot for one repository and retrieval time."""

    organization: str
    repository: str
    pull_request_count: int
    reviews: list[PullRequestReview]
    retrieved_at: datetime


@dataclass(frozen=True)
class GitResult:
    returncode: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0


def run_git(
    args: Sequence[str],
    *,
    timeout: float,
    check: bool = True,
    env: Mapping[str, str] | None = None,
) -> GitResult:
    """Run one git command and decode its output defensively.

    Output is decoded with ``errors="replace"`` rather than strictly: source
    files are not required to be valid UTF-8, and a single stray byte in one
    repo must not take down the capture of every other file in it.
    """

    try:
        completed = subprocess.run(
            ["git", *args],
            capture_output=True,
            timeout=timeout,
            env={**os.environ, **_GIT_ENV, **(env or {})},
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise GitCommandError(
            f"git {' '.join(args)} timed out after {timeout:.0f}s"
        ) from exc
    except OSError as exc:
        raise GitCommandError(f"git {' '.join(args)} could not start: {exc}") from exc

    result = GitResult(
        returncode=completed.returncode,
        stdout=completed.stdout.decode("utf-8", "replace"),
        stderr=completed.stderr.decode("utf-8", "replace"),
    )
    if check and not result.ok:
        raise GitCommandError(
            f"git {' '.join(args)} failed ({result.returncode}): "
            f"{result.stderr.strip() or 'no stderr'}"
        )
    return result


class GiteaClient(ConfigurableResource):
    """Read-only Gitea REST client (httpx), used to describe repositories.

    Not the curl-subprocess client the legacy code used; that workaround exists
    for rendered commit pages, which this pipeline never touches.
    """

    base_url: str | None = None
    api_token: str | None = None
    timeout_seconds: float = 30.0
    # Past-season backfill only (HORIZON_INCLUDE_ARCHIVED): a finished team's
    # repositories are archived in Gitea afterwards, but were live during the
    # season being backfilled. The weekly run leaves this off.
    include_archived: bool = False

    def ping(self) -> None:
        """Check Gitea's version endpoint and authenticated user identity."""
        api_base = self._api_base()
        with safe_client("gitea", timeout=30, headers=self._headers()) as client:
            for path in ("/version", "/user"):
                response = client.get(f"{api_base}{path}")
                if response.status_code >= 500:
                    raise UpstreamUnhealthy("Gitea")
                if not 200 <= response.status_code < 300:
                    raise GiteaError(f"Gitea ping endpoint {path} returned {response.status_code}.")

    def get_repository(self, org: str, name: str) -> Repository:
        """Describe one repository. Exactly one API call."""

        payload = self._get_json(f"/repos/{org}/{name}")

        # Prefer the names Gitea echoes back. Org and repo names are matched
        # case-insensitively by the API but stored case-sensitively in every
        # table downstream, so taking the caller's spelling would let the same
        # repo arrive under two identities across runs.
        owner = payload.get("owner") or {}
        resolved_org = str(owner.get("login") or org)
        resolved_name = str(payload.get("name") or name)

        ssh_url = str(payload.get("ssh_url") or "")
        clone_url = str(payload.get("clone_url") or "")
        if not ssh_url and not clone_url:
            raise GiteaError(
                f"{resolved_org}/{resolved_name} has neither an ssh_url nor a clone_url to clone from."
            )

        default_branch = str(payload.get("default_branch") or "")
        if not default_branch:
            raise GiteaError(
                f"{resolved_org}/{resolved_name} has no default_branch -- it is "
                "most likely an empty repository."
            )

        return Repository(
            org=resolved_org,
            name=resolved_name,
            ssh_url=ssh_url,
            default_branch=default_branch,
            empty=bool(payload.get("empty", False)),
            clone_url=clone_url,
        )

    def get_pull_request_reviews(
        self, repository: Repository
    ) -> PullRequestReviewSnapshot:
        """Fetch all pull requests and every paginated review attached to them."""

        api_base = self._api_base()
        api_path = self._repository_api_path(repository)
        reviews: list[PullRequestReview] = []
        seen_review_ids: set[tuple[int, int]] = set()

        try:
            with safe_client("gitea",
                timeout=self.timeout_seconds,
                headers=self._headers(),
                follow_redirects=False,
            ) as client:
                pull_payloads = self._get_paginated_list(
                    client,
                    api_base,
                    f"{api_path}/pulls",
                    params={"state": "all"},
                )
                pull_requests = [self._parse_pull_request(item) for item in pull_payloads]
                if len({item.number for item in pull_requests}) != len(pull_requests):
                    raise GiteaError(
                        f"Gitea returned duplicate pull request numbers for {repository.slug}."
                    )

                for pull_request in pull_requests:
                    review_payloads = self._get_paginated_list(
                        client,
                        api_base,
                        f"{api_path}/pulls/{pull_request.number}/reviews",
                    )
                    for payload in review_payloads:
                        if self._is_team_review_request(payload):
                            continue
                        review = self._parse_pull_request_review(
                            pull_request.number,
                            payload,
                            repository.slug,
                        )
                        key = (review.pull_request_number, review.review_id)
                        if key in seen_review_ids:
                            raise GiteaError(
                                f"Gitea returned duplicate review IDs for PR "
                                f"{pull_request.number} in {repository.slug}."
                            )
                        seen_review_ids.add(key)
                        reviews.append(review)
        except httpx.HTTPError as exc:
            raise GiteaError(
                f"Gitea pull request review request failed: {type(exc).__name__}."
            ) from exc

        return PullRequestReviewSnapshot(
            organization=repository.org,
            repository=repository.name,
            pull_request_count=len(pull_requests),
            reviews=reviews,
            retrieved_at=datetime.now(timezone.utc),
        )

    def get_pull_request_commits(
        self, repository: Repository
    ) -> list[PullRequestCommit]:
        """Fetch commit messages attached to PRs only, never repository activity."""

        api_base = self._api_base()
        api_path = self._repository_api_path(repository)
        commits: list[PullRequestCommit] = []
        seen_commits: set[tuple[int, str]] = set()

        try:
            with safe_client("gitea",
                timeout=self.timeout_seconds,
                headers=self._headers(),
                follow_redirects=False,
            ) as client:
                pull_payloads = self._get_paginated_list(
                    client,
                    api_base,
                    f"{api_path}/pulls",
                    params={"state": "all"},
                )
                pull_requests = [self._parse_pull_request(item) for item in pull_payloads]
                if len({item.number for item in pull_requests}) != len(pull_requests):
                    raise GiteaError(
                        f"Gitea returned duplicate pull request numbers for {repository.slug}."
                    )
                open_numbers = {item.get("number") for item in pull_payloads if item.get("state") == "open"}
                pr_authors = {item.get("number"): ((item.get("user") or {}).get("login") or None)
                              for item in pull_payloads}

                for pull_request in pull_requests:
                    try:
                        commit_payloads = self._get_paginated_list(
                            client,
                            api_base,
                            f"{api_path}/pulls/{pull_request.number}/commits",
                            params={"verification": "false", "files": "false"},
                        )
                    except GiteaRevisionUnavailable:
                        # A closed PR whose source branch was deleted: Gitea itself
                        # can no longer list its commits. Skip that PR's commit
                        # messages rather than the whole repository; an open PR
                        # with the same error still fails.
                        if pull_request.number in open_numbers:
                            raise
                        _GITEA_LOG.warning("Skipping commit messages of %s PR %s: revision unavailable in Gitea.",
                                           repository.slug, pull_request.number)
                        continue
                    for payload in commit_payloads:
                        commit = dataclasses.replace(self._parse_pull_request_commit(
                            repository,
                            pull_request.number,
                            payload,
                        ), pull_request_author_login=pr_authors.get(pull_request.number))
                        key = (commit.pull_request_number, commit.commit_sha)
                        if key in seen_commits:
                            raise GiteaError(
                                f"Gitea returned duplicate commit {commit.commit_sha} "
                                f"for PR {pull_request.number} in {repository.slug}."
                            )
                        seen_commits.add(key)
                        commits.append(commit)
        except httpx.HTTPError as exc:
            raise GiteaError(
                f"Gitea pull request commit request failed: {type(exc).__name__}."
            ) from exc

        return commits

    def get_pushed_commits(self, repository: Repository) -> list[PushedCommit]:
        """Every commit in the repository's push records, with the account that pushed it first.

        Gitea lists at most five commits per push, so a long push is only partly covered. The feed has
        no Link header, and its total counts rows it does not return, so pages are read until one is
        empty. It is newest first: activity during the read repeats rows and never hides one.
        """
        url = f"{self._api_base()}{self._repository_api_path(repository)}/activities/feeds"
        first: dict[str, tuple[datetime, int, PushedCommit]] = {}
        page = 1
        try:
            with safe_client("gitea", timeout=self.timeout_seconds, headers=self._headers(),
                             follow_redirects=False) as client:
                while True:
                    if page > max_pages():
                        raise UpstreamProtectionAbort(f"Gitea push records exceeded {max_pages()} pages for {repository.slug}.")
                    response = client.get(url, params={"page": str(page), "limit": str(_GITEA_PAGE_SIZE)})
                    if response.status_code >= 400:
                        raise GiteaError(f"GET {url} page {page} returned {response.status_code}.")
                    events = response.json()
                    if not isinstance(events, list):
                        raise GiteaError(f"GET {url} page {page} did not return a JSON array.")
                    if not events:
                        break
                    for event in events:
                        # A push that only creates a branch has no content.
                        if event.get("op_type") != "commit_repo" or not event.get("content"):
                            continue
                        pushed_at = self._parse_aware_datetime(event.get("created"), "Gitea push time")
                        login = event["act_user"]["login"]
                        for commit in json.loads(event["content"]).get("Commits") or []:
                            row = PushedCommit(commit["Sha1"], commit["AuthorEmail"], login, pushed_at)
                            candidate = (pushed_at, event["id"], row)
                            if row.commit_sha not in first or candidate[:2] < first[row.commit_sha][:2]:
                                first[row.commit_sha] = candidate
                    page += 1
        except httpx.HTTPError as exc:
            raise GiteaError(f"Gitea push record request failed: {type(exc).__name__}.") from exc
        except (KeyError, TypeError, AttributeError, ValueError) as exc:
            raise GiteaError(f"Gitea returned a malformed push record for {repository.slug}.") from exc
        return [row for _, _, row in first.values()]

    def _get_paginated_list(
        self,
        client: httpx.Client,
        api_base: str,
        path: str,
        *,
        params: dict[str, str] | None = None,
        expected_total_out: list[int] | None = None,
        unwrap: str | None = None,
    ) -> list[dict]:
        """Fetch a complete Gitea list using its count and Link pagination contract.

        Gitea documents ``X-Total-Count`` and Link headers for paginated API
        responses. Requiring both the advertised total and contiguous next-page
        links prevents an absent or truncated page from being treated as a
        complete source snapshot.
        """

        items: list[dict] = []
        expected_total: int | None = None
        page = 1

        while True:
            if page > max_pages():
                raise UpstreamProtectionAbort(f"Gitea pagination exceeded {max_pages()} pages for {path}.")
            query = {**(params or {}), "page": str(page), "limit": str(_GITEA_PAGE_SIZE)}
            url = f"{api_base}{path}"
            try:
                response = client.get(url, params=query)
            except httpx.HTTPError:
                raise

            if response.status_code == 500 and "bad revision" in response.text:
                raise GiteaRevisionUnavailable(
                    f"GET {url} page {page}: Gitea cannot resolve the revision range "
                    f"({response.text[:200]})"
                )
            if response.status_code >= 400:
                raise GiteaError(
                    f"GET {url} page {page} returned {response.status_code}: "
                    f"{response.text[:200]}"
                )
            try:
                payload = response.json()
            except ValueError as exc:
                raise GiteaError(f"GET {url} page {page} did not return JSON.") from exc
            if unwrap is not None and isinstance(payload, dict):
                payload = payload.get(unwrap)  # e.g. /repos/search wraps its page in {"data": [...]}
            if not isinstance(payload, list) or not all(
                isinstance(item, dict) for item in payload
            ):
                raise GiteaError(
                    f"GET {url} page {page} did not return a JSON array of objects."
                )

            # Gitea's current general pagination contract uses X-Total-Count;
            # older pull-request commit endpoints documented X-Total instead.
            total_header = response.headers.get("X-Total-Count") or response.headers.get(
                "X-Total"
            )
            try:
                total = int(total_header) if total_header is not None else -1
            except ValueError as exc:
                raise GiteaError(
                    f"GET {url} page {page} returned invalid X-Total-Count."
                ) from exc
            if total < 0:
                raise GiteaError(
                    f"GET {url} page {page} omitted a valid X-Total-Count/X-Total; "
                    "cannot verify pagination completeness."
                )
            if expected_total is None:
                expected_total = total
                if expected_total_out is not None:
                    expected_total_out.append(total)
            elif total != expected_total:
                raise GiteaError(
                    f"Gitea result count changed while retrieving {path}; "
                    "retry the materialization to avoid saving a partial snapshot."
                )

            page_header = response.headers.get("X-Page")
            if page_header is not None and page_header != str(page):
                raise GiteaError(
                    f"GET {url} requested page {page} but Gitea returned page {page_header}."
                )

            items.extend(payload)
            if len(items) > expected_total:
                raise GiteaError(
                    f"Gitea returned more rows than X-Total-Count for {path}."
                )

            next_page = self._next_page(response.headers.get("Link", ""))
            if next_page is None:
                if len(items) != expected_total:
                    raise GiteaError(
                        f"Gitea pagination ended after {len(items)} of "
                        f"{expected_total} rows for {path}."
                    )
                return items
            if next_page != page + 1 or not payload:
                raise GiteaError(
                    f"Gitea returned a non-contiguous or empty next page for {path}."
                )
            page = next_page

    def list_org_repositories(self, org: str) -> list[OrgRepository]:
        """Every repository of a Gitea organization (paginated, completeness-checked)."""

        api_base = self._api_base()
        path = f"/orgs/{quote(org, safe='')}/repos"
        try:
            with safe_client("gitea",
                timeout=self.timeout_seconds,
                headers=self._headers(),
                follow_redirects=False,
            ) as client:
                payloads = self._get_paginated_list(client, api_base, path)
        except httpx.HTTPError as exc:
            raise GiteaError(
                f"Gitea repository list for {org} failed: {type(exc).__name__}."
            ) from exc

        repositories = []
        for payload in payloads:
            name = payload.get("name")
            if not isinstance(name, str) or not name.strip():
                raise GiteaError(f"Gitea listed a repository without a name in {org}.")
            owner = payload.get("owner") or {}
            repositories.append(
                OrgRepository(
                    org=str(owner.get("login") or org),
                    name=name,
                    default_branch=str(payload.get("default_branch") or ""),
                    archived=bool(payload.get("archived", False)) and not self.include_archived,
                    empty=bool(payload.get("empty", False)),
                )
            )
        if len({repo.name.casefold() for repo in repositories}) != len(repositories):
            raise GiteaError(f"Gitea listed duplicate repositories in {org}.")
        return repositories

    def _paginated(self, path: str, what: str, **kwargs) -> list[dict]:
        try:
            with safe_client("gitea", timeout=self.timeout_seconds, headers=self._headers(),
                             follow_redirects=False) as client:
                return self._get_paginated_list(client, self._api_base(), path, **kwargs)
        except httpx.HTTPError as exc:
            raise GiteaError(f"Gitea {what} failed: {type(exc).__name__}.") from exc

    def list_organization_names(self) -> set[str]:
        """Login of every Gitea organization (casefolded)."""
        return {str(org.get("username") or org.get("name") or "").casefold()
                for org in self._paginated("/orgs", "organization list")} - {""}

    def list_all_repositories(self) -> list[GiteaRepositoryListing]:
        """Every repository the token can see (an admin token sees all), paginated and complete."""
        listings = []
        for payload in self._paginated("/repos/search", "repository search", unwrap="data"):
            owner = (payload.get("owner") or {}).get("login")
            name = payload.get("name")
            if not isinstance(owner, str) or not owner or not isinstance(name, str) or not name:
                raise GiteaError("Gitea repository search returned a repository without an owner or name.")
            updated = payload.get("updated_at")
            listings.append(GiteaRepositoryListing(
                owner=owner, name=name, default_branch=str(payload.get("default_branch") or ""),
                fork=bool(payload.get("fork", False)), empty=bool(payload.get("empty", False)),
                archived=bool(payload.get("archived", False)) and not self.include_archived,
                updated_at=datetime.fromisoformat(updated.replace("Z", "+00:00")) if isinstance(updated, str) and updated else None))
        return listings

    def list_repository_collaborators(self, owner: str, name: str) -> list[str]:
        """Logins of a repository's collaborators (the owner is not included)."""
        path = f"/repos/{quote(owner, safe='')}/{quote(name, safe='')}/collaborators"
        return [str(user["login"]) for user in self._paginated(path, f"collaborators of {owner}/{name}")
                if isinstance(user.get("login"), str) and user["login"]]

    def get_repository_activity(self, org: str, name: str, default_branch: str) -> dict[str, int | None]:
        """Open issues (excluding PRs) and branches with commits ahead of the default.

        These optional reads fail independently: an unavailable issue tracker or
        branch comparison is unknown, never a zero or a partial repository total.
        """
        path = f"/repos/{quote(org, safe='')}/{quote(name, safe='')}"
        result = {"open_issues": None, "branches_ahead": None}
        try:
            with safe_client("gitea",timeout=self.timeout_seconds, headers=self._headers(),
                              follow_redirects=False) as client:
                issues = self._get_paginated_list(client, self._api_base(), f"{path}/issues",
                                                  params={"state": "open", "type": "issues"})
            numbers = [issue.get("number") for issue in issues]
            if (any(type(n) is not int or n <= 0 for n in numbers)
                    or len(set(numbers)) != len(numbers)
                    or any(issue.get("pull_request") or issue.get("state") != "open" for issue in issues)):
                raise GiteaError("Invalid open issue snapshot.")
            result["open_issues"] = len(issues)
        except UpstreamProtectionAbort:
            raise
        except (GiteaError, httpx.HTTPError):
            pass
        try:
            with safe_client("gitea",timeout=self.timeout_seconds, headers=self._headers(),
                              follow_redirects=False) as client:
                branches = self._get_paginated_list(client, self._api_base(), f"{path}/branches")
            names = [branch.get("name") for branch in branches]
            if (any(not isinstance(n, str) or not n for n in names)
                    or len(set(names)) != len(names) or default_branch not in names
                    or any(not isinstance(branch.get("commit"), dict) for branch in branches)):
                raise GiteaError("Invalid branch snapshot.")
            # Compare immutable commit IDs, so branch movement cannot mix revisions.
            commits = {branch["name"]: (branch.get("commit") or {}).get("id") for branch in branches}
            if any(not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{40,64}", sha)
                   for sha in commits.values()):
                raise GiteaError("Invalid branch commit.")
            ahead = 0
            for branch, sha in commits.items():
                if branch == default_branch or sha == commits[default_branch]:
                    continue
                comparison = self._get_json(f"{path}/compare/{commits[default_branch]}...{sha}")
                count = comparison.get("total_commits")
                if type(count) is not int or count < 0:
                    raise GiteaError("Invalid branch comparison count.")
                ahead += count > 0
            result["branches_ahead"] = ahead
        except UpstreamProtectionAbort:
            raise
        except (GiteaError, httpx.HTTPError):
            pass
        return result

    def get_repository_pull_requests(
        self, org: str, name: str
    ) -> RepositoryPullRequests:
        """All PRs of one repository with their reviews and user review requests."""

        api_base = self._api_base()
        api_path = f"/repos/{quote(org, safe='')}/{quote(name, safe='')}"
        slug = f"{org}/{name}"
        pulls: list[GiteaPullRequestRow] = []
        reviews: list[GiteaPRReviewRow] = []
        requests: list[GiteaPRReviewRequestRow] = []
        try:
            with safe_client("gitea",
                timeout=self.timeout_seconds,
                headers=self._headers(),
                follow_redirects=False,
            ) as client:
                reported_total: list[int] = []
                pull_payloads = self._get_paginated_list(
                    client, api_base, f"{api_path}/pulls", params={"state": "all"},
                    expected_total_out=reported_total,
                )
                for payload in pull_payloads:
                    pulls.append(self._parse_pull_request_row(org, name, payload))
                if len({pull.number for pull in pulls}) != len(pulls):
                    raise GiteaError(f"Gitea returned duplicate PR numbers for {slug}.")

                for pull in pulls:
                    seen_reviews: set[int] = set()
                    for payload in self._get_paginated_list(
                        client, api_base, f"{api_path}/pulls/{pull.number}/reviews"
                    ):
                        if self._is_team_review_request(payload):
                            continue
                        review = self._parse_pull_request_review(pull.number, payload, slug)
                        if review.review_id in seen_reviews:
                            raise GiteaError(
                                f"Gitea returned duplicate review IDs for PR {pull.number} in {slug}."
                            )
                        seen_reviews.add(review.review_id)
                        reviews.append(
                            GiteaPRReviewRow(
                                organization=org,
                                repository=name,
                                pr_number=pull.number,
                                review_id=review.review_id,
                                reviewer_login=review.reviewer_login,
                                reviewer_pk=None,
                                state=review.state,
                                submitted_at=review.submitted_at,
                            )
                        )
                    requests.extend(
                        self._review_requests(client, api_base, api_path, org, name, pull.number)
                    )
        except httpx.HTTPError as exc:
            raise GiteaError(
                f"Gitea pull request request for {slug} failed: {type(exc).__name__}."
            ) from exc

        return RepositoryPullRequests(
            pull_requests=pulls,
            reviews=reviews,
            review_requests=requests,
            pull_request_total=reported_total[0],
        )

    def _review_requests(
        self,
        client: httpx.Client,
        api_base: str,
        api_path: str,
        org: str,
        name: str,
        number: int,
    ) -> list[GiteaPRReviewRequestRow]:
        """review_request events from the PR's issue timeline.

        Only requests to a user are kept: team requests have no login to
        resolve, and removed requests (removed_assignee) are not requests.
        """

        rows = []
        seen: set[int] = set()
        for event in self._get_paginated_list(
            client, api_base, f"{api_path}/issues/{number}/timeline"
        ):
            if event.get("type") != "review_request" or event.get("removed_assignee"):
                continue
            assignee = event.get("assignee")
            if not isinstance(assignee, dict):
                continue
            event_id = event.get("id")
            login = assignee.get("login")
            if isinstance(event_id, bool) or not isinstance(event_id, int) or event_id <= 0:
                raise GiteaError(f"Gitea timeline event for PR {number} in {org}/{name} has an invalid ID.")
            if not isinstance(login, str) or not login.strip():
                raise GiteaError(f"Gitea review request {event_id} in {org}/{name} has no login.")
            if event_id in seen:
                raise GiteaError(f"Gitea returned timeline event {event_id} twice for PR {number}.")
            seen.add(event_id)
            rows.append(
                GiteaPRReviewRequestRow(
                    organization=org,
                    repository=name,
                    pr_number=number,
                    event_id=event_id,
                    requested_login=login,
                    requested_pk=None,
                    requested_at=self._parse_aware_datetime(
                        event.get("created_at"), f"Gitea review request {event_id} created_at"
                    ),
                )
            )
        return rows

    @classmethod
    def _parse_pull_request_row(cls, org: str, name: str, payload: dict) -> GiteaPullRequestRow:
        number = cls._parse_pull_request(payload).number
        label = f"Gitea PR {number} in {org}/{name}"
        user = payload.get("user")
        login = user.get("login") if isinstance(user, dict) else None
        if not isinstance(login, str) or not login.strip():
            raise GiteaError(f"{label} has no author login.")
        state = payload.get("state")
        if state not in ("open", "closed"):
            raise GiteaError(f"{label} has an invalid state.")
        merged = payload.get("merged")
        if not isinstance(merged, bool):
            raise GiteaError(f"{label} has no boolean merged field.")
        html_url = payload.get("html_url")
        if not isinstance(html_url, str) or not html_url:
            raise GiteaError(f"{label} has no html_url.")

        def optional_time(field_name: str) -> datetime | None:
            value = payload.get(field_name)
            return None if value in (None, "") else cls._parse_aware_datetime(value, f"{label} {field_name}")

        def ref(side: str) -> str | None:
            value = payload.get(side)
            return value.get("ref") if isinstance(value, dict) and isinstance(value.get("ref"), str) else None

        merged_at = optional_time("merged_at")
        if merged and merged_at is None:
            raise GiteaError(f"{label} is merged but has no merged_at.")
        return GiteaPullRequestRow(
            organization=org,
            repository=name,
            number=number,
            title=str(payload.get("title") or ""),
            body=str(payload.get("body") or ""),
            author_login=login,
            author_pk=None,
            state=state,
            merged=merged,
            created_at=cls._parse_aware_datetime(payload.get("created_at"), f"{label} created_at"),
            merged_at=merged_at,
            closed_at=optional_time("closed_at"),
            base_branch=ref("base"),
            head_branch=ref("head"),
            html_url=html_url,
        )

    @staticmethod
    def _next_page(link_header: str) -> int | None:
        """Read the next page number from a Gitea Link response header."""

        for link in link_header.split(","):
            match = re.match(r'\s*<([^>]+)>\s*;\s*rel="?([^";]+)', link)
            if not match or match.group(2).strip() != "next":
                continue
            page_values = parse_qs(urlparse(match.group(1)).query).get("page", [])
            if len(page_values) != 1:
                raise GiteaError("Gitea next-page Link omitted a single page parameter.")
            try:
                return int(page_values[0])
            except ValueError as exc:
                raise GiteaError("Gitea next-page Link contained an invalid page number.") from exc
        return None

    @staticmethod
    def _parse_pull_request(payload: dict) -> PullRequest:
        number = payload.get("number")
        if isinstance(number, bool) or not isinstance(number, int) or number <= 0:
            raise GiteaError("Gitea pull request list contains an invalid PR number.")
        return PullRequest(number=number)

    @staticmethod
    def _is_team_review_request(payload: dict) -> bool:
        """A review requested from a whole team: Gitea lists it with no user.

        It is a request, not a review (requests come from the PR timeline), so it
        is skipped rather than failing the PR. A user-less row in any other state
        is still rejected by the parser.
        """
        return (isinstance(payload, dict) and payload.get("state") == "REQUEST_REVIEW"
                and payload.get("user") is None)

    @classmethod
    def _parse_pull_request_review(
        cls, pull_request_number: int, payload: dict, repository_slug: str
    ) -> PullRequestReview:
        review_id = payload.get("id")
        if isinstance(review_id, bool) or not isinstance(review_id, int) or review_id <= 0:
            raise GiteaError(
                f"Gitea review for PR {pull_request_number} in {repository_slug} "
                "has an invalid ID."
            )
        state = payload.get("state")
        allowed_states = {
            "APPROVED",
            "PENDING",
            "COMMENT",
            "REQUEST_CHANGES",
            "REQUEST_REVIEW",
        }
        if not isinstance(state, str) or state not in allowed_states:
            raise GiteaError(
                f"Gitea review {review_id} for PR {pull_request_number} has an invalid state."
            )
        user = payload.get("user")
        if not isinstance(user, dict):
            raise GiteaError(
                f"Gitea review {review_id} for PR {pull_request_number} has no reviewer object."
            )
        login = user.get("login")
        if not isinstance(login, str) or not login.strip():
            raise GiteaError(
                f"Gitea review {review_id} for PR {pull_request_number} has no reviewer login."
            )

        submitted_at: datetime | None = None
        if state in {"COMMENT", "APPROVED", "REQUEST_CHANGES"}:
            submitted_at = cls._parse_aware_datetime(
                payload.get("submitted_at"),
                f"Gitea review {review_id} submitted_at",
            )
        return PullRequestReview(
            pull_request_number=pull_request_number,
            review_id=review_id,
            reviewer_login=login,
            state=state,
            submitted_at=submitted_at,
        )

    @classmethod
    def _parse_pull_request_commit(
        cls, repository: Repository, pull_request_number: int, payload: dict
    ) -> PullRequestCommit:
        sha = payload.get("sha")
        if not isinstance(sha, str) or not sha.strip():
            raise GiteaError(
                f"Gitea commit for PR {pull_request_number} in {repository.slug} "
                "has no SHA."
            )
        commit = payload.get("commit")
        if not isinstance(commit, dict):
            raise GiteaError(f"Gitea commit {sha} has no commit object.")
        author = commit.get("author")
        committer = commit.get("committer")
        if not isinstance(author, dict) or not isinstance(committer, dict):
            raise GiteaError(f"Gitea commit {sha} omitted author or committer details.")
        author_name = author.get("name")
        author_email = author.get("email")
        message = commit.get("message")
        if not isinstance(author_name, str) or not author_name.strip():
            raise GiteaError(f"Gitea commit {sha} omitted its author name.")
        if not isinstance(author_email, str) or not author_email.strip():
            raise GiteaError(f"Gitea commit {sha} omitted its author email.")
        if not isinstance(message, str):
            raise GiteaError(f"Gitea commit {sha} omitted its commit message.")
        committed_at = cls._parse_aware_datetime(
            committer.get("date"), f"Gitea commit {sha} committer date"
        )
        return PullRequestCommit(
            organization=repository.org,
            repository=repository.name,
            pull_request_number=pull_request_number,
            commit_sha=sha,
            author_name=author_name,
            author_email=author_email,
            committed_at=committed_at,
            message=message,
        )

    @staticmethod
    def _parse_aware_datetime(value: object, label: str) -> datetime:
        if not isinstance(value, str) or not value.strip():
            raise GiteaError(f"{label} is missing or not a string.")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise GiteaError(f"{label} is not a valid ISO-8601 timestamp.") from exc
        if parsed.tzinfo is None:
            raise GiteaError(f"{label} has no timezone offset.")
        return parsed.astimezone(timezone.utc)

    @staticmethod
    def _repository_api_path(repository: Repository) -> str:
        return (
            f"/repos/{quote(repository.org, safe='')}/"
            f"{quote(repository.name, safe='')}"
        )

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.api_token:
            headers["Authorization"] = f"token {self.api_token}"
        return headers

    def _get_json(self, path: str) -> dict:
        url = f"{self._api_base()}{path}"
        headers = {"Accept": "application/json"}
        if self.api_token:
            headers["Authorization"] = f"token {self.api_token}"

        try:
            with safe_client("gitea",
                timeout=self.timeout_seconds,
                headers=headers,
                follow_redirects=False,
            ) as client:
                response = client.get(url)
        except httpx.HTTPError as exc:
            raise GiteaError(f"GET {url} failed: {type(exc).__name__}: {exc}") from exc

        if response.status_code == 404:
            raise GiteaError(f"GET {url} returned 404 -- no such repository, or the token cannot see it.")
        if response.status_code >= 400:
            raise GiteaError(f"GET {url} returned {response.status_code}: {response.text[:200]}")

        try:
            payload = response.json()
        except ValueError as exc:
            raise GiteaError(f"GET {url} did not return JSON.") from exc

        if not isinstance(payload, dict):
            raise GiteaError(f"GET {url} returned {type(payload).__name__}, expected an object.")
        return payload

    def _api_base(self) -> str:
        if not (self.base_url or "").strip():
            raise PipelineConfigError(
                "HORIZON_GITEA_URL is not set. Export it, or add it to "
                "horizon/.env, before materializing gitea_repository."
            )
        return f"{self.base_url.strip().rstrip('/')}/api/v1"


class AuthentikClient(ConfigurableResource):
    """Read People Portal-managed users from its Authentik directory source.

    This intentionally mirrors People Portal's ``getUserList`` contract:
    ``GET /api/v3/core/users/`` filtered by the onboarded-user path. Unlike the
    People Portal user-facing route, this service-to-service client talks to
    Authentik directly and needs its own read-only API token.
    """

    base_url: str | None = None
    api_token: str | None = None
    timeout_seconds: float = 30.0

    def ping(self) -> None:
        """Check liveness, then make one authenticated, one-row API request."""
        base = (self.base_url or "").strip().rstrip("/")
        if not base:
            raise PipelineConfigError("HORIZON_AUTHENTIK_URL is not set.")
        with safe_client("authentik", timeout=30, follow_redirects=False) as client:
            response = client.get(f"{base}/-/health/live/")
            if response.status_code in (401, 403):
                raise AuthentikError(f"Authentik liveness ping returned {response.status_code}.")
            if not 200 <= response.status_code < 300:
                raise UpstreamUnhealthy("Authentik")
            response = client.get(
                f"{base}/api/v3/core/users/", params={"page_size": 1},
                headers={"Accept": "application/json", "Authorization": f"Bearer {self._require_api_token()}"},
            )
            if response.status_code >= 500:
                raise UpstreamUnhealthy("Authentik")
            if not 200 <= response.status_code < 300:
                raise AuthentikError(f"Authentik API ping returned {response.status_code}.")

    @_synchronize_roster
    def get_peopleportal_roster(self) -> AuthentikRoster:
        """Fetch every page; any failed or malformed page fails the roster."""

        cache_key = (self.base_url or "").strip().rstrip("/").lower()
        cached = _AUTHENTIK_ROSTER_CACHE.get(cache_key)
        if cached is not None:
            return cached

        api_base = self._api_base()
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {self._require_api_token()}",
        }
        raw_users: list[dict] = []
        total_pages: int | None = None

        try:
            with safe_client("authentik",
                timeout=self.timeout_seconds,
                headers=headers,
                follow_redirects=False,
            ) as client:
                page = 1
                while total_pages is None or page <= total_pages:
                    if page > max_pages():
                        raise UpstreamProtectionAbort("Authentik roster pagination exceeded HORIZON_HTTP_MAX_PAGES.")
                    response = client.get(
                        f"{api_base}/core/users/",
                        params={"path": _PEOPLEPORTAL_USER_PATH, "page": page, "page_size": 50},
                    )
                    if response.status_code >= 400:
                        raise AuthentikError(
                            f"GET Authentik user page {page} returned "
                            f"{response.status_code}. Check the URL, token, and read permissions."
                        )

                    try:
                        payload = response.json()
                    except ValueError as exc:
                        raise AuthentikError(
                            f"GET Authentik user page {page} did not return JSON."
                        ) from exc

                    if not isinstance(payload, dict):
                        raise AuthentikError(
                            f"GET Authentik user page {page} returned a non-object response."
                        )
                    users = payload.get("results")
                    pagination = payload.get("pagination")
                    if not isinstance(users, list) or not isinstance(pagination, dict):
                        raise AuthentikError(
                            f"GET Authentik user page {page} omitted results or pagination."
                        )

                    page_count = pagination.get("total_pages")
                    if not isinstance(page_count, int) or page_count < 0:
                        raise AuthentikError(
                            f"GET Authentik user page {page} returned invalid total_pages."
                        )
                    if total_pages is None:
                        total_pages = page_count
                    elif page_count != total_pages:
                        raise AuthentikError(
                            "Authentik roster pagination changed during retrieval; "
                            "retry the materialization to avoid a partial roster."
                        )

                    if not all(isinstance(user, dict) for user in users):
                        raise AuthentikError(
                            f"GET Authentik user page {page} contained a non-object user."
                        )
                    raw_users.extend(users)
                    page += 1
        except httpx.HTTPError as exc:
            raise AuthentikError(
                f"Authentik roster request failed: {type(exc).__name__}."
            ) from exc

        retrieved_at = datetime.now(timezone.utc)
        parsed = [self._parse_user(user, retrieved_at) for user in raw_users]
        seen_pks: set[str] = set()
        for user in parsed:
            if user.authentik_user_pk in seen_pks:
                raise AuthentikError(
                    "Authentik roster returned a duplicate user PK; refusing to "
                    "build identity mappings from an inconsistent roster."
                )
            seen_pks.add(user.authentik_user_pk)
        roster = AuthentikRoster(users=parsed, retrieved_at=retrieved_at)
        _AUTHENTIK_ROSTER_CACHE[cache_key] = roster
        return roster

    def _parse_user(self, payload: dict, retrieved_at: datetime) -> AuthentikUser:
        pk_value = payload.get("pk")
        if (
            isinstance(pk_value, bool)
            or not isinstance(pk_value, (int, str))
            or not str(pk_value).strip()
        ):
            raise AuthentikError("Authentik roster contains a user without a PK.")
        if not isinstance(payload.get("is_active"), bool):
            raise AuthentikError(
                "Authentik roster contains a user without a boolean is_active field."
            )
        return AuthentikUser(
            authentik_user_pk=str(pk_value),
            username=self._text_field(payload, "username"),
            email=self._text_field(payload, "email"),
            name=self._text_field(payload, "name"),
            active=payload["is_active"],
            retrieved_at=retrieved_at,
        )

    def _text_field(self, payload: dict, field_name: str) -> str:
        value = payload.get(field_name)
        if value is None:
            return ""
        if not isinstance(value, str):
            raise AuthentikError(
                f"Authentik roster contains a non-string {field_name} field."
            )
        return value

    def _api_base(self) -> str:
        if not (self.base_url or "").strip():
            raise PipelineConfigError(
                "HORIZON_AUTHENTIK_URL is not set. Export it, or add it to "
                "horizon/.env, before materializing authentik_users."
            )
        return f"{self.base_url.strip().rstrip('/')}/api/v3"

    def _require_api_token(self) -> str:
        token = (self.api_token or "").strip()
        if not token:
            raise PipelineConfigError(
                "HORIZON_AUTHENTIK_API_TOKEN is not set. Provide a read-only "
                "Authentik API token before materializing authentik_users."
            )
        return token


class PeoplePortalClient(ConfigurableResource):
    """People Portal's Horizon service API (T3.1): projects and members per semester."""

    base_url: str | None = None
    service_token: str | None = None
    timeout_seconds: float = 30.0
    sow_download_hosts: str | None = None

    def ping(self) -> None:
        """Check the authenticated roster endpoint without downloading its payload."""
        base = (self.base_url or "").strip().rstrip("/")
        token = (self.service_token or "").strip()
        if not base or not token:
            raise PipelineConfigError(
                "People Portal preflight needs HORIZON_PEOPLEPORTAL_BASE_URL and "
                "HORIZON_PEOPLEPORTAL_SERVICE_TOKEN."
            )
        url = f"{base}/api/horizon/projects"
        with httpx.Client(timeout=self.timeout_seconds, follow_redirects=False) as client:
            response = client.head(
                url,
                headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
            )
        if response.status_code >= 500:
            raise UpstreamUnhealthy("roster source")
        if not 200 <= response.status_code < 300:
            raise PeoplePortalError(f"People Portal preflight returned {response.status_code}.")

    def _validate_sow_download_url(self, value: str) -> None:
        parsed = urlparse(value)
        if parsed.username or parsed.password or not parsed.hostname:
            raise PeoplePortalError("People Portal SOW download URL is malformed.")
        host = parsed.hostname.lower().rstrip(".")
        base = urlparse((self.base_url or "").strip())
        if parsed.scheme == "http" and host in {"127.0.0.1", "localhost"}:
            if (parsed.scheme, parsed.hostname, parsed.port) == (base.scheme, base.hostname, base.port):
                return  # only the same task-owned loopback People Portal fixture origin
            raise PeoplePortalError("Loopback SOW download must use the People Portal fixture origin.")
        if parsed.scheme != "https":
            raise PeoplePortalError("People Portal SOW download URL must use HTTPS.")
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            address = None
        if address is not None and not address.is_global:
            raise PeoplePortalError("People Portal SOW download URL cannot target a private or loopback IP.")
        base_host = urlparse((self.base_url or "").strip()).hostname
        allowed = {item.strip().lower().lstrip(".").rstrip(".") for item in (self.sow_download_hosts or "").split(",") if item.strip()}
        if base_host:
            allowed.add(base_host.lower().rstrip("."))
        if not any(host == domain or host.endswith("." + domain) for domain in allowed):
            raise PeoplePortalError("People Portal SOW download host is not in HORIZON_SOW_DOWNLOAD_HOSTS.")

    def get_projects(self, season_type: str, season_year: int) -> ProjectSources:
        """GET /api/horizon/projects and validate every project and member."""

        base = (self.base_url or "").strip().rstrip("/")
        if not base:
            raise PipelineConfigError(
                "HORIZON_PEOPLEPORTAL_BASE_URL is not set. Export it, or add it to "
                "horizon/.env, before materializing peopleportal_projects."
            )
        token = (self.service_token or "").strip()
        if not token:
            raise PipelineConfigError(
                "HORIZON_PEOPLEPORTAL_SERVICE_TOKEN is not set. It must match People "
                "Portal's HORIZON_SERVICE_TOKEN."
            )
        url = f"{base}/api/horizon/projects"
        try:
            with httpx.Client(timeout=self.timeout_seconds, follow_redirects=False) as client:
                response = client.get(
                    url,
                    params={"seasonType": season_type, "seasonYear": str(season_year)},
                    headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
                )
        except httpx.HTTPError as exc:
            raise PeoplePortalError(
                f"People Portal projects request failed: {type(exc).__name__}."
            ) from exc
        if response.status_code >= 400:
            raise PeoplePortalError(
                f"GET {url} returned {response.status_code}. Check the URL and service token."
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise PeoplePortalError(f"GET {url} did not return JSON.") from exc
        try:
            return parse_project_sources(
                payload, season_type, season_year, datetime.now(timezone.utc)
            )
        except PeoplePortalPayloadError as exc:
            raise PeoplePortalError(str(exc)) from exc

    def get_sows(self, season_type: str, season_year: int) -> list[dict]:
        """Fetch and validate the complete T5.2 SOW export for one semester."""
        base = (self.base_url or "").strip().rstrip("/")
        if not base:
            raise SowSourceUnavailable("HORIZON_PEOPLEPORTAL_BASE_URL is required for SOW ingestion.")
        token = (self.service_token or "").strip()
        if not token:
            raise SowSourceUnavailable("HORIZON_PEOPLEPORTAL_SERVICE_TOKEN is required for SOW ingestion.")
        url = f"{base}/api/horizon/sows"
        try:
            with httpx.Client(timeout=self.timeout_seconds, follow_redirects=False) as client:
                response = client.get(
                    url,
                    params={"seasonType": season_type, "seasonYear": str(season_year)},
                    headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
                )
        except httpx.HTTPError as exc:
            raise SowSourceUnavailable(f"People Portal SOW export is unreachable: {type(exc).__name__}.") from exc
        if response.status_code >= 500:
            raise SowSourceUnavailable(f"People Portal SOW export returned {response.status_code}.")
        if response.status_code >= 400:
            raise PeoplePortalError(
                f"GET {url} returned {response.status_code}. Check the URL and service token."
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise PeoplePortalError(f"People Portal SOW export failed: {type(exc).__name__}.") from exc
        from .projects.sow_breakdown import parse_sow_export

        try:
            rows = parse_sow_export(payload, season_type, season_year)
            for row in rows:
                self._validate_sow_download_url(row["download_url"])
            return rows
        except ValueError as exc:
            raise PeoplePortalError(str(exc)) from exc

    def download_sow(self, download_url: str, *, max_bytes: int = 15 * 1024 * 1024) -> bytes:
        """Download one bounded HTTPS signed URL without following unsafe redirects."""
        self._validate_sow_download_url(download_url)
        try:
            with httpx.Client(timeout=self.timeout_seconds, follow_redirects=False) as client:
                with client.stream("GET", download_url, headers={"Accept": "application/pdf,application/vnd.openxmlformats-officedocument.wordprocessingml.document"}) as response:
                    if response.is_redirect:
                        raise PeoplePortalError("SOW signed download returned a redirect; refusing an unvalidated target.")
                    response.raise_for_status()
                    declared = response.headers.get("content-length")
                    if declared and int(declared) > max_bytes:
                        raise PeoplePortalError("SOW download exceeds the configured size limit.")
                    data = bytearray()
                    for chunk in response.iter_bytes():
                        data.extend(chunk)
                        if len(data) > max_bytes:
                            raise PeoplePortalError("SOW download exceeds the configured size limit.")
                    return bytes(data)
        except httpx.HTTPError as exc:
            raise PeoplePortalError(f"SOW file download failed: {type(exc).__name__}.") from exc
    def get_survey_responses(self, season_type: str, season_year: int) -> dict:
        """Fetch and validate the private T3.4 survey export."""
        base = (self.base_url or "").strip().rstrip("/")
        token = (self.service_token or "").strip()
        if not base or not token:
            raise PipelineConfigError("People Portal URL and Horizon service token are required for survey export.")
        url = f"{base}/api/horizon/survey-responses"
        try:
            with httpx.Client(timeout=self.timeout_seconds, follow_redirects=False) as client:
                response = client.get(url, params={"seasonType": season_type, "seasonYear": str(season_year)},
                                      headers={"Accept": "application/json", "Authorization": f"Bearer {token}"})
        except httpx.HTTPError as exc:
            raise PeoplePortalError(f"People Portal survey request failed: {type(exc).__name__}.") from exc
        if response.status_code >= 400:
            raise PeoplePortalError(f"GET {url} returned {response.status_code}.")
        try:
            payload = response.json()
            if (season_type not in {"FALL", "SPRING"} or type(season_year) is not int or
                not 2000 <= season_year <= 2200):
                raise ValueError("invalid requested season")
            if (not isinstance(payload, dict) or not isinstance(payload.get("surveyVersion"), str)
                or not payload["surveyVersion"].strip()):
                raise ValueError("surveyVersion is required")
            rounds, rows = payload.get("rounds"), payload.get("responses")
            if not isinstance(rounds, list) or not isinstance(rows, list):
                raise ValueError("rounds and responses must be arrays")
            round_ids = set()
            round_by_id = {}
            for item in rounds:
                if (not isinstance(item, dict) or not isinstance(item.get("roundId"), str) or
                    item["roundId"] in round_ids or not isinstance(item.get("month"), str) or
                    not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", item["month"]) or
                    int(item["month"][:4]) != season_year or
                    item.get("status") not in {"scheduled", "open", "closed"}):
                    raise ValueError("invalid or duplicate survey round")
                round_ids.add(item["roundId"])
                opened = datetime.fromisoformat(item["opensAt"].replace("Z", "+00:00"))
                closed = datetime.fromisoformat(item["closesAt"].replace("Z", "+00:00"))
                if opened.utcoffset() is None or closed.utcoffset() is None or closed <= opened:
                    raise ValueError("survey round timestamps must be aware and ordered")
                round_by_id[item["roundId"]] = item
            response_identity = {}
            for row in rows:
                required = ("responseId", "roundId", "projectPk", "respondentPk", "respondentRole", "rateePk", "rateeRole", "questionKey", "submittedAt")
                if not isinstance(row, dict) or any(not isinstance(row.get(key), str) or not row[key] for key in required):
                    raise ValueError("invalid survey answer row")
                if ("value" not in row or row["roundId"] not in round_ids
                    or row["value"] not in (None, 1, 2, 3) or isinstance(row["value"], bool)):
                    raise ValueError("answer references unknown round or invalid value")
                if row["respondentPk"] == row["rateePk"]:
                    raise ValueError("self-ratings are not valid survey exports")
                submitted = datetime.fromisoformat(row["submittedAt"].replace("Z", "+00:00"))
                if submitted.utcoffset() is None:
                    raise ValueError("submittedAt must be timezone-aware")
                if not round_by_id[row["roundId"]]["month"].startswith(str(season_year)):
                    raise ValueError("answer season does not match the requested season")
                identity = tuple(row.get(key) for key in ("roundId", "projectPk", "respondentPk", "respondentRole", "rateePk", "rateeRole", "submittedAt"))
                prior_identity = response_identity.setdefault(row["responseId"], identity)
                if prior_identity != identity:
                    raise ValueError("answer rows for one response disagree on immutable identity")
            payload["rounds"] = sorted(rounds, key=lambda item: item["roundId"])
            payload["responses"] = sorted(rows, key=lambda item: (item["roundId"], item["responseId"], item["questionKey"]))
            keys = [(row["responseId"], row["questionKey"]) for row in payload["responses"]]
            if len(keys) != len(set(keys)):
                raise ValueError("duplicate response/question row")
            return payload
        except (ValueError, KeyError, TypeError) as exc:
            raise PeoplePortalError(f"Invalid People Portal survey export: {exc}") from exc


class GitWorkspace(ConfigurableResource):
    """Owns the lifecycle of the throwaway clone that blame runs against.

    Clones are full, never shallow: ``git blame`` needs the whole history to
    attribute a line, and a truncated history silently reassigns ownership to
    the oldest commit it can see. ``--single-branch`` narrows which refs are
    fetched, not how far back they go, so it is safe here and ``--depth`` is
    not.
    """

    root: str | None = None
    keep_clones: bool = False
    clone_timeout_seconds: float = 900.0
    blame_timeout_seconds: float = 300.0
    # HORIZON_GIT_CLONE_PROTOCOL: "ssh" (default; needs the host's SSH key) or "https"
    # (authenticates with the Gitea API token, sent as a header through git's
    # environment config so it never appears in argv, errors, logs or the clone's remote).
    clone_protocol: str = "ssh"
    https_token: str | None = None

    def clone_source(self, repository: Repository) -> tuple[str, dict[str, str]]:
        protocol = (self.clone_protocol or "ssh").strip().lower()
        if protocol == "ssh":
            if not repository.ssh_url:
                raise GitCommandError(f"{repository.slug} has no ssh_url; set HORIZON_GIT_CLONE_PROTOCOL=https.")
            return repository.ssh_url, {}
        if protocol != "https":
            raise PipelineConfigError("HORIZON_GIT_CLONE_PROTOCOL must be 'ssh' or 'https'.")
        if not repository.clone_url.startswith("https://"):
            raise GitCommandError(f"{repository.slug} has no https clone_url.")
        env = {"GIT_TERMINAL_PROMPT": "0"}
        token = (self.https_token or "").strip()
        if token:
            env.update({"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "http.extraHeader",
                        "GIT_CONFIG_VALUE_0": f"Authorization: token {token}"})
        return repository.clone_url, env

    def resolve_root(self) -> Path:
        """Where clones and captures live.

        Defaults under the system temp directory so a checkout never gains
        untracked multi-megabyte files. Point ``root`` at real storage when
        captures need to outlive a reboot.
        """

        base = Path(self.root) if self.root else Path(tempfile.gettempdir()) / "horizon-workspace"
        base.mkdir(parents=True, exist_ok=True)
        return base

    def capture_path(self, run_id: str, repository: Repository) -> Path:
        """Where one repository's raw blame text lands for one run.

        Run-scoped, because blame is a snapshot of now: two runs of the same
        repo are two different answers and neither may overwrite the other.
        """

        directory = self.resolve_root() / "captures" / _path_safe(run_id)
        directory.mkdir(parents=True, exist_ok=True)
        return directory / f"{_path_safe(repository.slug)}.blame.txt"

    def commit_log_path(self, run_id: str, repository: Repository) -> Path:
        """Raw default-branch history capture beside the blame capture."""
        directory = self.resolve_root() / "captures" / _path_safe(run_id)
        directory.mkdir(parents=True, exist_ok=True)
        return directory / f"{_path_safe(repository.slug)}.log.txt"

    def commit_log(self, clone: Path) -> str:
        """Capture full non-merge history while the full clone is alive."""
        result = run_git([
            "-C", str(clone), "log", "--no-merges", "--no-renames", "--numstat",
            "--date=unix", "--format=%x1e%H%x1f%P%x1f%an%x1f%ae%x1f%at%x1f%cn%x1f%ce%x1f%ct%x1f%s%x1f%(trailers:key=Co-authored-by,valueonly,separator=%x1d)",
        ], timeout=self.blame_timeout_seconds)
        return result.stdout

    @contextmanager
    def clone(self, repository: Repository) -> Iterator[Path]:
        """Clone the default branch into a scratch directory for the duration.

        The suffix keeps two concurrent runs of the same repo from sharing a
        directory; cleanup is in a ``finally`` so a failed blame does not leave
        a multi-gigabyte clone behind.
        """

        clones = self.resolve_root() / "clones"
        clones.mkdir(parents=True, exist_ok=True)
        destination = clones / f"{_path_safe(repository.slug)}-{uuid4().hex[:8]}"

        url, auth_env = self.clone_source(repository)
        try:
            paced_clone(url, lambda: run_git(
                [
                    "clone", "--quiet", "--no-tags", "--single-branch", "--branch",
                    repository.default_branch, url, str(destination),
                ], timeout=self.clone_timeout_seconds, env=auth_env,
            ))
        except Exception:
            shutil.rmtree(destination, ignore_errors=True)
            raise
        try:
            yield destination
        finally:
            if not self.keep_clones:
                shutil.rmtree(destination, ignore_errors=True)

    def head_commit_sha(self, clone: Path) -> str:
        """Return the exact source revision captured, not a moving branch name."""

        result = run_git(
            ["-C", str(clone), "rev-parse", "HEAD"],
            timeout=_LS_FILES_TIMEOUT_SECONDS,
        )
        sha = result.stdout.strip().lower()
        if not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", sha):
            raise GitCommandError("git rev-parse HEAD returned an invalid object ID.")
        return sha

    def list_tracked_files(self, clone: Path) -> list[str]:
        """Every file git tracks, unfiltered.

        No extension allowlist: classification happens after collection (PR 8),
        so that deciding a ``.yml`` file is not "source" never again means
        re-cloning every repository to find out what was thrown away.
        """

        result = run_git(
            ["-C", str(clone), "ls-files", "-z"],
            timeout=_LS_FILES_TIMEOUT_SECONDS,
        )
        return [path for path in result.stdout.split("\0") if path]

    def blame_file(self, clone: Path, path: str) -> str | None:
        """Porcelain blame for one file, or ``None`` if git could not blame it.

        Per-file rather than per-repo: one unblamable file returns None and the
        caller counts it, instead of aborting a capture that is otherwise
        complete. The count is reported, never silently dropped.
        """

        try:
            result = run_git(
                ["-C", str(clone), "blame", *BLAME_FLAGS, "--", path],
                timeout=self.blame_timeout_seconds,
                check=False,
            )
        except GitCommandError:
            return None
        return result.stdout if result.ok else None


def _path_safe(value: str) -> str:
    """Flatten a slug into one filename component."""

    return "".join(char if char.isalnum() or char in "._-" else "_" for char in value)


def _roster_resource(resolved: PipelineSettings) -> ConfigurableResource:
    """People Portal's T3.1 API by default; Authentik directly when HORIZON_ROSTER_SOURCE=authentik."""
    source = (resolved.roster_source or "peopleportal").strip().lower()
    if source == "authentik":
        from .authentik_roster import AuthentikRosterClient  # local import: it subclasses PeoplePortalClient

        return AuthentikRosterClient(authentik_url=resolved.authentik_url,
                                     authentik_token=resolved.authentik_api_token,
                                     include_archived=resolved.include_archived,
                                     sow_dir=resolved.sow_dir,
                                     database_url=resolved.database_url)
    if source != "peopleportal":
        raise PipelineConfigError("HORIZON_ROSTER_SOURCE must be 'peopleportal' or 'authentik'.")
    return PeoplePortalClient(
        base_url=resolved.peopleportal_base_url,
        service_token=resolved.peopleportal_service_token,
        sow_download_hosts=resolved.peopleportal_sow_download_hosts,
    )


def _llm_resource(resolved: PipelineSettings) -> SowBreakdownClient:
    from .llm import llm_config

    config = llm_config(resolved)
    return SowBreakdownClient(api_key=config.api_key or None, model_name=config.model,
                              provider=config.provider, fallback_models=",".join(config.fallback_models),
                              embedding_model=getattr(resolved, "gemini_embedding_model", "") if config.provider == "gemini" else "")


def build_resources(
    settings: PipelineSettings | None = None,
    *,
    stage: str = "pool",
) -> dict[str, ConfigurableResource]:
    """Build the resource map from the environment.

    Missing values are passed through as ``None`` rather than raising, so the
    asset graph always loads; the ``require_*`` accessors on ``PipelineSettings``
    are what fail, at the point a run actually needs the value.
    """

    resolved = settings or get_pipeline_settings()
    if stage == "signals":
        # These objects satisfy the full Definitions resource map without
        # configuring an HTTP or git client. A mistaken stage-2 call fails
        # locally before it can open a connection to an upstream service.
        return {
            "gitea": Stage2ForbiddenResource("Gitea"),
            "authentik": Stage2ForbiddenResource("Authentik"),
            "peopleportal": Stage2ForbiddenResource("People Portal"),
            "workspace": Stage2ForbiddenResource("git"),
            "breakdown_client": _llm_resource(resolved),
            "postgres": PostgresResource(database_url=resolved.database_url,
                                          blame_line_retention_runs=getattr(resolved, "blame_line_retention_runs", 1)),
        }
    return {
        "gitea": GiteaClient(
            base_url=resolved.gitea_url,
            api_token=resolved.gitea_api_token,
            include_archived=resolved.include_archived,
        ),
        "authentik": AuthentikClient(
            base_url=resolved.authentik_url,
            api_token=resolved.authentik_api_token,
        ),
        "peopleportal": _roster_resource(resolved),
        "breakdown_client": _llm_resource(resolved),
        "workspace": GitWorkspace(clone_protocol=resolved.git_clone_protocol,
                                  https_token=resolved.gitea_api_token),
        "postgres": PostgresResource(database_url=resolved.database_url,
                                      blame_line_retention_runs=getattr(resolved, "blame_line_retention_runs", 1)),
    }


@dataclass(frozen=True)
class Stage2ForbiddenResource:
    """A stage-2 resource guard that cannot initialize or reach an upstream."""

    service: str
    stage2_offline: bool = True

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)

        def forbidden(*_args, **_kwargs):
            raise RuntimeError(f"stage 2 may not call {self.service}")

        return forbidden
