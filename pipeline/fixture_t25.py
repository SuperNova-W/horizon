"""Run the actual T2.5 blame graph against disposable local Git and synthetic APIs."""

from __future__ import annotations

import os
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from dagster import DagsterInstance

from .definitions import defs
from .resources import (
    AuthentikRoster,
    AuthentikUser,
    GitWorkspace,
    PullRequestReviewSnapshot,
    Repository,
)
from .storage import PostgresResource


def _git(*args: str, cwd: Path | None = None) -> str:
    result = subprocess.run(
        ["git", *args], cwd=cwd, check=True, capture_output=True, text=True,
        env={**os.environ,
             "GIT_TERMINAL_PROMPT": "0"},
    )
    return result.stdout.strip()


class FixtureAuthentik:
    def __init__(self, roster: AuthentikRoster):
        self.roster = roster

    def get_peopleportal_roster(self) -> AuthentikRoster:
        return self.roster


class FixtureGitea:
    def __init__(self, repository: Repository):
        self.repository = repository

    def get_repository(self, org: str, name: str) -> Repository:
        if (org, name) != (self.repository.org, self.repository.name):
            raise ValueError("fixture only supports its declared repository")
        return self.repository

    def get_pull_request_reviews(self, repository: Repository) -> PullRequestReviewSnapshot:
        return PullRequestReviewSnapshot(repository.org, repository.name, 0, [], datetime.now(timezone.utc))

    def get_pull_request_commits(self, repository: Repository) -> list:
        return []

    def get_pushed_commits(self, repository: Repository) -> list:
        return []


def run_t25_blame_fixture(
    database_url: str,
    *,
    persistent_instance: bool = False,
):
    """Execute real capture, parsing, identity, ownership, persistence, checks and prune assets."""
    organization = f"fixture-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')}"
    repository_name = "t25-blame"
    author_email = "fixture-author@example.test"
    now = datetime.now(timezone.utc)
    with tempfile.TemporaryDirectory(prefix="horizon-t25-git-") as temp:
        root = Path(temp)
        work = root / "work"
        bare = root / "repo.git"
        work.mkdir()
        _git("init", "-b", "main", str(work))
        _git("config", "user.name", "T2.5 Fixture Author", cwd=work)
        _git("config", "user.email", author_email, cwd=work)
        (work / "src").mkdir()
        (work / "src" / "app.py").write_text("def fixture(): return 1\n", encoding="utf-8")
        _git("add", "src/app.py", cwd=work)
        _git("commit", "-m", "Add synthetic fixture source", cwd=work)
        _git("clone", "--bare", "--branch", "main", str(work), str(bare))

        repository = Repository(organization, repository_name, bare.as_uri(), "main")
        roster = AuthentikRoster(
            [AuthentikUser(
                "fixture-t25-pk", "t25-fixture", author_email,
                "T2.5 Fixture Author", True, now,
            )],
            now,
        )
        instance = DagsterInstance.get() if persistent_instance else DagsterInstance.ephemeral()
        job = defs.resolve_job_def("blame_ownership")
        result = job.execute_in_process(
            run_config={
                "ops": {"gitea_repository": {"config": {"org": organization, "repo": repository_name}}}
            },
            resources={
                "gitea": FixtureGitea(repository),
                "authentik": FixtureAuthentik(roster),
                "workspace": GitWorkspace(root=str(root / "workspace")),
                "postgres": PostgresResource(database_url=database_url),
            },
            instance=instance,
            raise_on_error=True,
        )
        return result, organization, repository_name
