"""Run the actual blame/ownership graph twice against local Git and Postgres."""
from __future__ import annotations

import os
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from dagster import DagsterInstance
from psycopg import connect

from .definitions import defs
from .fixture_t25 import FixtureAuthentik, FixtureGitea
from .resources import AuthentikRoster, AuthentikUser, GitWorkspace, Repository
from .storage import PostgresResource


def _git(*args: str, cwd: Path | None = None) -> str:
    result = subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True,
                           env={**os.environ, "GIT_TERMINAL_PROMPT": "0"})
    return result.stdout.strip()


def run_t26_history_fixture(database_url: str, *, persistent_instance: bool = True) -> dict:
    organization, repo_name = f"fixture-{uuid4().hex[:10]}", "t26-history"
    author_email, coauthor_email = "t26-author@example.test", "t26-coauthor@example.test"
    now = datetime.now(timezone.utc)
    with tempfile.TemporaryDirectory(prefix="horizon-t26-git-") as temp:
        root = Path(temp); work = root / "work"; bare = root / "repo.git"; work.mkdir()
        _git("init", "-b", "main", str(work))
        _git("config", "user.name", "T2.6 Fixture Author", cwd=work)
        _git("config", "user.email", author_email, cwd=work)
        (work / "src").mkdir(); (work / "src" / "app.py").write_text("value = 1\n", encoding="utf-8")
        _git("add", "src/app.py", cwd=work)
        _git("commit", "-m", "Initial fixture", "-m", f"Co-authored-by: Fixture Coauthor <{coauthor_email}>", cwd=work)
        original = _git("rev-parse", "HEAD", cwd=work)
        _git("clone", "--bare", "--branch", "main", str(work), str(bare))
        repository = Repository(organization, repo_name, bare.as_uri(), "main")
        roster = AuthentikRoster([
            AuthentikUser("t26-author", "t26-author", author_email, "Fixture Author", True, now),
            AuthentikUser("t26-coauthor", "t26-coauthor", coauthor_email, "Fixture Coauthor", True, now),
        ], now)
        instance = DagsterInstance.get() if persistent_instance else DagsterInstance.ephemeral()
        job = defs.resolve_job_def("blame_ownership")
        workspace = GitWorkspace(root=str(root / "workspace"))
        resources = {"gitea": FixtureGitea(repository), "authentik": FixtureAuthentik(roster),
                     "workspace": workspace, "postgres": PostgresResource(database_url=database_url)}
        config = {"ops": {"gitea_repository": {"config": {"org": organization, "repo": repo_name}}}}
        first = job.execute_in_process(run_config=config, resources=resources, instance=instance, raise_on_error=True)
        first_log = workspace.commit_log_path(first.run_id, repository)
        assert first_log.is_file() and first_log.read_text(encoding="utf-8").count("\x1e") == 1
        assert not list((root / "workspace" / "clones").iterdir())
        _git("checkout", "--orphan", "replacement", cwd=work)
        _git("rm", "-rf", "--cached", ".", cwd=work)
        with (work / "src" / "app.py").open("w", encoding="utf-8") as handle: handle.write("value = 2\n")
        _git("add", "src/app.py", cwd=work)
        _git("commit", "-m", "Force-pushed replacement", "-m", f"Co-authored-by: Fixture Coauthor <{coauthor_email}>", cwd=work)
        current = _git("rev-parse", "HEAD", cwd=work)
        _git("push", "--force", bare.as_uri(), "HEAD:main", cwd=work)
        second = job.execute_in_process(run_config=config, resources=resources, instance=instance, raise_on_error=True)
        check_results = {result.check_name: result.passed for result in second.get_asset_check_evaluations()}
        assert check_results.get("commit_log_parses_completely") is True, check_results
        assert check_results.get("blame_summary_commits_in_history") is True, check_results
        with connect(database_url) as connection:
            old = connection.execute("SELECT on_default_branch FROM horizon_gt_features.git_commits WHERE organization=%s AND repository=%s AND commit_sha=%s", (organization, repo_name, original)).fetchone()
            new = connection.execute("SELECT on_default_branch,last_seen_run_id FROM horizon_gt_features.git_commits WHERE organization=%s AND repository=%s AND commit_sha=%s", (organization, repo_name, current)).fetchone()
            coauthors = connection.execute("SELECT count(*) FROM horizon_gt_features.git_commit_coauthors WHERE organization=%s AND repository=%s AND commit_sha=%s", (organization, repo_name, current)).fetchone()[0]
            assert old == (False,), old
            assert new and new[0] is True and new[1] == second.run_id, new
            assert coauthors == 1, coauthors
            counts = connection.execute("SELECT status,persisted_counts FROM horizon_gt_features.pipeline_runs WHERE run_id=%s", (second.run_id,)).fetchone()
            assert counts and counts[0] == "complete"
        return {"organization": organization, "repository": repo_name, "first_run_id": first.run_id,
                "second_run_id": second.run_id, "force_pushed_sha": original, "current_sha": current,
                "current_coauthor_rows": coauthors, "manifest": "complete",
                "checks": check_results}
