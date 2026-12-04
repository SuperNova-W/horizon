"""Run the existing all-club Dagster phases on a short-lived GitHub runner."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import os
from pathlib import Path

from .automation_schedule import RUN_ZONE


class AutomationError(RuntimeError):
    """A safe, actionable scheduler error, without credentials or source payloads."""


def validate_settings(settings) -> None:
    source = (settings.roster_source or "peopleportal").strip().lower()
    if source not in {"peopleportal", "authentik"}:
        raise AutomationError("HORIZON_ROSTER_SOURCE must be 'peopleportal' or 'authentik'.")
    required = {
        "HORIZON_DATABASE_URL": settings.database_url,
        "HORIZON_GITEA_URL": settings.gitea_url,
        "HORIZON_GITEA_API_TOKEN": settings.gitea_api_token,
        # Repository identity resolution still reads the full onboarded roster.
        "GEMINI_API_KEY" if settings.llm_provider == "gemini" else "ANTHROPIC_API_KEY":
            settings.gemini_api_key if settings.llm_provider == "gemini" else settings.anthropic_api_key,
    }
    if source == "authentik":
        required.update({"HORIZON_AUTHENTIK_URL": settings.authentik_url,
                         "HORIZON_AUTHENTIK_API_TOKEN": settings.authentik_api_token})
    else:
        required.update({"HORIZON_AUTHENTIK_URL": settings.authentik_url,
                         "HORIZON_AUTHENTIK_API_TOKEN": settings.authentik_api_token,
                         "HORIZON_PEOPLEPORTAL_BASE_URL": settings.peopleportal_base_url,
                         "HORIZON_PEOPLEPORTAL_SERVICE_TOKEN": settings.peopleportal_service_token})
    missing = sorted(name for name, value in required.items() if not (value or "").strip())
    if missing:
        raise AutomationError("Configure GitHub Actions settings: " + ", ".join(missing))
    if settings.git_clone_protocol != "https":
        raise AutomationError("Scheduled runs require HORIZON_GIT_CLONE_PROTOCOL=https.")
    if settings.season_type not in {"FALL", "SPRING"} or not 2000 <= (settings.season_year or 0) <= 2200:
        raise AutomationError("Configure HORIZON_SEASON_TYPE and HORIZON_SEASON_YEAR.")


def preflight(settings, resources) -> None:
    """Validate real source contracts and database access before the first write."""
    import httpx

    validate_settings(settings)
    client_name = "Authentik" if (settings.roster_source or "peopleportal").strip().lower() == "authentik" else "People Portal"
    checks = {
        "database": lambda: _check_database(resources["postgres"]),
        "Authentik roster": resources["authentik"].get_peopleportal_roster,
        f"{client_name} projects": lambda: resources["peopleportal"].get_projects(settings.season_type, settings.season_year),
        "Database SOW export" if client_name == "Authentik" else "People Portal SOW export": lambda: resources["peopleportal"].get_sows(settings.season_type, settings.season_year),
        f"{client_name} survey export": lambda: resources["peopleportal"].get_survey_responses(settings.season_type, settings.season_year),
    }
    failures = []
    for name, check in checks.items():
        try:
            check()
            print(f"Preflight: {name} OK", flush=True)
        except Exception as error:
            failures.append(f"{name} ({type(error).__name__})")
    try:
        response = httpx.get(settings.gitea_url.rstrip("/") + "/api/v1/user",
                             headers={"Authorization": "token " + settings.gitea_api_token}, timeout=20)
        response.raise_for_status()
        print("Preflight: Gitea OK", flush=True)
    except Exception as error:
        failures.append(f"Gitea ({type(error).__name__})")
    if failures:
        raise AutomationError("Preflight failed before any pipeline writes: " + "; ".join(failures))


def _check_database(postgres) -> None:
    with postgres.connect() as connection:
        connection.execute("SELECT 1").fetchone()


def execute_pipeline(definitions, postgres, instance, settings) -> list[dict]:
    """Reuse sources -> every repository -> projects -> rankings, without a daemon.

    ERROR checks and missing logical publications fail the workflow. WARN checks
    retain the pipeline's existing treatment of unresolved identities.
    """
    season = {"season_type": settings.season_type, "season_year": settings.season_year}
    stamp = datetime.now(timezone.utc)
    iso = stamp.astimezone(RUN_ZONE).isocalendar()
    tags = {"horizon/week": f"{iso.year}-W{iso.week:02d}",
            "horizon/season": f"{settings.season_type}-{settings.season_year}",
            "horizon/trigger": "github-actions"}
    records = []

    def execute(name, config, phase, extra=None):
        print(f"Starting pipeline phase: {phase}", flush=True)
        job = definitions.resolve_job_def(name)
        selection = None
        if name == "blame_ownership":
            # Scheduled refreshes preserve existing live rows; retention remains a separate operation.
            selection = sorted((key for key in job.asset_layer.executable_asset_keys
                                if key.path[-1] != "prune_blame_lines"), key=lambda key: key.to_user_string())
        result = job.execute_in_process(
            instance=instance, run_config=config, tags={**tags, "horizon/phase": phase, **(extra or {})},
            asset_selection=selection, raise_on_error=False)
        if not result.success:
            raise AutomationError(f"Pipeline phase {phase} failed; later phases were not started.")
        errors = [check for check in result.get_asset_check_evaluations()
                  if not check.passed and check.severity.value == "ERROR"
                  # This source check intentionally runs before repository fanout.
                  # Check current-run completion below, after every repo has run.
                  and not (name == "weekly_sources" and check.check_name == "expected_repository_pipeline_freshness")]
        if errors:
            raise AutomationError(f"Pipeline phase {phase} failed {len(errors)} ERROR integrity check(s).")
        records.append({"phase": phase, "run_id": result.run_id})
        return result

    source = execute("weekly_sources", {}, "sources")
    repositories = postgres.read_project_repositories(settings.season_type, settings.season_year)
    if not repositories:
        raise AutomationError("Source ingestion returned no repositories; publication was not started.")
    repository_runs = []
    for org, repo in repositories:
        result = execute("blame_ownership", {"ops": {"gitea_repository": {"config": {"org": org, "repo": repo}}}},
                         "repository", {"horizon/repository": f"{org}/{repo}", "horizon/source_run_id": source.run_id})
        repository_runs.append(result.run_id)
    with postgres.connect() as connection:
        complete = connection.execute("""SELECT organization,repository FROM horizon_gt_features.pipeline_runs
            WHERE run_id=ANY(%s) AND status='complete' AND completed_at<=CURRENT_TIMESTAMP""",
            (repository_runs,)).fetchall()
    if sorted(complete) != sorted(repositories):
        raise AutomationError("Current repository executions do not have complete source manifests; publication was not started.")
    projects = execute("weekly_projects", {"ops": {"horizon_projects__project_run": {"config": season}}},
                       "projects", {"horizon/source_run_id": source.run_id})
    available, project_id, status = postgres.read_project_run_for_executions(
        [projects.run_id], settings.season_type, settings.season_year)
    if not available or not project_id or status != "published":
        raise AutomationError("Project phase did not publish its business run; ranking was not started.")
    available, published_id = postgres.read_project_publication_for_run(
        project_id, settings.season_type, settings.season_year)
    if not available or published_id != project_id:
        raise AutomationError("Project publication ledger does not match this execution.")
    ranking = execute("weekly_ranking", {"ops": {"ranking_run": {"config": season}}}, "ranking",
                      {"horizon/source_run_id": source.run_id})
    with postgres.connect() as connection:
        published = connection.execute("""SELECT r.ranking_run_id FROM horizon_ranking.ranking_runs r
            JOIN horizon_api.publication_runs p ON p.domain='ranking' AND p.run_id=r.ranking_run_id::text
                AND p.season_type=r.season_type AND p.season_year=r.season_year AND p.as_of=r.as_of
            WHERE r.dagster_run_id=%s AND r.status='published' AND r.project_run_id=%s
              AND r.season_type=%s AND r.season_year=%s""",
            (ranking.run_id, project_id, settings.season_type, settings.season_year)).fetchone()
    if published is None:
        raise AutomationError("Ranking phase did not publish a ranking linked to this project publication.")
    return records


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="Read-only credential and source checks.")
    mode.add_argument("--run", action="store_true", help="Run and publish the complete pipeline.")
    args = parser.parse_args()
    try:
        from .config import get_pipeline_settings
        from .resources import build_resources
        settings = get_pipeline_settings()
        validate_settings(settings)
        resources = build_resources(settings)
        preflight(settings, resources)
        if args.check:
            print("All scheduled pipeline prerequisites passed; no data was written.")
            return 0
        from dagster import DagsterInstance
        from .definitions import defs
        with DagsterInstance.ephemeral() as instance:
            records = execute_pipeline(defs, resources["postgres"], instance, settings)
        if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
            Path(summary).write_text("## Horizon pipeline published\n\n"
                + f"Completed {len(records)} phases for {settings.season_type}-{settings.season_year}.\n",
                encoding="utf-8")
        print("Project and ranking publications completed.")
        return 0
    except AutomationError as error:
        print(str(error), flush=True)
        return 1
    except Exception as error:
        # Source payloads and credential-bearing exceptions stay out of Actions output.
        print(f"Pipeline setup failed ({type(error).__name__}); check the configured Actions settings.", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
