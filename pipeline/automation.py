"""Run the Horizon pipeline as a source pool and an isolated signals phase."""
from __future__ import annotations

import argparse
from copy import copy
from datetime import datetime, timezone
import json
import os
from pathlib import Path

from .automation_schedule import RUN_ZONE


class AutomationError(RuntimeError):
    """A safe, actionable scheduler error, without credentials or source payloads."""


_UPSTREAM_ENV = (
    "HORIZON_GITEA_URL", "PHI_GITEA_URL", "GITEA_URL", "HORIZON_GITEA_API_TOKEN",
    "PHI_GITEA_API_TOKEN", "GITEA_API_TOKEN", "HORIZON_AUTHENTIK_URL",
    "PEOPLEPORTAL_AUTHENTIK_ENDPOINT", "AUTHENTIK_URL", "HORIZON_AUTHENTIK_API_TOKEN",
    "PEOPLEPORTAL_AUTHENTIK_TOKEN", "AUTHENTIK_API_TOKEN", "HORIZON_PEOPLEPORTAL_BASE_URL",
    "PEOPLEPORTAL_BASE_URL", "PEOPLEPORTAL_URL", "HORIZON_PEOPLEPORTAL_SERVICE_TOKEN",
    "HORIZON_SERVICE_TOKEN", "PEOPLEPORTAL_SERVICE_TOKEN", "HORIZON_SOW_DOWNLOAD_HOSTS",
)
_UPSTREAM_SETTING_FIELDS = {
    "gitea_url": None,
    "gitea_api_token": None,
    "authentik_url": None,
    "authentik_api_token": None,
    "peopleportal_base_url": None,
    "peopleportal_service_token": None,
    "peopleportal_sow_download_hosts": None,
    "sow_dir": None,
}


def _local_signals_settings(settings):
    """Drop source credentials before the local convenience path enters signals."""
    for name in _UPSTREAM_ENV:
        os.environ.pop(name, None)
    if hasattr(settings, "model_copy"):
        return settings.model_copy(update=_UPSTREAM_SETTING_FIELDS)
    isolated = copy(settings)
    for name, value in _UPSTREAM_SETTING_FIELDS.items():
        setattr(isolated, name, value)
    return isolated


def validate_settings(settings, stage: str = "pool") -> None:
    source = (settings.roster_source or "peopleportal").strip().lower()
    if source not in {"peopleportal", "authentik"}:
        raise AutomationError("HORIZON_ROSTER_SOURCE must be 'peopleportal' or 'authentik'.")
    llm_key = settings.gemini_api_key if settings.llm_provider == "gemini" else settings.anthropic_api_key
    llm_name = "GEMINI_API_KEY" if settings.llm_provider == "gemini" else "ANTHROPIC_API_KEY"
    required = {"HORIZON_DATABASE_URL": settings.database_url}
    if stage == "signals":
        required[llm_name] = llm_key
        present = [name for name in _UPSTREAM_ENV if os.environ.get(name, "").strip()]
        present += [name for name, value in (
            ("HORIZON_GITEA_URL", settings.gitea_url), ("HORIZON_GITEA_API_TOKEN", settings.gitea_api_token),
            ("HORIZON_AUTHENTIK_URL", settings.authentik_url),
            ("HORIZON_AUTHENTIK_API_TOKEN", settings.authentik_api_token),
            ("HORIZON_PEOPLEPORTAL_BASE_URL", settings.peopleportal_base_url),
            ("HORIZON_PEOPLEPORTAL_SERVICE_TOKEN", settings.peopleportal_service_token),
        ) if (value or "").strip()]
        if present:
            raise AutomationError("Stage 2 environment contains forbidden upstream settings: "
                                  + ", ".join(sorted(set(present))))
    else:
        required.update({"HORIZON_GITEA_URL": settings.gitea_url,
                         "HORIZON_GITEA_API_TOKEN": settings.gitea_api_token,
                         "HORIZON_AUTHENTIK_URL": settings.authentik_url,
                         "HORIZON_AUTHENTIK_API_TOKEN": settings.authentik_api_token})
        if source == "peopleportal":
            required.update({"HORIZON_PEOPLEPORTAL_BASE_URL": settings.peopleportal_base_url,
                             "HORIZON_PEOPLEPORTAL_SERVICE_TOKEN": settings.peopleportal_service_token})
        if settings.git_clone_protocol != "https":
            raise AutomationError("Pool runs require HORIZON_GIT_CLONE_PROTOCOL=https.")
    missing = sorted(name for name, value in required.items() if not (value or "").strip())
    if missing:
        raise AutomationError("Configure pipeline settings: " + ", ".join(missing))
    if settings.season_type not in {"FALL", "SPRING"} or not 2000 <= (settings.season_year or 0) <= 2200:
        raise AutomationError("Configure HORIZON_SEASON_TYPE and HORIZON_SEASON_YEAR.")


def preflight(settings, resources, stage: str = "pool") -> None:
    """Check only connectivity and credentials; never fetch full source payloads."""
    validate_settings(settings, stage)
    checks = {"database": lambda: _check_database(resources["postgres"])}
    if stage == "pool":
        checks.update({"Authentik": lambda: resources["authentik"].ping(),
                       "Gitea": lambda: resources["gitea"].ping(),
                       "roster source": lambda: resources["peopleportal"].ping()})
    for name, check in checks.items():
        try:
            check()
            print(f"Preflight: {name} OK", flush=True)
        except Exception as error:
            from .safe_http import UpstreamProtectionAbort, UpstreamUnhealthy
            import httpx

            if name != "database" and isinstance(
                error, (UpstreamProtectionAbort, UpstreamUnhealthy, httpx.TimeoutException, httpx.NetworkError)
            ):
                raise UpstreamUnhealthy(name) from error
            raise AutomationError(
                f"{stage.capitalize()} preflight failed before pipeline writes: "
                f"{name} ({type(error).__name__})"
            ) from error


def _check_database(postgres) -> None:
    with postgres.connect() as connection:
        connection.execute("SELECT 1").fetchone()


def _http_summary() -> str | None:
    try:
        from .safe_http import stats_summary
    except ImportError:
        return None
    try:
        summary = stats_summary()
        print(summary, flush=True)
        return str(summary)
    except Exception:
        print("HTTP request stats unavailable.", flush=True)
        return None


def _run_job(definitions, resources, instance, name, config, phase, tags):
    print(f"Starting pipeline phase: {phase}", flush=True)
    job = definitions.resolve_job_def(name)
    if name == "blame_ownership":
        # Subset before executing: passing asset_selection together with resources to
        # execute_in_process makes Dagster rebuild the job against the resources bound in
        # Definitions, which do not match these by reference and fail the run.
        job = job.get_subset(asset_selection={key for key in job.asset_layer.executable_asset_keys
                                              if key.path[-1] != "prune_blame_lines"})
    result = job.execute_in_process(instance=instance, run_config=config,
                                    tags={**tags, "horizon/phase": phase},
                                    resources=resources, raise_on_error=True)
    if not result.success:
        raise AutomationError(f"Pipeline phase {phase} failed; later phases were not started.")
    errors = [check for check in result.get_asset_check_evaluations()
              if not check.passed and check.severity.value == "ERROR"
              and not (name == "weekly_sources" and check.check_name == "expected_repository_pipeline_freshness")]
    if errors:
        raise AutomationError(f"Pipeline phase {phase} failed {len(errors)} ERROR integrity check(s).")
    return result


def execute_pool(definitions, postgres, instance, settings, resources=None) -> dict:
    """Fetch the source snapshot and all repository evidence, then mark it complete."""
    stamp = datetime.now(timezone.utc)
    iso = stamp.astimezone(RUN_ZONE).isocalendar()
    tags = {"horizon/week": f"{iso.year}-W{iso.week:02d}",
            "horizon/season": f"{settings.season_type}-{settings.season_year}",
            "horizon/trigger": "github-actions"}
    source = _run_job(definitions, resources, instance, "weekly_sources", {}, "sources", tags)
    if resources is not None:
        # Fetch the complete identity roster once for this pool. Every
        # repository run reuses this source-run snapshot from Supabase.
        roster = resources["authentik"].get_peopleportal_roster()
        resources["postgres"].write_authentik_roster_snapshot(source.run_id, roster)
    repositories = postgres.read_project_repositories(settings.season_type, settings.season_year)
    if not repositories:
        raise AutomationError("Source ingestion returned no repositories; pool was not marked complete.")
    repository_runs = []
    for org, repo in repositories:
        result = _run_job(definitions, resources, instance, "blame_ownership",
                          {"ops": {"gitea_repository": {"config": {"org": org, "repo": repo}}}},
                          "repository", {**tags, "horizon/repository": f"{org}/{repo}",
                                          "horizon/source_run_id": source.run_id})
        repository_runs.append(result.run_id)
    with postgres.connect() as connection:
        complete = connection.execute("""SELECT organization,repository FROM horizon_gt_features.pipeline_runs
            WHERE run_id=ANY(%s) AND status='complete' AND completed_at<=CURRENT_TIMESTAMP""",
            (repository_runs,)).fetchall()
    if sorted(complete) != sorted(repositories):
        raise AutomationError("Current repository executions lack complete source manifests; pool was not marked complete.")
    request_stats = _http_summary()
    with postgres.connect() as connection:
        marker = connection.execute("""INSERT INTO horizon_gt_features.pool_runs
            (season_type,season_year,source_dagster_run_id,repository_run_ids,started_at,completed_at,status,request_stats)
            VALUES (%s,%s,%s,%s,%s,CURRENT_TIMESTAMP,'complete',%s)
            RETURNING pool_run_id""", (settings.season_type, settings.season_year, source.run_id,
                                         json.dumps(repository_runs), stamp,
                                         json.dumps({"summary": request_stats} if request_stats else {}))).fetchone()
    return {"pool_run_id": str(marker[0]), "source_run_id": source.run_id,
            "repository_run_ids": repository_runs}


def _reserve_pool(postgres, settings) -> dict:
    try:
        max_age = int(os.environ.get("HORIZON_POOL_MAX_AGE_HOURS", "24"))
    except ValueError as exc:
        raise AutomationError("HORIZON_POOL_MAX_AGE_HOURS must be a positive integer.") from exc
    if max_age < 1:
        raise AutomationError("HORIZON_POOL_MAX_AGE_HOURS must be a positive integer.")
    with postgres.connect() as connection:
        row = connection.execute("""SELECT p.pool_run_id,p.source_dagster_run_id
            FROM horizon_gt_features.pool_runs p
            WHERE p.season_type=%s AND p.season_year=%s AND p.status='complete'
              AND p.completed_at >= CURRENT_TIMESTAMP - (%s * INTERVAL '1 hour')
              AND NOT EXISTS (SELECT 1 FROM horizon_gt_features.pool_consumptions c
                              WHERE c.pool_run_id=p.pool_run_id AND c.status='complete')
            ORDER BY p.completed_at DESC,p.pool_run_id DESC LIMIT 1""",
            (settings.season_type, settings.season_year, max_age)).fetchone()
        if row is None:
            raise AutomationError("No unconsumed, complete pool is available for this season within the age limit.")
        connection.execute("""INSERT INTO horizon_gt_features.pool_consumptions
            (pool_run_id,signals_dagster_run_id,status) VALUES (%s,%s,'running')
            ON CONFLICT (pool_run_id) DO UPDATE SET signals_dagster_run_id=EXCLUDED.signals_dagster_run_id,
              started_at=CURRENT_TIMESTAMP,completed_at=NULL,status='running'""", (row[0], "pending"))
    return {"pool_run_id": str(row[0]), "source_run_id": row[1]}


def execute_signals(definitions, postgres, instance, settings, resources=None) -> list[dict]:
    """Consume a fresh pool and calculate/publish solely from persisted data plus an LLM."""
    if resources is None:
        from .resources import build_resources
        resources = build_resources(settings, stage="signals")
    pool = _reserve_pool(postgres, settings)
    tags = {"horizon/source_run_id": pool["source_run_id"], "horizon/pool_run_id": pool["pool_run_id"]}
    records = []
    try:
        projects = _run_job(definitions, resources, instance, "weekly_projects",
                            {"ops": {"horizon_projects__project_run": {"config": {
                                "season_type": settings.season_type, "season_year": settings.season_year}}}},
                            "projects", tags)
        with postgres.connect() as connection:
            connection.execute("UPDATE horizon_gt_features.pool_consumptions SET signals_dagster_run_id=%s WHERE pool_run_id=%s",
                               (projects.run_id, pool["pool_run_id"]))
        available, project_id, status = postgres.read_project_run_for_executions(
            [projects.run_id], settings.season_type, settings.season_year)
        if not available or not project_id or status != "published":
            raise AutomationError("Project phase did not publish its business run; ranking was not started.")
        available, published_id = postgres.read_project_publication_for_run(
            project_id, settings.season_type, settings.season_year)
        if not available or published_id != project_id:
            raise AutomationError("Project publication ledger does not match this execution.")
        records.append({"phase": "projects", "run_id": projects.run_id})
        ranking = _run_job(definitions, resources, instance, "weekly_ranking",
                           {"ops": {"ranking_run": {"config": {"season_type": settings.season_type,
                                                                   "season_year": settings.season_year}}}},
                           "ranking", tags)
        with postgres.connect() as connection:
            published = connection.execute("""SELECT r.ranking_run_id FROM horizon_ranking.ranking_runs r
                JOIN horizon_api.publication_runs p ON p.domain='ranking' AND p.run_id=r.ranking_run_id::text
                    AND p.season_type=r.season_type AND p.season_year=r.season_year AND p.as_of=r.as_of
                WHERE r.dagster_run_id=%s AND r.status='published' AND r.project_run_id=%s
                  AND r.season_type=%s AND r.season_year=%s""",
                (ranking.run_id, project_id, settings.season_type, settings.season_year)).fetchone()
        if published is None:
            raise AutomationError("Ranking phase did not publish a ranking linked to this project publication.")
        records.append({"phase": "ranking", "run_id": ranking.run_id})
        with postgres.connect() as connection:
            connection.execute("UPDATE horizon_gt_features.pool_consumptions SET status='complete',completed_at=CURRENT_TIMESTAMP WHERE pool_run_id=%s",
                               (pool["pool_run_id"],))
        return records
    except Exception:
        with postgres.connect() as connection:
            connection.execute("UPDATE horizon_gt_features.pool_consumptions SET status='failed',completed_at=NULL WHERE pool_run_id=%s",
                               (pool["pool_run_id"],))
        raise
    finally:
        _http_summary()


def execute_pipeline(definitions, postgres, instance, settings, resources=None) -> list[dict]:
    """Local convenience path: run both stages in one process."""
    if resources is None:
        from .resources import build_resources
        resources = build_resources(settings)
    pool_resources = resources
    pool = execute_pool(definitions, postgres, instance, settings, pool_resources)
    # The local convenience mode still uses the offline resources in stage 2.
    from .resources import build_resources
    signal_settings = _local_signals_settings(settings)
    signals_resources = build_resources(signal_settings, stage="signals")
    # execute_signals expects a fresh marker and reads the source-run id from it.
    signals = execute_signals(definitions, postgres, instance, signal_settings, signals_resources)
    return [{"phase": "pool", "run_id": pool["pool_run_id"]}, *signals]


def _delete_old_runs(instance) -> None:
    from .data_flow.data import delete_old_runs
    try:
        delete_old_runs(instance, days=90)
    except Exception as error:  # Old history is never a reason to fail a finished run.
        print(f"Old run history was not deleted ({type(error).__name__}).", flush=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="Read-only connectivity and credential checks.")
    mode.add_argument("--pool", action="store_true", help="Fetch and persist upstream source data.")
    mode.add_argument("--signals", action="store_true", help="Calculate and publish from a complete pool.")
    mode.add_argument("--run", action="store_true", help="Run pool then signals locally in one process.")
    return parser


def main() -> int:
    try:
        args = build_parser().parse_args()
        from .config import get_pipeline_settings
        from .resources import build_resources
        settings = get_pipeline_settings()
        stage = "signals" if args.signals else "pool"
        resources = build_resources(settings, stage=stage)
        preflight(settings, resources, "signals" if args.signals else "pool")
        if args.check:
            _http_summary()
            print("All pipeline prerequisites passed; no data was written.")
            return 0
        from dagster import DagsterInstance
        if args.signals:
            os.environ["HORIZON_PIPELINE_STAGE"] = "signals"
        from .definitions import defs
        # With DAGSTER_HOME set, runs are kept and can be read in the Dagster UI (docs/data-flow.md).
        keep = bool(os.environ.get("DAGSTER_HOME"))
        with DagsterInstance.get() if keep else DagsterInstance.ephemeral() as instance:
            if args.signals:
                records = execute_signals(defs, resources["postgres"], instance, settings, resources)
            elif args.pool:
                records = [execute_pool(defs, resources["postgres"], instance, settings, resources)]
            else:
                records = [execute_pool(defs, resources["postgres"], instance, settings, resources)]
                signal_settings = _local_signals_settings(settings)
                signal_resources = build_resources(signal_settings, stage="signals")
                preflight(signal_settings, signal_resources, stage="signals")
                records += execute_signals(defs, signal_resources["postgres"], instance,
                                           signal_settings, signal_resources)
            if keep:
                _delete_old_runs(instance)
        if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
            Path(summary).write_text("## Horizon pipeline completed\n\n"
                + f"Completed {len(records)} phase records for {settings.season_type}-{settings.season_year}.\n",
                encoding="utf-8")
        print("Pipeline phase completed.")
        return 0
    except Exception as error:
        from .safe_http import UpstreamProtectionAbort, UpstreamUnhealthy

        cause = _wrapped_exception(error)
        if isinstance(cause, UpstreamUnhealthy):
            line = f"Skipped: upstream unhealthy ({cause.service})"
            print(line, flush=True)
            if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
                Path(summary).write_text(line + "\n", encoding="utf-8")
            return 78
        if isinstance(cause, UpstreamProtectionAbort):
            print(f"Stopped: upstream protection ({cause})", flush=True)
            _http_summary()
            return 1
        if isinstance(error, AutomationError):
            print(str(error), flush=True)
            return 1
        print(f"Pipeline setup failed ({type(error).__name__}); check the configured Actions settings.", flush=True)
        return 1


def _wrapped_exception(error: BaseException) -> BaseException:
    """Find an original source exception wrapped by Dagster's execution error."""
    seen: set[int] = set()
    pending = [error]
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if type(current).__name__ in {"UpstreamProtectionAbort", "UpstreamUnhealthy"}:
            return current
        pending.extend(item for item in (current.__cause__, current.__context__) if item is not None)
        original = getattr(current, "original_exc_info", None)
        if isinstance(original, tuple) and len(original) > 1 and isinstance(original[1], BaseException):
            pending.append(original[1])
    return error


if __name__ == "__main__":
    raise SystemExit(main())
