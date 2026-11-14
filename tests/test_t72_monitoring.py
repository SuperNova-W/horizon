from datetime import datetime, timedelta, timezone
from dagster import Backoff, AssetKey, DagsterEvent, DagsterEventType, DagsterInstance, build_run_status_sensor_context, job, op

from pipeline.monitoring import (
    SOURCE_RETRY_POLICY,
    format_failure_message,
    format_logical_failure,
    is_fresh,
    project_run_gate,
    apply_project_run_gate,
    survey_source_timestamp,
    sow_source_timestamp,
    complete_pipeline_run_manifest,
)
from pipeline.definitions import defs
from pipeline.sensors import horizon_run_failure_sensor, notify_logical_failure


AS_OF = datetime(2026, 11, 14, tzinfo=timezone.utc)


def test_source_retry_policy_is_three_exponential_attempts():
    assert SOURCE_RETRY_POLICY.max_retries == 3
    assert SOURCE_RETRY_POLICY.delay == 30
    assert SOURCE_RETRY_POLICY.backoff == Backoff.EXPONENTIAL
    asset_defs = defs.get_repository_def().assets_defs_by_key
    network_assets = (
        AssetKey("gitea_repository"), AssetKey("authentik_users"),
        AssetKey(["horizon_gt_features", "peopleportal_projects"]),
        AssetKey(["horizon_gt_features", "project_repositories"]),
        AssetKey(["horizon_gt_features", "gitea_pull_requests"]),
        AssetKey("gitea_pull_request_reviews"), AssetKey("gitea_pull_request_commits"),
    )
    for key in network_assets:
        assert asset_defs[key].node_def.retry_policy == SOURCE_RETRY_POLICY


def test_failure_sensor_formats_run_and_redacts_identity_and_credentials():
    message = format_failure_message(
        job="blame_ownership",
        step="gitea_repository",
        error="token=secret Bearer abc foo@example.test https://user:pass@host/path\nmore",
        run_url="http://localhost:3000/runs/run-1",
        repository="org/repo",
    )
    assert "Job: blame_ownership" in message
    assert "Failed step: gitea_repository" in message
    assert "Repository: org/repo" in message
    assert "Error: token: details redacted" in message
    assert "foo@example.test" not in message
    assert "secret" not in message and "user:pass" not in message
    assert message.endswith("Run: http://localhost:3000/runs/run-1")


def test_logical_failed_publication_also_formats_an_alert():
    message = format_logical_failure(
        kind="project", name="proj-a", reason="survey source missing, stale, or future-dated",
        run_url="http://localhost:3000/runs/run-2", repository="org/repo",
    )
    assert "Job: project_failed_proj-a" in message
    assert "Failed step: publication_gate" in message
    assert "survey source missing, stale, or future-dated" in message


@op
def _failed_fixture_step():
    raise RuntimeError("safe category first line\nprivate second line")


@job
def _failed_fixture_job():
    _failed_fixture_step()


def test_real_failed_run_sensor_uses_step_event_and_stub_webhook(monkeypatch):
    import pipeline.sensors as sensors

    seen = []

    class Response:
        def raise_for_status(self):
            return None

    def fake_post(url, *, json, timeout):
        seen.append((url, json, timeout))
        return Response()

    monkeypatch.setenv("HORIZON_SLACK_WEBHOOK_URL", "https://stub.invalid/webhook")
    monkeypatch.setenv("DAGSTER_WEBSERVER_URL", "http://dagster.test")
    monkeypatch.setattr(sensors.httpx, "post", fake_post)
    with DagsterInstance.ephemeral() as instance:
        result = _failed_fixture_job.execute_in_process(
            instance=instance, raise_on_error=False,
            tags={"horizon/repository": "org/repo"},
        )
        assert not result.success
        dagster_run = instance.get_run_by_id(result.run_id)
        failed_event = DagsterEvent(
            DagsterEventType.RUN_FAILURE.value,
            job_name=dagster_run.job_name,
            message="Run failed",
        )
        context = build_run_status_sensor_context(
            sensor_name="horizon_run_failure_sensor", dagster_event=failed_event,
            dagster_instance=instance, dagster_run=dagster_run,
        )
        outcome = horizon_run_failure_sensor._run_status_sensor_fn(context)
    assert outcome is None
    assert len(seen) == 1
    alert = seen[0][1]["text"]
    assert "Job: _failed_fixture_job" in alert
    assert "Failed step: _failed_fixture_step" in alert
    assert "Error: RuntimeError: details redacted" in alert
    assert "private second line" not in alert
    assert alert.endswith(f"Run: http://dagster.test/runs/{result.run_id}")


def test_logical_failure_uses_stub_webhook(monkeypatch):
    import pipeline.sensors as sensors

    seen = []

    class Response:
        def raise_for_status(self):
            return None

    def fake_post(url, *, json, timeout):
        seen.append((url, json, timeout))
        return Response()

    monkeypatch.setattr(sensors.httpx, "post", fake_post)
    assert notify_logical_failure(
        kind="ranking", name="weekly_ranking", reason="project run failed",
        run_url="http://local/runs/3", webhook_url="https://stub.invalid/webhook",
    )
    assert len(seen) == 1
    assert "Job: ranking_failed_weekly_ranking" in seen[0][1]["text"]
    assert "project run failed" in seen[0][1]["text"]


def test_project_run_gate_uses_exact_window_and_fails_closed_contract_fixtures():
    assert is_fresh(AS_OF - timedelta(days=8), AS_OF)
    assert not is_fresh(AS_OF - timedelta(days=8, seconds=1), AS_OF)
    assert not is_fresh(AS_OF + timedelta(seconds=1), AS_OF)
    common = dict(
        project_source_at=AS_OF,
        pull_requests_source_at=AS_OF,
        survey_source_at=AS_OF,
        sow_source_at=AS_OF,
        repositories={("org", "repo")},
        completed_pipeline_runs={("org", "repo"): AS_OF},
        as_of=AS_OF,
    )
    # Exact local T3.4/T5.3/T4.1 contracts are opt-in; absent publishers never
    # silently produce a successful production run.
    assert project_run_gate(**common).status == "failed"
    assert project_run_gate(**common).reason == "survey source contract unavailable"
    ready = project_run_gate(**common, survey_contract_available=True,
                             sow_contract_available=True)
    # The current pull-request manifest can be empty (0 PR rows) and still be complete.
    assert (ready.status, ready.reason) == ("allowed", None)
    assert project_run_gate(
        **{**common, "pull_request_manifest_complete": False},
        survey_contract_available=True, sow_contract_available=True,
    ).reason == "pull request source manifest incomplete"
    assert project_run_gate(
        **{**common, "completed_pipeline_runs": {}},
        survey_contract_available=True, sow_contract_available=True,
    ).reason == "complete pipeline run missing for org/repo"
    assert project_run_gate(
        **{**common, "project_source_at": None},
        survey_contract_available=True, sow_contract_available=True,
    ).reason == "project source missing, stale, or future-dated"
    assert project_run_gate(
        **{**common, "survey_source_at": AS_OF - timedelta(days=9)},
        survey_contract_available=True, sow_contract_available=True,
    ).reason == "survey source missing, stale, or future-dated"
    assert project_run_gate(
        **{**common, "sow_source_at": AS_OF + timedelta(seconds=1)},
        survey_contract_available=True, sow_contract_available=True,
    ).reason == "SOW source missing, stale, or future-dated"
    # A complete empty PR fetch is valid.
    assert project_run_gate(
        **{**common, "repositories": set()},
        survey_contract_available=True, sow_contract_available=True,
    ).reason == "project repository manifest is empty"
    assert project_run_gate(
        **{**common, "completed_pipeline_runs": {("org", "repo"): AS_OF + timedelta(seconds=1)}},
        survey_contract_available=True, sow_contract_available=True,
    ).reason == "complete pipeline run stale or future-dated for org/repo"


def test_failed_project_gate_updates_only_contract_adapter_and_alerts(monkeypatch):
    import pipeline.sensors as sensors

    decision = project_run_gate(
        project_source_at=None, pull_requests_source_at=AS_OF,
        survey_source_at=AS_OF, sow_source_at=AS_OF,
        repositories={("org", "repo")}, completed_pipeline_runs={}, as_of=AS_OF,
    )
    writes = []
    alerts = []
    monkeypatch.setattr(sensors.httpx, "post", lambda *args, **kwargs: type(
        "Response", (), {"raise_for_status": lambda self: None}
    )())
    applied = apply_project_run_gate(
        decision,
        lambda status, reason: writes.append((status, reason)),
        alert_failure=lambda reason: alerts.append(sensors.notify_logical_failure(
            kind="project", name="fixture-project", reason=reason,
            run_url="http://localhost:3000/runs/fixture", webhook_url="https://stub.invalid/webhook",
        )),
    )
    assert applied.status == "failed"
    assert writes == [("failed", "project source missing, stale, or future-dated")]
    assert alerts == [True]

    # The named fixture adapter performs an actual failed-state write in local PG
    # tests; production project_runs publisher is not present in this branch.
    assert hasattr(sensors, "notify_logical_failure")


def test_exact_t34_t53_and_t2_contract_fixtures_filter_season_project_and_status():
    # These rows model the named local contract tables only; no production tables
    # or calculation outputs are created by T7.2.
    rounds = [
        {"round_id": "fall-1", "season_type": "FALL", "season_year": 2026,
         "retrieved_at": AS_OF - timedelta(days=1)},
        {"round_id": "spring-1", "season_type": "SPRING", "season_year": 2026,
         "retrieved_at": AS_OF},
    ]
    answers = [
        {"response_id": "r1", "round_id": "fall-1", "retrieved_at": AS_OF},
        # This newer answer must not make FALL look fresh: season is on round.
        {"response_id": "r2", "round_id": "spring-1", "retrieved_at": AS_OF},
    ]
    assert survey_source_timestamp(
        rounds, answers, season_type="FALL", season_year=2026,
    ) == AS_OF
    assert survey_source_timestamp(
        [], [], season_type="FALL", season_year=2026,
    ) is None

    sow_docs = [
        {"sow_id": "s1", "project_pk": "project-a", "season_type": "FALL",
         "season_year": 2026, "retrieved_at": AS_OF - timedelta(days=1)},
        {"sow_id": "s2", "project_pk": "project-b", "season_type": "FALL",
         "season_year": 2026, "retrieved_at": AS_OF},
    ]
    assert sow_source_timestamp(
        sow_docs, project_pk="project-a", season_type="FALL", season_year=2026,
    ) == AS_OF - timedelta(days=1)
    assert sow_source_timestamp(
        sow_docs, project_pk="missing", season_type="FALL", season_year=2026,
    ) is None

    repos = {("org", "repo")}
    runs = [
        {"organization": "org", "repository": "repo", "status": "failed",
         "completed_at": AS_OF},
        {"organization": "org", "repository": "repo", "status": "complete",
         "completed_at": AS_OF + timedelta(seconds=1)},
        {"organization": "org", "repository": "repo", "status": "complete",
         "completed_at": AS_OF - timedelta(days=1)},
    ]
    assert complete_pipeline_run_manifest(repos, runs, AS_OF) == {
        ("org", "repo"): AS_OF - timedelta(days=1)
    }


def test_sensor_is_registered_without_activating_a_webhook():
    repo = defs.get_repository_def()
    assert horizon_run_failure_sensor in repo.sensor_defs
    assert AssetKey("gitea_repository") in defs.resolve_all_asset_keys()
    checks = defs.get_repository_def().asset_checks_defs_by_key
    assert any(key.name == "project_source_freshness" for key in checks)
    assert any(key.name == "pull_request_source_freshness" for key in checks)
