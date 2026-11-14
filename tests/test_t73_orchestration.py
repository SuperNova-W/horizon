from datetime import datetime, timedelta, timezone

from dagster import (AssetSelection, DagsterInstance, DagsterRunStatus, ScheduleEvaluationContext,
                     build_sensor_context, define_asset_job)

from pipeline.definitions import defs, weekly_sources_schedule
from pipeline.monitoring import project_dispatch_ready, weekly_ranking_should_launch
from pipeline.sensors import (repository_fanout_batch, weekly_projects_sensor,
                              weekly_ranking_sensor, weekly_repository_fanout_sensor,
                              make_weekly_projects_sensor, make_weekly_ranking_sensor)
from pipeline.assets.persistence import feature_store_schema


def test_weekly_schedule_has_sunday_local_cron_and_tags_iso_week():
    schedule = defs.get_repository_def().schedule_defs[0]
    assert schedule.cron_schedule == "59 23 * * 0"
    assert schedule.execution_timezone == "America/New_York"
    run = weekly_sources_schedule.evaluate_tick(ScheduleEvaluationContext(
        instance_ref=None,
        scheduled_execution_time=datetime(2026, 11, 15, 23, 59, tzinfo=timezone(timedelta(hours=-5))),
    )).run_requests[0]
    assert run.tags["horizon/week"] == "2026-W46"
    assert run.tags["horizon/season"] == "FALL-2026"


def test_fanout_reserves_active_slots_across_polls_and_deduplicates():
    repos = {("club", f"repo{i}") for i in range(5)}
    first = repository_fanout_batch(repos, set(), set())
    assert len(first) == 4
    second = repository_fanout_batch(repos, {f"{o}/{r}" for o, r in first[:3]},
                                     {f"{o}/{r}" for o, r in first})
    assert second == [("club", "repo4")]
    assert repository_fanout_batch(repos, {"club/repo4"},
                                   {f"{o}/{r}" for o, r in first} | {"club/repo4"}) == []


def test_projects_wait_for_active_runs_but_allow_terminal_failure_or_fresh_absence():
    now = datetime.now(timezone.utc)
    expected = {"club/a", "club/b"}
    fresh = {"club/b": now - timedelta(days=1)}
    assert project_dispatch_ready(expected, {"club/a"}, {"club/a"}, fresh, now)[0] is False
    # A terminal failed run is terminal and does not block project dispatch.
    assert project_dispatch_ready(expected, expected, set(), {}, now) == (True, None)
    # An absent run can fall back to an independently fresh complete run.
    assert project_dispatch_ready(expected, {"club/a"}, set(), fresh, now) == (True, None)
    assert project_dispatch_ready(expected, {"club/a"}, set(), {}, now)[0] is False


def test_ranking_contract_fires_after_success_and_failure():
    assert weekly_ranking_should_launch("SUCCESS")
    assert weekly_ranking_should_launch("FAILURE")
    assert not weekly_ranking_should_launch("STARTED")


class _FakePostgres:
    def __init__(self, repositories, fresh=None, logical_failure=False):
        self.repositories = repositories
        self.fresh = fresh or {}
        self.logical_failure = logical_failure

    def read_project_repositories(self, season_type, season_year):
        return self.repositories

    def read_latest_completed_pipeline_times(self, repositories):
        return self.fresh

    def read_project_run_status(self, run_id):
        return True, "failed" if self.logical_failure else "complete"

    def read_project_publication(self, season_type, season_year):
        return True, "published-previous"

    def connect(self):
        from contextlib import contextmanager
        @contextmanager
        def connection():
            class QueryResult:
                def __init__(self, row): self.row = row
                def fetchone(self): return self.row
            class Connection:
                def execute(self, query, params=None):
                    if "to_regclass" in query: return QueryResult((True,))
                    return QueryResult(("failed" if self_outer.logical_failure else "complete",))
            self_outer = self
            yield Connection()
        return connection()


def _create_run(instance, repository, job_name, status, tags):
    return instance.create_run(
        job_name=job_name, run_id=None, run_config={}, status=status, tags=tags,
        root_run_id=None, parent_run_id=None, step_keys_to_execute=None,
        execution_plan_snapshot=None, job_snapshot=None, parent_job_snapshot=None,
        asset_selection=None, asset_check_selection=None, resolved_op_selection=None,
        op_selection=None, remote_job_origin=None, job_code_origin=None,
        asset_graph=repository.asset_graph,
    )


def test_registered_fanout_sensor_caps_actual_run_requests_across_ticks():
    repository = defs.get_repository_def()
    instance = DagsterInstance.ephemeral()
    repos = [("club", f"repo{i}") for i in range(5)]
    try:
        _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                    {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
        ctx = build_sensor_context(instance=instance, definitions=defs,
                                   resources={"postgres": _FakePostgres(repos)})
        first_result = weekly_repository_fanout_sensor.evaluate_tick(ctx)
        first = first_result.run_requests
        assert len(first) == 4
        assert all(req.tags["horizon/week"] == "2026-W46" for req in first)
        assert all(req.run_key.startswith("2026-W46:FALL-2026:") for req in first)
        # Cursor reservations also cover the interval before Dagster persists runs.
        reserved_ctx = build_sensor_context(instance=instance, definitions=defs, cursor=first_result.cursor,
            resources={"postgres": _FakePostgres(repos)})
        assert weekly_repository_fanout_sensor.evaluate_tick(reserved_ctx).run_requests == []
        # Simulate the daemon materializing four pending reservations.
        pending_runs = [_create_run(instance, repository, req.job_name, DagsterRunStatus.NOT_STARTED,
                                    req.tags) for req in first]
        second = weekly_repository_fanout_sensor.evaluate_tick(ctx).run_requests
        assert second == []
        instance.report_run_failed(pending_runs[0])
        next_tick = weekly_repository_fanout_sensor.evaluate_tick(ctx).run_requests
        assert len(next_tick) == 1 and next_tick[0].tags["horizon/repository"] == "club/repo4"
    finally:
        instance.dispose()


def test_fanout_old_reservations_are_released_when_source_runs_finish():
    repository = defs.get_repository_def()
    instance = DagsterInstance.ephemeral()
    repos = [("club", f"repo{i}") for i in range(5)]
    try:
        _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                    {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
        context = build_sensor_context(instance=instance, definitions=defs,
            resources={"postgres": _FakePostgres(repos)})
        initial = weekly_repository_fanout_sensor.evaluate_tick(context)
        assert len(initial.run_requests) == 4
        _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                    {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
        newer = build_sensor_context(instance=instance, definitions=defs, cursor=initial.cursor,
            resources={"postgres": _FakePostgres(repos)})
        newer_tick = weekly_repository_fanout_sensor.evaluate_tick(newer)
        assert newer_tick.run_requests == []
        # Materialize and finish A after B has completed. A's reservations must
        # be released, not copied into B's per-source cursor entry.
        old_runs = [_create_run(instance, repository, req.job_name, DagsterRunStatus.NOT_STARTED,
                                req.tags) for req in initial.run_requests]
        for run in old_runs:
            instance.report_run_failed(run)
        retry = build_sensor_context(instance=instance, definitions=defs, cursor=newer_tick.cursor,
            resources={"postgres": _FakePostgres(repos)})
        launched = weekly_repository_fanout_sensor.evaluate_tick(retry).run_requests
        assert len(launched) == 4
        assert all(req.tags["horizon/source_run_id"] != old_runs[0].tags["horizon/source_run_id"]
                   for req in launched)
    finally:
        instance.dispose()


def test_fanout_older_source_reservations_consume_cross_cycle_capacity():
    repository = defs.get_repository_def()
    instance = DagsterInstance.ephemeral()
    repos = [("club", f"repo{i}") for i in range(5)]
    try:
        _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                    {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
        context = build_sensor_context(instance=instance, definitions=defs,
            resources={"postgres": _FakePostgres(repos)})
        source_a = weekly_repository_fanout_sensor.evaluate_tick(context)
        _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                    {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
        context_b = build_sensor_context(instance=instance, definitions=defs, cursor=source_a.cursor,
            resources={"postgres": _FakePostgres(repos)})
        assert weekly_repository_fanout_sensor.evaluate_tick(context_b).run_requests == []
    finally:
        instance.dispose()


def test_registered_projects_sensor_waits_for_active_even_when_fresh_then_skips_missing_stage():
    repository = defs.get_repository_def()
    instance = DagsterInstance.ephemeral()
    now = datetime.now(timezone.utc)
    try:
        source = _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                             {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
        fresh = {"club/repo": now - timedelta(days=1)}
        postgres = _FakePostgres([("club", "repo")], fresh)
        ctx = build_sensor_context(instance=instance, definitions=defs, resources={"postgres": postgres})
        _create_run(instance, repository, "blame_ownership", DagsterRunStatus.STARTED,
                    {"horizon/repository": "club/repo", "horizon/phase": "repository",
                     "horizon/source_run_id": source.run_id})
        waiting = weekly_projects_sensor.evaluate_tick(ctx).skip_message
        assert "still active" in waiting
        # A terminal failure satisfies dispatch ordering; downstream project job
        # remains unavailable until the real T5 assets are registered.
        active = next(run for run in instance.get_runs() if run.job_name == "blame_ownership")
        instance.report_run_failed(active)
        result = weekly_projects_sensor.evaluate_tick(ctx).skip_message
        assert "cannot launch until T5" in result
    finally:
        instance.dispose()


def test_registered_ranking_sensor_observes_project_success_and_failure():
    repository = defs.get_repository_def()
    for status, label in ((DagsterRunStatus.SUCCESS, "success"), (DagsterRunStatus.FAILURE, "failure")):
        instance = DagsterInstance.ephemeral()
        try:
            _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                        {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
            _create_run(instance, repository, "weekly_projects", status,
                        {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
            ctx = build_sensor_context(instance=instance, definitions=defs, resources={"postgres": _FakePostgres([])})
            result = weekly_ranking_sensor.evaluate_tick(ctx).skip_message
            assert f"weekly_projects {label} observed" in result
        finally:
            instance.dispose()


def test_fixture_project_job_sensor_emits_real_run_request_when_gate_ready():
    projects_job = define_asset_job("weekly_projects", selection=AssetSelection.assets(feature_store_schema))
    sensor_def = make_weekly_projects_sensor(projects_job)
    repository = defs.get_repository_def()
    instance = DagsterInstance.ephemeral()
    now = datetime.now(timezone.utc)
    try:
        _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                    {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
        ctx = build_sensor_context(instance=instance, definitions=defs,
            resources={"postgres": _FakePostgres([("club", "repo")], {"club/repo": now})})
        result = sensor_def.evaluate_tick(ctx)
        assert len(result.run_requests) == 1
        request = result.run_requests[0]
        assert request.job_name == "weekly_projects"
        assert request.run_key.startswith("2026-W46:FALL-2026:projects:")
    finally:
        instance.dispose()


def test_fixture_ranking_sensor_emits_request_for_success_failure_and_logical_failure():
    ranking_job = define_asset_job("weekly_ranking", selection=AssetSelection.assets(feature_store_schema))
    sensor_def = make_weekly_ranking_sensor(ranking_job)
    repository = defs.get_repository_def()
    cases = ((DagsterRunStatus.SUCCESS, False, "false"),
             (DagsterRunStatus.FAILURE, False, "true"),
             (DagsterRunStatus.SUCCESS, True, "true"))
    for status, logical_failure, expected_fallback in cases:
        instance = DagsterInstance.ephemeral()
        try:
            _create_run(instance, repository, "weekly_sources", DagsterRunStatus.SUCCESS,
                        {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
            project = _create_run(instance, repository, "weekly_projects", status,
                {"horizon/week": "2026-W46", "horizon/season": "FALL-2026"})
            ctx = build_sensor_context(instance=instance, definitions=defs,
                resources={"postgres": _FakePostgres([], logical_failure=logical_failure)})
            result = sensor_def.evaluate_tick(ctx)
            assert len(result.run_requests) == 1
            request = result.run_requests[0]
            assert request.job_name == "weekly_ranking"
            assert request.tags["horizon/project_run_id"] == "published-previous"
            assert request.tags["horizon/project_trigger_run_id"] == project.run_id
            assert request.tags["horizon/project_fallback"] == expected_fallback
        finally:
            instance.dispose()
