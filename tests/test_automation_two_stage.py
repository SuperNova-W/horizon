from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from pipeline.automation import (
    AutomationError,
    _reserve_pool,
    _local_signals_settings,
    build_parser,
    execute_pool,
    preflight,
    validate_settings,
)
from pipeline.projects.assets import (
    SowDocumentRef,
    SowRunConfig,
    _persisted_sow_documents,
    _read_pool_sow_file,
    sow_documents,
)
from pipeline.assets.source import authentik_users
from pipeline.resources import Stage2ForbiddenResource, build_resources


def settings(**overrides):
    return SimpleNamespace(**(dict(
        database_url="local-db", gitea_url=None, gitea_api_token=None, authentik_url=None,
        authentik_api_token=None, peopleportal_base_url=None, peopleportal_service_token=None,
        roster_source="authentik", llm_provider="gemini", gemini_api_key="local-llm",
        anthropic_api_key=None, git_clone_protocol="https", season_type="FALL", season_year=2026,
        gemini_model="gemini-test", gemini_fallback_models="",
    ) | overrides))


def test_stage2_validation_rejects_any_source_settings(monkeypatch):
    monkeypatch.delenv("HORIZON_GITEA_URL", raising=False)
    validate_settings(settings(), "signals")
    monkeypatch.setenv("HORIZON_AUTHENTIK_API_TOKEN", "present")
    with pytest.raises(AutomationError, match="HORIZON_AUTHENTIK_API_TOKEN"):
        validate_settings(settings(), "signals")
    monkeypatch.delenv("HORIZON_AUTHENTIK_API_TOKEN")
    with pytest.raises(AutomationError, match="HORIZON_GITEA_URL"):
        validate_settings(settings(gitea_url="https://source.invalid"), "signals")


def test_local_run_scrubs_pool_secrets_before_signals(monkeypatch):
    monkeypatch.setenv("HORIZON_GITEA_URL", "https://gitea.invalid")
    original = settings(gitea_url="https://gitea.invalid", gitea_api_token="secret")
    isolated = _local_signals_settings(original)
    assert isolated.gitea_url is None
    assert isolated.gitea_api_token is None
    assert "HORIZON_GITEA_URL" not in __import__("os").environ
    validate_settings(isolated, "signals")


def test_stage2_resources_are_local_guards(monkeypatch):
    resources = build_resources(settings(), stage="signals")
    for name in ("authentik", "gitea", "peopleportal", "workspace"):
        assert isinstance(resources[name], Stage2ForbiddenResource)
        with pytest.raises(RuntimeError, match="stage 2 may not call"):
            resources[name].ping()


def test_signals_refuses_when_no_fresh_complete_pool_exists(monkeypatch):
    monkeypatch.setenv("HORIZON_POOL_MAX_AGE_HOURS", "24")

    class Database:
        @contextmanager
        def connect(self):
            yield SimpleNamespace(execute=lambda *_: SimpleNamespace(fetchone=lambda: None))

    with pytest.raises(AutomationError, match="No unconsumed, complete pool"):
        _reserve_pool(Database(), settings())


def test_preflight_pings_sources_without_fetching_roster():
    calls = []

    class Fake:
        def __init__(self, name): self.name = name
        def ping(self): calls.append(self.name)
        def get_peopleportal_roster(self): raise AssertionError("preflight must not fetch rosters")
        def get_projects(self, *_): raise AssertionError("preflight must not fetch project data")

    class Database:
        @contextmanager
        def connect(self):
            yield SimpleNamespace(execute=lambda *_: SimpleNamespace(fetchone=lambda: (1,)))

    preflight(settings(gitea_url="https://gitea.invalid", gitea_api_token="token",
                      authentik_url="https://auth.invalid", authentik_api_token="token"),
              {"postgres": Database(), "authentik": Fake("authentik"),
               "gitea": Fake("gitea"), "peopleportal": Fake("roster source")})
    assert calls == ["authentik", "gitea", "roster source"]


def test_signals_preflight_checks_only_database_and_settings():
    class Database:
        @contextmanager
        def connect(self):
            yield SimpleNamespace(execute=lambda *_: SimpleNamespace(fetchone=lambda: (1,)))

    def forbidden(*_args, **_kwargs):
        raise AssertionError("Signals preflight must not initialize or ping upstream services")

    preflight(settings(), {"postgres": Database(), "authentik": SimpleNamespace(ping=forbidden),
                           "gitea": SimpleNamespace(ping=forbidden),
                           "peopleportal": SimpleNamespace(ping=forbidden)}, stage="signals")


@pytest.mark.parametrize("mode", ["--check", "--pool", "--signals", "--run"])
def test_cli_accepts_all_modes(mode):
    parsed = build_parser().parse_args([mode])
    assert getattr(parsed, mode[2:]) is True


class PoolDatabase:
    def __init__(self, complete=True):
        self.complete = complete
        self.marker_writes = []

    @contextmanager
    def connect(self):
        def execute(sql, params=()):
            if "FROM horizon_gt_features.pipeline_runs" in sql:
                rows = [("org", "one"), ("org", "two")] if self.complete else [("org", "one")]
                return SimpleNamespace(fetchall=lambda: rows)
            if "INSERT INTO horizon_gt_features.pool_runs" in sql:
                self.marker_writes.append((sql, params))
                return SimpleNamespace(fetchone=lambda: ("pool-id",))
            raise AssertionError(f"Unexpected database statement: {sql}")
        yield SimpleNamespace(execute=execute)

    def read_project_repositories(self, *_):
        return [("org", "one"), ("org", "two")]


@pytest.mark.parametrize("complete", [True, False])
def test_pool_marker_is_written_only_after_all_repositories_complete(monkeypatch, complete):
    from pipeline import automation

    calls = []

    def fake_job(_defs, _resources, _instance, name, config, phase, tags):
        calls.append((name, phase, config, tags))
        return SimpleNamespace(run_id=f"{phase}-{len(calls)}")

    monkeypatch.setattr(automation, "_run_job", fake_job)
    monkeypatch.setattr(automation, "_http_summary", lambda: None)
    database = PoolDatabase(complete)
    if complete:
        result = execute_pool(object(), database, object(), settings())
        assert result["pool_run_id"] == "pool-id"
        assert len(database.marker_writes) == 1
        assert len([item for item in calls if item[1] == "repository"]) == 2
    else:
        with pytest.raises(AutomationError, match="complete source manifests"):
            execute_pool(object(), database, object(), settings())
        assert database.marker_writes == []


def test_pool_fetches_and_persists_full_roster_once(monkeypatch):
    from pipeline import automation

    class Database(PoolDatabase):
        roster_writes = []
        def write_authentik_roster_snapshot(self, run_id, roster):
            self.roster_writes.append((run_id, roster))

    class Authentik:
        calls = 0
        def get_peopleportal_roster(self):
            self.calls += 1
            return "fake-roster"

    def fake_job(_defs, _resources, _instance, _name, _config, phase, _tags):
        return SimpleNamespace(run_id=f"{phase}-run")

    monkeypatch.setattr(automation, "_run_job", fake_job)
    monkeypatch.setattr(automation, "_http_summary", lambda: None)
    database, authentik = Database(), Authentik()
    execute_pool(object(), database, object(), settings(),
                 {"authentik": authentik, "postgres": database})
    assert authentik.calls == 1
    assert database.roster_writes == [("sources-run", "fake-roster")]


def test_repository_roster_asset_reads_the_pool_snapshot_without_authentik():
    timestamp = datetime(2026, 12, 5, tzinfo=timezone.utc)

    class Database:
        @contextmanager
        def connect(self):
            yield SimpleNamespace(execute=lambda *_: SimpleNamespace(fetchall=lambda: [
                ("user-1", "engineer", "e@example.invalid", "Engineer", True, timestamp),
            ]))

    class Context:
        run = SimpleNamespace(run_id="repo-run", tags={"horizon/source_run_id": "sources-run"})
        def add_output_metadata(self, *_): pass

    class Authentik:
        def get_peopleportal_roster(self): raise AssertionError("repository must reuse its pool snapshot")

    roster = authentik_users.op.compute_fn.decorated_fn(Context(), Authentik(), Database())
    assert len(roster.users) == 1
    assert roster.users[0].authentik_user_pk == "user-1"


def test_stage2_sow_assets_read_only_the_persisted_database():
    timestamp = datetime(2026, 12, 5, tzinfo=timezone.utc)
    reference = ("sow-1", "project-1", "FALL", 2026, "scope.pdf", "application/pdf",
                 "a" * 64, "importer", timestamp)
    statements = []

    class Database:
        @contextmanager
        def connect(self):
            def execute(sql, params=()):
                statements.append(sql)
                if "sow_documents" in sql:
                    return SimpleNamespace(fetchall=lambda: [reference])
                return SimpleNamespace(fetchone=lambda: (b"persisted pdf",))
            yield SimpleNamespace(execute=execute)

    class Context:
        run = SimpleNamespace(run_id="signals-run", tags={})
        def add_output_metadata(self, *_): pass
        class log:
            warning = staticmethod(lambda *_: None)

    class ExplodingSource(Stage2ForbiddenResource):
        def get_sows(self, *_): raise AssertionError("Signals must not call People Portal")
        def download_sow(self, *_): raise AssertionError("Signals must not download from People Portal")

    database = Database()
    refs = sow_documents.op.compute_fn.decorated_fn(
        Context(), SowRunConfig(season_type="FALL", season_year=2026),
        ExplodingSource("People Portal"), database)
    assert refs == [SowDocumentRef(*reference)]
    assert _persisted_sow_documents(database, "FALL", 2026) == [reference]
    assert _read_pool_sow_file(database, "project-1", "FALL", 2026, "a" * 64) == b"persisted pdf"
    assert any("sow_documents" in sql for sql in statements)
    assert any("sow_files" in sql and "horizon_gt_features.projects" in sql for sql in statements)


def test_local_run_mode_runs_pool_then_signals(monkeypatch):
    """--run (local only) chains the two stages and returns every phase record."""
    import sys
    from contextlib import nullcontext

    from pipeline import automation, config, resources as resources_module

    order = []
    monkeypatch.setattr(sys, "argv", ["automation", "--run"])
    monkeypatch.setattr(config, "get_pipeline_settings", lambda: settings())
    monkeypatch.setattr(resources_module, "build_resources", lambda _s, stage: {"postgres": object(), "stage": stage})
    monkeypatch.setattr(automation, "preflight", lambda *_a, **_k: order.append("preflight"))
    monkeypatch.setattr(automation, "_local_signals_settings", lambda s: s)
    monkeypatch.setattr(automation, "execute_pool",
                        lambda *_a, **_k: order.append("pool") or {"pool_run_id": "p"})
    monkeypatch.setattr(automation, "execute_signals",
                        lambda *_a, **_k: order.append("signals") or [{"phase": "projects"}, {"phase": "ranking"}])
    monkeypatch.setitem(sys.modules, "pipeline.definitions", SimpleNamespace(defs=object()))
    import dagster
    monkeypatch.setattr(dagster.DagsterInstance, "ephemeral", staticmethod(lambda: nullcontext(object())))
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)

    assert automation.main() == 0
    assert order == ["preflight", "pool", "preflight", "signals"]
