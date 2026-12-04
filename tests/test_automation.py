"""Scheduler boundaries and publication gates; no external API calls or live writes."""
from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace

from dagster import AssetKey
import pytest

from pipeline.automation import AutomationError, execute_pipeline, validate_settings
from pipeline.automation_schedule import is_due, scheduled_date


@pytest.mark.parametrize('stamp,expected', [
    ('2026-12-03T23:59:00-05:00', False),
    ('2026-12-07T23:58:59-05:00', False),
    ('2026-12-07T23:59:00-05:00', True),
    ('2026-12-08T00:03:00-05:00', True),  # delayed Actions delivery past midnight
    ('2026-12-08T23:59:00-05:00', False),
    ('2026-12-31T23:59:00-05:00', True),
    ('2027-01-01T23:59:00-05:00', False),
    ('2027-01-04T23:59:00-05:00', True),  # no month-boundary reset
    ('2027-03-13T23:59:00-05:00', True),
    ('2027-03-17T23:59:00-04:00', True),  # New York clock survives DST
])
def test_four_day_calendar(stamp, expected):
    assert is_due(datetime.fromisoformat(stamp)) is expected


def test_calendar_rejects_an_ambiguous_clock():
    with pytest.raises(ValueError):
        scheduled_date(datetime(2026, 12, 7))


def settings(**overrides):
    return SimpleNamespace(**(dict(database_url='configured', gitea_url='https://git.example',
        gitea_api_token='configured', authentik_url='https://auth.example', authentik_api_token='configured',
        peopleportal_base_url='https://portal.example', peopleportal_service_token='configured',
        llm_provider='gemini', gemini_api_key='configured', anthropic_api_key=None,
        roster_source='peopleportal', git_clone_protocol='https', season_type='FALL', season_year=2026) | overrides))


def test_missing_credentials_name_settings_without_echoing_values():
    with pytest.raises(AutomationError, match='HORIZON_PEOPLEPORTAL_SERVICE_TOKEN') as error:
        validate_settings(settings(peopleportal_service_token=None, database_url='private-value'))
    assert 'private-value' not in str(error.value)
    validate_settings(settings(roster_source='authentik', peopleportal_base_url=None,
                              peopleportal_service_token=None))
    with pytest.raises(AutomationError, match="peopleportal.*authentik"):
        validate_settings(settings(roster_source='invalid'))


def test_preflight_uses_authentik_client_without_people_portal(monkeypatch):
    from pipeline import automation
    calls = []
    class Sources:
        def get_peopleportal_roster(self): calls.append('authentik roster')
    class Client:
        def get_projects(self, *args): calls.append('projects')
        def get_sows(self, *args): calls.append('sows')
        def get_survey_responses(self, *args): calls.append('surveys')
    class DB:
        @contextmanager
        def connect(self): yield SimpleNamespace(execute=lambda *args: SimpleNamespace(fetchone=lambda: (1,)))
    def fake_get(*args, **kwargs):
        return SimpleNamespace(status_code=200, raise_for_status=lambda: None)
    monkeypatch.setattr('httpx.get', fake_get)
    s = settings(roster_source='authentik', peopleportal_base_url=None, peopleportal_service_token=None)
    automation.preflight(s, {'postgres': DB(), 'authentik': Sources(), 'peopleportal': Client()})
    assert calls == ['authentik roster', 'projects', 'sows', 'surveys']


class Store:
    def __init__(self, status='published', ranking=True, complete=True):
        self.status, self.ranking, self.complete = status, ranking, complete
    def read_project_repositories(self, *args):
        return [('org', 'one'), ('org', 'two')]
    def read_project_run_for_executions(self, *args):
        return True, 'project-run', self.status
    def read_project_publication_for_run(self, *args):
        return True, 'project-run'
    @contextmanager
    def connect(self):
        yield SimpleNamespace(execute=lambda *args: SimpleNamespace(
            fetchone=lambda: ('ranking-run',) if self.ranking else None,
            fetchall=lambda: self.read_project_repositories() if self.complete else []))


class Definitions:
    def __init__(self, failed=None, severity=None):
        self.failed, self.severity, self.calls = failed, severity, []
    def resolve_job_def(self, name):
        def execute(**kwargs):
            self.calls.append((name, kwargs))
            checks = [SimpleNamespace(passed=False, check_name='integrity',
                       severity=SimpleNamespace(value=self.severity))] if self.severity else []
            if name == 'weekly_sources' and self.severity is None:
                checks = [SimpleNamespace(passed=False, check_name='expected_repository_pipeline_freshness',
                                          severity=SimpleNamespace(value='ERROR'))]
            return SimpleNamespace(success=name != self.failed, run_id=name + '-id',
                                   get_asset_check_evaluations=lambda: checks)
        return SimpleNamespace(execute_in_process=execute, asset_layer=SimpleNamespace(
            executable_asset_keys={AssetKey(['horizon_gt_features', name])
                                   for name in ('blame_capture', 'prune_blame_lines')}))


def test_every_repository_precedes_publications_and_warning_checks_do_not_block():
    definitions = Definitions(severity='WARN')
    execute_pipeline(definitions, Store(), object(), settings())
    assert [name for name, _ in definitions.calls] == [
        'weekly_sources', 'blame_ownership', 'blame_ownership', 'weekly_projects', 'weekly_ranking']
    repos = [config for name, config in definitions.calls if name == 'blame_ownership']
    assert [config['run_config']['ops']['gitea_repository']['config']['repo'] for config in repos] == ['one', 'two']
    assert all(key.path[-1] != 'prune_blame_lines' for config in repos for key in config['asset_selection'])


@pytest.mark.parametrize('failure', ['weekly_sources', 'blame_ownership', 'weekly_projects'])
def test_failed_stage_stops_later_publication(failure):
    definitions = Definitions(failed=failure)
    with pytest.raises(AutomationError):
        execute_pipeline(definitions, Store(), object(), settings())
    assert definitions.calls[-1][0] == failure
    assert 'weekly_ranking' not in [name for name, _ in definitions.calls]


def test_error_checks_and_logical_failures_cannot_report_success():
    definitions = Definitions(severity='ERROR')
    with pytest.raises(AutomationError, match='ERROR integrity'):
        execute_pipeline(definitions, Store(), object(), settings())
    assert len(definitions.calls) == 1
    definitions = Definitions()
    with pytest.raises(AutomationError, match='did not publish its business run'):
        execute_pipeline(definitions, Store(status='failed'), object(), settings())
    assert definitions.calls[-1][0] == 'weekly_projects'
    with pytest.raises(AutomationError, match='Ranking phase did not publish'):
        execute_pipeline(Definitions(), Store(ranking=False), object(), settings())
    definitions = Definitions()
    with pytest.raises(AutomationError, match='complete source manifests'):
        execute_pipeline(definitions, Store(complete=False), object(), settings())
    assert definitions.calls[-1][0] == 'blame_ownership'
