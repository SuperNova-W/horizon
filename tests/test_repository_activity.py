"""Source completeness and project aggregation for the dashboard activity cards."""
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from pipeline.projects.activity import aggregate_activity
from pipeline.resources import GiteaClient
from project_source_fixtures import page, use_transport


def test_gitea_activity_pages_issues_and_compares_branch_commits(monkeypatch):
    compared = []

    def handler(request):
        path = request.url.path
        if path.endswith('/issues'):
            assert request.url.params['state'] == 'open'
            assert request.url.params['type'] == 'issues'
            if request.url.params['page'] == '1':
                return page([{'number': 1, 'state': 'open'}], 2, 1, next_page=2)
            return page([{'number': 2, 'state': 'open'}], 2, 2)
        if path.endswith('/branches'):
            return page([{'name': name, 'commit': {'id': sha * 40}}
                         for name, sha in [('main', 'a'), ('feature/slash', 'b'),
                                           ('behind', 'c'), ('same', 'a')]], 4, 1)
        if '/compare/' in path:
            compared.append(path.split('/compare/')[1])
            return httpx.Response(200, json={'total_commits': 3 if path.endswith('b' * 40) else 0})
        raise AssertionError(path)

    use_transport(monkeypatch, handler)
    result = GiteaClient(base_url='https://git.example').get_repository_activity('org', 'app', 'main')
    assert result == {'open_issues': 2, 'branches_ahead': 1}
    assert compared == ['a' * 40 + '...' + 'b' * 40, 'a' * 40 + '...' + 'c' * 40]


@pytest.mark.parametrize('bad_issues', [True, False])
def test_unavailable_activity_is_null_independently(monkeypatch, bad_issues):
    def handler(request):
        if request.url.path.endswith('/issues'):
            return page([{'number': 1, 'state': 'open'}], 2, 1) if bad_issues else page([], 0, 1)
        if request.url.path.endswith('/branches'):
            return page([{'name': 'main', 'commit': {'id': 'a' * 40}},
                         {'name': 'feature', 'commit': {'id': 'b' * 40}}], 2, 1)
        return httpx.Response(200, json={'total_commits': 1}) if bad_issues else httpx.Response(403)

    use_transport(monkeypatch, handler)
    result = GiteaClient(base_url='https://git.example').get_repository_activity('org', 'app', 'main')
    assert result == ({'open_issues': None, 'branches_ahead': 1} if bad_issues
                      else {'open_issues': 0, 'branches_ahead': None})


def test_activity_aggregates_repositories_without_hiding_missing_counts():
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    first = {'retrieved_at': now, 'open_prs': 2, 'oldest_open_pr_at': now - timedelta(days=8, hours=12),
             'branches_ahead': 1, 'open_issues': 3}
    second = {**first, 'open_prs': 1, 'oldest_open_pr_at': now - timedelta(days=2),
              'branches_ahead': 0, 'open_issues': None}
    repos = [('org', 'one'), ('org', 'two')]
    result = aggregate_activity(repos, dict(zip(repos, [first, second])))
    assert result == {'openPrs': 3, 'oldestPrDays': 8, 'branchesAhead': 1,
                      'openIssues': None, 'sourceAsOf': now.isoformat().replace('+00:00', 'Z')}
    assert aggregate_activity(repos, {repos[0]: first}) == dict.fromkeys(result)
    assert aggregate_activity([], {}) == {'openPrs': 0, 'oldestPrDays': None,
        'branchesAhead': 0, 'openIssues': 0, 'sourceAsOf': None}
    assert aggregate_activity([repos[0]], {repos[0]: {**first, 'open_prs': 0,
        'oldest_open_pr_at': None}})['oldestPrDays'] is None
