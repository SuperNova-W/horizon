"""Real source persistence and as-of snapshot selection against disposable PostgreSQL."""
import os
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest

from pipeline.projects.activity import freeze_project_activity
from pipeline.storage import PostgresResource
from test_project_sources_db import _fixture


@pytest.mark.skipif(not os.getenv('HORIZON_TEST_DATABASE_URL'), reason='requires disposable PostgreSQL')
def test_source_activity_is_persisted_and_never_replaced_by_future_or_partial_sources(request):
    url = os.environ['HORIZON_TEST_DATABASE_URL']
    store = PostgresResource(database_url=url)
    store.ensure_schema()
    pk = f'activity-{uuid4()}'
    now = datetime.now(timezone.utc)
    at = now - timedelta(minutes=10)
    sources, repos, pulls = _fixture(pk, pk, at)
    sources = replace(sources, season_year=2199,
                      projects=[replace(project, season_year=2199) for project in sources.projects])
    pulls = replace(pulls, repository_activity={f'{pk}/app': {'branches_ahead': 2, 'open_issues': 0}})
    # A currently open PR, nine full days old; closed and merged PRs are excluded.
    open_pr = replace(pulls.pull_requests[0], number=2, state='open', merged=False,
                      merged_at=None, closed_at=None, created_at=at - timedelta(days=9, hours=2))
    pulls = replace(pulls, pull_requests=[*pulls.pull_requests, open_pr])
    run_id = f'activity-source-{uuid4()}'
    def cleanup():
        with psycopg.connect(url) as db:
            for table in ('gitea_pr_review_requests', 'gitea_pr_reviews', 'gitea_pull_requests',
                          'repository_activity'):
                db.execute(f'DELETE FROM horizon_gt_features.{table} WHERE organization=%s', (pk,))
            for table in ('project_repositories', 'project_members', 'projects'):
                db.execute(f'DELETE FROM horizon_gt_features.{table} WHERE project_pk=%s', (pk,))
            db.execute('DELETE FROM horizon_gt_features.project_source_runs WHERE dagster_run_id=ANY(%s)',
                       ([run_id, run_id + '-new'],))
    request.addfinalizer(cleanup)
    store.write_project_sources(sources, repos, pulls, dagster_run_id=run_id)
    with psycopg.connect(url) as db:
        db.execute('UPDATE horizon_gt_features.project_source_runs SET completed_at=%s WHERE dagster_run_id=%s',
                   (now - timedelta(microseconds=1), run_id))
        arguments = ([pk], [(pk, pk, 'app')], 'FALL', 2199, now)
        frozen = freeze_project_activity(db, *arguments)
        assert frozen[pk] == {'openPrs': 1, 'oldestPrDays': 9, 'branchesAhead': 2,
                              'openIssues': 0, 'sourceAsOf': at.isoformat().replace('+00:00', 'Z')}
        # Future source runs cannot leak into a historical project snapshot.
        db.execute("""INSERT INTO horizon_gt_features.project_source_runs
            (dagster_run_id,season_type,season_year,status,started_at,completed_at,persisted_counts)
            VALUES (%s,'FALL',2199,'complete',%s,%s,'{}')""",
                   (run_id + '-new', now, now + timedelta(hours=1)))
        assert freeze_project_activity(db, *arguments) == frozen
        # When that newer ingest is in range but lacks activity, do not use stale counts.
        db.execute('UPDATE horizon_gt_features.project_source_runs SET completed_at=%s WHERE dagster_run_id=%s',
                   (now, run_id + '-new'))
        unknown = freeze_project_activity(db, *arguments)[pk]
        assert unknown == dict.fromkeys(frozen[pk])
        assert frozen[pk]['openPrs'] == 1  # already frozen input remains unchanged
