-- Every published projects run in the same season as the given run, newest first (dashboard snapshot picker).
SELECT pr.run_id, pr.published_at
FROM horizon_api.publication_runs pr
JOIN horizon_api.publication_runs cur ON cur.domain='projects' AND cur.run_id=%s
WHERE pr.domain='projects' AND pr.season_type=cur.season_type AND pr.season_year=cur.season_year
ORDER BY pr.published_at DESC, pr.run_id DESC
LIMIT 40;
