SELECT count(*) AS total FROM horizon_api.ranking_leaderboard l
WHERE l.ranking_run_id=%s AND (%s::text IS NULL OR l.role=%s)
  AND (%s::text IS NULL OR l.project_pk=%s) AND (%s::text IS NULL OR l.status=%s);
