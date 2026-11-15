WITH latest AS (
  SELECT season_type, season_year FROM horizon_api.publications
  ORDER BY season_year DESC, CASE season_type WHEN 'FALL' THEN 1 ELSE 0 END DESC LIMIT 1
), requested AS (
  SELECT COALESCE(%s, (SELECT season_type FROM latest)) AS season_type,
         COALESCE(%s, (SELECT season_year FROM latest)) AS season_year
)
SELECT pr.run_id, pr.season_type, pr.season_year, pr.as_of, pr.published_at
FROM horizon_api.publication_runs pr CROSS JOIN requested s
WHERE pr.domain='projects' AND (pr.season_type,pr.season_year)=(s.season_type,s.season_year)
  AND ((%s='current' AND EXISTS (
        SELECT 1 FROM horizon_api.publications p WHERE p.domain='projects'
          AND p.season_type=pr.season_type AND p.season_year=pr.season_year AND p.run_id=pr.run_id))
    OR (%s<>'current' AND %s<>'final' AND pr.run_id=%s))
ORDER BY pr.published_at DESC LIMIT 1;
