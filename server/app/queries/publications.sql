-- Resolve pointer or immutable run metadata in one indexed query.
WITH latest_season AS (
  SELECT season_type, season_year FROM horizon_api.publications
  ORDER BY season_year DESC, CASE season_type WHEN 'FALL' THEN 1 ELSE 0 END DESC
  LIMIT 1
), requested_season AS (
  SELECT explicit_season.season_type, explicit_season.season_year
  FROM (VALUES (%s::text, %s::integer)) AS explicit_season(season_type, season_year)
  WHERE explicit_season.season_type IS NOT NULL
  UNION ALL
  SELECT season_type, season_year FROM latest_season
  WHERE %s::text IS NULL
)
SELECT pr.run_id, pr.season_type, pr.season_year, pr.as_of, pr.published_at,
       (EXISTS (SELECT 1 FROM horizon_api.publications f
                WHERE f.domain='ranking_final' AND f.season_type=pr.season_type
                  AND f.season_year=pr.season_year AND f.run_id=pr.run_id)) AS is_final
FROM horizon_api.publication_runs pr
CROSS JOIN requested_season rs
WHERE pr.domain='ranking'
  AND (pr.season_type, pr.season_year)=(rs.season_type,rs.season_year)
  AND ((%s='current' AND EXISTS (SELECT 1 FROM horizon_api.publications p
         WHERE p.domain='ranking' AND p.season_type=pr.season_type
           AND p.season_year=pr.season_year AND p.run_id=pr.run_id))
    OR (%s='final' AND EXISTS (SELECT 1 FROM horizon_api.publications p
         WHERE p.domain='ranking_final' AND p.season_type=pr.season_type
           AND p.season_year=pr.season_year AND p.run_id=pr.run_id))
    OR (%s NOT IN ('current','final') AND pr.run_id=%s))
ORDER BY pr.season_year DESC, CASE pr.season_type WHEN 'FALL' THEN 1 ELSE 0 END DESC
LIMIT 1;
