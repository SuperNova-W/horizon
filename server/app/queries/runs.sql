SELECT pr.run_id, pr.as_of, pr.published_at,
       EXISTS (SELECT 1 FROM horizon_api.publications f WHERE f.domain='ranking_final'
         AND f.season_type=pr.season_type AND f.season_year=pr.season_year AND f.run_id=pr.run_id) AS is_final,
       EXISTS (SELECT 1 FROM horizon_api.publications c WHERE c.domain='ranking'
         AND c.season_type=pr.season_type AND c.season_year=pr.season_year AND c.run_id=pr.run_id) AS is_current
FROM horizon_api.publication_runs pr
WHERE pr.domain='ranking' AND pr.season_type=%s AND pr.season_year=%s
ORDER BY pr.published_at DESC, pr.run_id DESC;
