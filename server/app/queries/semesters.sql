SELECT season_type, season_year, array_agg(DISTINCT domain ORDER BY domain) AS domains
FROM horizon_api.publications GROUP BY season_type, season_year
ORDER BY season_year DESC, CASE season_type WHEN 'FALL' THEN 1 ELSE 0 END DESC;
