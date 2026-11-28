SELECT season_type, season_year FROM horizon_api.publications
ORDER BY season_year DESC,
CASE season_type WHEN 'FALL' THEN 1 ELSE 0 END DESC LIMIT 1;
