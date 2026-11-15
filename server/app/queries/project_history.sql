WITH published AS (
 SELECT s.run_id,s.as_of,s.percent_complete,s.tasks_overdue,s.risk_counts
 FROM horizon_api.project_summaries s
 JOIN horizon_api.publication_runs pr ON pr.domain='projects' AND pr.run_id=s.run_id
   AND pr.season_type=s.season_type AND pr.season_year=s.season_year
 WHERE s.project_pk=%s AND s.season_type=%s AND s.season_year=%s
), page_rows AS (
 SELECT * FROM published ORDER BY as_of,run_id LIMIT %s OFFSET %s
)
SELECT (SELECT count(*) FROM published) AS total,
       CASE WHEN p.run_id IS NULL THEN NULL ELSE jsonb_build_object(
          'run_id',p.run_id,'as_of',p.as_of,'percent_complete',p.percent_complete,
          'tasks_overdue',p.tasks_overdue,'risk_counts',p.risk_counts) END AS point
FROM (SELECT 1) anchor LEFT JOIN page_rows p ON true ORDER BY p.as_of,p.run_id;
