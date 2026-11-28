SELECT s.project_pk, s.friendly_name, s.has_sow, s.tasks_total, s.tasks_overdue,
       s.percent_complete, s.risk_counts, d.document AS detail
FROM horizon_api.project_summaries s
JOIN horizon_api.project_detail d USING (run_id,project_pk)
WHERE s.run_id=%s
ORDER BY s.friendly_name, s.project_pk;
