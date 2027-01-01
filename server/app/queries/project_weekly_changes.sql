SELECT c.project_pk, s.friendly_name, c.change_key, c.category, c.direction, c.priority, c.notable, c.message,
       c.previous_value, c.current_value, c.evidence, c.baseline_run_id
FROM horizon_api.project_weekly_changes c
JOIN horizon_api.project_summaries s USING (run_id,project_pk)
WHERE c.run_id=%s
ORDER BY c.priority, s.friendly_name, c.project_pk, c.change_key;
