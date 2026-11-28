SELECT jsonb_build_object(
    'project_pk',s.project_pk,'friendly_name',s.friendly_name,
    'window_start',s.window_start,'window_end',s.window_end,'has_sow',s.has_sow,
    'tasks_total',s.tasks_total,'tasks_due',s.tasks_due,'tasks_done',s.tasks_done,
    'tasks_partial',s.tasks_partial,'tasks_overdue',s.tasks_overdue,
    'percent_complete',s.percent_complete,'risk_counts',s.risk_counts
  ) AS summary, d.document AS detail
FROM horizon_api.project_summaries s
JOIN horizon_api.project_detail d USING (run_id,project_pk)
WHERE s.run_id=%s AND s.project_pk=%s;
