WITH selected AS (
  SELECT %s::text AS run_id, %s::int AS row_limit, %s::int AS row_offset
), page_rows AS (
  SELECT project_pk,friendly_name,window_start,window_end,has_sow,tasks_total,tasks_due,
         tasks_done,tasks_partial,tasks_overdue,percent_complete,risk_counts
  FROM horizon_api.project_summaries, selected
  WHERE project_summaries.run_id=selected.run_id ORDER BY friendly_name,project_pk
  LIMIT (SELECT row_limit FROM selected) OFFSET (SELECT row_offset FROM selected)
)
SELECT COALESCE((SELECT jsonb_agg(to_jsonb(p) ORDER BY p.friendly_name,p.project_pk) FROM page_rows p),'[]'::jsonb) AS data,
       (SELECT count(*) FROM horizon_api.project_summaries WHERE run_id=(SELECT run_id FROM selected)) AS total;
