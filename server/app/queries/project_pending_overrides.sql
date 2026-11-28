SELECT DISTINCT ON (task_id) override_id,task_id,completion,owner_pks,reason,set_at
FROM horizon_api.pending_sow_task_overrides
WHERE project_pk=%s AND season_type=%s AND season_year=%s AND set_at>%s AND task_id=ANY(%s)
ORDER BY task_id,set_at DESC,override_id DESC;
