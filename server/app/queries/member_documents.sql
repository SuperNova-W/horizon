SELECT document FROM horizon_api.ranking_member_detail
WHERE ranking_run_id=%s AND authentik_user_pk=%s ORDER BY project_pk;
