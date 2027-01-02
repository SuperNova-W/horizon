SELECT l.authentik_user_pk AS "userPk", l.display_name AS name,
       l.project_pk AS "projectPk", l.project_name AS "projectName", l.role,
       l.comparison_group AS "comparisonGroup", l.comparison_group_label AS "comparisonGroupLabel",
       l.status, l.overall_score AS "overallScore", l.coverage,
       l.rank_in_group AS "rankInGroup", l.ranked_in_group AS "rankedInGroup",
       l.tenure_semesters AS "tenureSemesters", l.bucket_scores AS "bucketScores",
       CASE WHEN l.status='insufficient_data' THEN (
         SELECT COALESCE(max(d.document#>>'{overall,statusReason}'), -- stored from rubric v3 on
                CASE WHEN bool_or(metric->>'missingReason'='no_project_repositories') THEN 'no_project_repositories'
                     WHEN bool_or(metric->>'missingReason'='no_resolved_git_identity') THEN 'no_resolved_git_identity' END)
           FROM horizon_api.ranking_member_detail d,
                jsonb_array_elements(d.document->'buckets') bucket, jsonb_array_elements(bucket->'metrics') metric
          WHERE (d.ranking_run_id,d.authentik_user_pk,d.project_pk)=(l.ranking_run_id,l.authentik_user_pk,l.project_pk))
       END AS "statusReason"
FROM horizon_api.ranking_leaderboard l
WHERE l.ranking_run_id=%s AND (%s::text IS NULL OR l.role=%s)
  AND (%s::text IS NULL OR l.project_pk=%s) AND (%s::text IS NULL OR l.status=%s)
ORDER BY l.comparison_group, (l.rank_in_group IS NULL), l.rank_in_group,
         lower(l.display_name), l.authentik_user_pk, l.project_pk, l.role
LIMIT %s OFFSET %s;
