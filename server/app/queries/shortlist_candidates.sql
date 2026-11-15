WITH filtered AS (
    SELECT l.authentik_user_pk, l.display_name, l.project_pk, l.project_name,
           l.role, l.comparison_group, l.comparison_group_label, l.status,
           l.overall_score, l.coverage, l.rank_in_group, l.ranked_in_group,
           l.tenure_semesters, l.bucket_scores
    FROM horizon_api.ranking_leaderboard AS l
    WHERE l.ranking_run_id = %s
      AND l.status = 'ranked'
      AND l.overall_score >= %s
      AND l.coverage >= %s
      AND l.tenure_semesters >= %s
      AND (%s::text IS NULL OR l.role = %s)
      AND (%s::text IS NULL OR l.project_pk = %s)
),
page AS (
    SELECT *
    FROM filtered
    ORDER BY comparison_group, (rank_in_group IS NULL), rank_in_group,
             lower(display_name), authentik_user_pk, project_pk, role
    LIMIT %s OFFSET %s
),
total AS (
    SELECT count(*)::bigint AS total FROM filtered
)
SELECT CASE WHEN page.authentik_user_pk IS NULL THEN NULL ELSE
       jsonb_build_object(
           'userPk', page.authentik_user_pk,
           'name', page.display_name,
           'projectPk', page.project_pk,
           'projectName', page.project_name,
           'role', page.role,
           'comparisonGroup', page.comparison_group,
           'comparisonGroupLabel', page.comparison_group_label,
           'status', page.status,
           'overallScore', page.overall_score,
           'coverage', page.coverage,
           'rankInGroup', page.rank_in_group,
           'rankedInGroup', page.ranked_in_group,
           'tenureSemesters', page.tenure_semesters,
           'bucketScores', page.bucket_scores
       ) END AS row,
       total.total
FROM total
LEFT JOIN page ON TRUE
ORDER BY page.comparison_group, (page.rank_in_group IS NULL), page.rank_in_group,
         lower(page.display_name), page.authentik_user_pk, page.project_pk, page.role;
