const missingReasons: Record<string, string> = {
  no_review_requests: 'No review requests were available in this semester.',
  no_reviews: 'No eligible code reviews were recorded.',
  no_commits: 'No eligible commits were recorded.',
  no_pull_requests: 'No eligible pull requests were recorded.',
  no_sow: 'The project has no published statement of work.',
  no_progress_list: 'This project is not tracked against a SOW.',
  no_due_tasks: 'No tasks were due in this reporting period.',
  no_peer_ratings: 'No eligible peer ratings were recorded.',
  no_ratings: 'No eligible ratings were recorded.',
  missing_roster: 'Semester membership data was unavailable.',
  no_team_data: 'The team has too little of this data yet to compare people.',
  group_too_small: 'Too few teammates had this data to compare against.',
  no_owned_tasks: 'No SOW tasks are linked to this member yet.',
  no_eligible_lines: 'No eligible lines of code were found.',
  no_engineer_prs: 'No pull requests by engineers on this project.',
  no_project_repositories: 'No Gitea repository is linked to Horizon for this project.',
  no_resolved_git_identity: 'Their Git commits are not linked to their club account yet.',
}

/** For a project whose members can only be ranked on their semesters in the club. */
export const noRepositoryNote = (projectName: string) =>
  `No Gitea repository is linked to Horizon for ${projectName}. Until one is, its members are ranked on semesters in the club alone.`

export function explainMissing(reason: string) {
  return (
    missingReasons[reason] ??
    (reason.includes('_') ? `Unavailable (${reason.replaceAll('_', ' ')}).` : reason)
  )
}

/** Turns a published gap such as "X is missing due to no_review_requests" into "X: <reason>". */
export function explainDataGap(gap: string) {
  const match = /^(.+?) is missing due to ([a-z_]+)\.?$/.exec(gap.trim())
  if (!match) return { metric: null, reason: explainMissing(gap) }
  return { metric: match[1]!, reason: explainMissing(match[2]!) }
}
