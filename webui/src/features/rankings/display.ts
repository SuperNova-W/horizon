export const rankingStatus = {
  ranked: { label: 'Ranked', reason: 'The member has a published rank.' },
  unranked: { label: 'Unranked', reason: 'No rank was published for this member.' },
  insufficient_data: {
    label: 'Insufficient data',
    reason: 'Too little evidence was available to publish a score.',
  },
  group_too_small: {
    label: 'Group too small',
    reason: 'Too few members qualified for a comparison.',
  },
}

const unrankedReasons: Record<string, { label: string; reason: string }> = {
  no_project_repositories: {
    label: 'No code repository',
    reason: 'This project has no code on the club Gitea, so there is nothing to compare.',
  },
  no_resolved_git_identity: {
    label: 'No linked commits',
    reason: 'No commits on this project are linked to this member. They may commit under another name or email.',
  },
  no_merged_code: {
    label: 'No merged code',
    reason:
      'No source code of theirs was merged this semester, and no finished SOW task is linked to them. Open PRs, config files and experiment results are not counted.',
  },
  no_sow: {
    label: 'No SOW yet',
    reason: 'Team delivery is the largest part of a tech lead’s score, and this project has no SOW to measure it.',
  },
  no_due_tasks: {
    label: 'No SOW tasks due yet',
    reason: 'Team delivery is the largest part of a tech lead’s score, and no SOW task is due yet.',
  },
}

export function unrankedStatus(row: { status: keyof typeof rankingStatus; statusReason?: string | null }) {
  return unrankedReasons[row.statusReason ?? ''] ?? rankingStatus[row.status]
}

/** Rankings are published on the club's (UMD) clock, so dates read the same for everyone. */
const CLUB_TIME_ZONE = 'America/New_York'
const clubDay = new Intl.DateTimeFormat('en-US', { dateStyle: 'medium', timeZone: CLUB_TIME_ZONE })
const clubTime = new Intl.DateTimeFormat('en-US', { timeStyle: 'short', timeZone: CLUB_TIME_ZONE })

function valid(value: string) {
  const date = new Date(value)
  return Number.isFinite(date.getTime()) ? date : null
}

export function clubDate(value: string) {
  const date = valid(value)
  return date ? clubDay.format(date) : value
}

export function clubDateTime(value: string) {
  const date = valid(value)
  return date ? `${clubDay.format(date)}, ${clubTime.format(date)}` : value
}

/** One label per run; runs that share a day get their time so the picker never repeats itself. */
export function runLabels(runs: readonly { runId: string; asOf: string }[]) {
  const days = runs.map((run) => clubDate(run.asOf))
  return new Map(
    runs.map((run, index) => [
      run.runId,
      days.filter((day) => day === days[index]).length > 1 ? clubDateTime(run.asOf) : days[index]!,
    ]),
  )
}

/** Short column headings for the leaderboard; the full rubric label stays in the tooltip. */
export const bucketShortLabels: Record<string, string> = {
  code_ownership: 'Code',
  delivery: 'SOW',
  consistency: 'Consistency',
  review_collaboration: 'Reviews',
  club_engagement: 'Club',
  team_delivery: 'Team SOW',
  review_unblocking: 'Reviews',
  team_consistency: 'Consistency',
  own_code: 'Own code',
}

/** Score band used for colour only; the number is always shown. */
export function scoreTone(score: number) {
  return score >= 70 ? 'high' : score >= 40 ? 'mid' : 'low'
}

export const wholeScore = (value: number) => Math.round(value)
