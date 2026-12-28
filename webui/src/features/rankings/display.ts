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
  peer_ratings: 'Lead rating',
  club_engagement: 'Club',
  team_delivery: 'Team SOW',
  review_unblocking: 'Reviews',
  leadership_ratings: 'Ratings',
  team_consistency: 'Consistency',
  own_code: 'Own code',
}

/** Score band used for colour only; the number is always shown. */
export function scoreTone(score: number) {
  return score >= 70 ? 'high' : score >= 40 ? 'mid' : 'low'
}

export const wholeScore = (value: number) => Math.round(value)
