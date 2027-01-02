import type { DraftT62Ranking } from './api/contracts/provisional/t62'

type RankingRole = DraftT62Ranking['role']

/** Labels and weights of rubric v3 (pipeline/ranking/rubrics/v3.yaml). */
export const rankingRubric: Record<
  RankingRole,
  Record<string, { label: string; weight: number }>
> = {
  engineer: {
    code_ownership: { label: 'Code', weight: 33 },
    delivery: { label: 'Delivery against the SOW', weight: 22 },
    consistency: { label: 'Consistency', weight: 17 },
    review_collaboration: { label: 'Review and collaboration', weight: 17 },
    club_engagement: { label: 'Club engagement', weight: 11 },
  },
  tech_lead: {
    team_delivery: { label: 'Team delivery against the SOW', weight: 60 },
    review_unblocking: { label: 'Review and unblocking', weight: 20 },
    team_consistency: { label: 'Team consistency', weight: 10 },
    own_code: { label: 'Own code', weight: 5 },
    club_engagement: { label: 'Club engagement', weight: 5 },
  },
}

/** The weight each part really had in one comparison group: a part nobody has data for passes its weight on. */
export function groupWeights(rows: readonly DraftT62Ranking[]): Record<string, number> {
  const parts = Object.entries(rankingRubric[rows[0]?.role ?? 'engineer'])
  const ranked = rows.filter((row) => row.status === 'ranked')
  const counted = parts.filter(([key]) =>
    ranked.some((row) => typeof row.bucketScores[key] === 'number'),
  )
  const total = counted.reduce((sum, [, { weight }]) => sum + weight, 0)
  return Object.fromEntries(
    counted.map(([key, { weight }]) => [key, Math.round((weight / total) * 100)]),
  )
}
