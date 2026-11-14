/** Public display labels and bucket weights for the approved deterministic rubric v1. */
export const RUBRIC_V1 = [
  { key: 'code_ownership', label: 'Code ownership', engineerWeight: 30, techLeadWeight: 0 },
  { key: 'delivery', label: 'Delivery', engineerWeight: 20, techLeadWeight: 0 },
  { key: 'consistency', label: 'Consistency', engineerWeight: 15, techLeadWeight: 0 },
  {
    key: 'review_collaboration',
    label: 'Review collaboration',
    engineerWeight: 15,
    techLeadWeight: 0,
  },
  { key: 'peer_ratings', label: 'Peer ratings', engineerWeight: 10, techLeadWeight: 0 },
  { key: 'club_engagement', label: 'Club engagement', engineerWeight: 10, techLeadWeight: 5 },
  { key: 'team_delivery', label: 'Team delivery', engineerWeight: 0, techLeadWeight: 30 },
  { key: 'review_unblocking', label: 'Review unblocking', engineerWeight: 0, techLeadWeight: 25 },
  { key: 'leadership_ratings', label: 'Leadership ratings', engineerWeight: 0, techLeadWeight: 25 },
  { key: 'team_consistency', label: 'Team consistency', engineerWeight: 0, techLeadWeight: 10 },
  { key: 'own_code', label: 'Own code', engineerWeight: 0, techLeadWeight: 5 },
] as const

export type RankingRole = 'engineer' | 'tech_lead'

export function rubricWeights(role: RankingRole) {
  return Object.fromEntries(
    RUBRIC_V1.map((bucket) => [
      bucket.key,
      role === 'engineer' ? bucket.engineerWeight : bucket.techLeadWeight,
    ]),
  )
}
