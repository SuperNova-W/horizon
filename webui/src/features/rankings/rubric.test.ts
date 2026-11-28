import { describe, expect, it } from 'vitest'
import { RUBRIC_V1, rubricWeights } from './rubric'

describe('rubric v1 display map', () => {
  it('uses the Track 4 weights for engineers and tech leads', () => {
    const engineer = rubricWeights('engineer')
    const techLead = rubricWeights('tech_lead')
    expect(Object.values(engineer).reduce<number>((sum, weight) => sum + weight, 0)).toBe(100)
    expect(Object.values(techLead).reduce<number>((sum, weight) => sum + weight, 0)).toBe(100)
    expect(techLead.code_ownership).toBe(0)
    expect(techLead.own_code).toBe(5)
    expect(RUBRIC_V1.find((bucket) => bucket.key === 'team_delivery')?.techLeadWeight).toBe(30)
  })
})
