import type { ReadOperation } from '../transport'
import { array, date, number, object, oneOf, string } from './parse'

export interface LeadRequirements { skills: string[]; domains: string[] }
export interface LeadMatchResponse {
  currentPublication: { runId: string; asOf: string; publishedAt: string } | null
  data: Array<Record<string, unknown>>
  skills: string[]
  domains: string[]
}

const nullable = <T>(value: unknown, parse: (input: unknown) => T): T | null => {
  if (value === null) return null
  return parse(value)
}
const nullableNumber = (value: unknown) => nullable(value, number)
const nullableCount = (value: unknown) => nullable(value, (input) => {
  const parsed = number(input)
  if (!Number.isInteger(parsed) || parsed < 0) throw new Error('Invalid API response')
  return parsed
})
function parseEvidence(value: unknown) {
  const item = object(value)
  const status = oneOf(item.status, ['available', 'unavailable'])
  const rawCounts = object(item.extensionCounts)
  const counts: Record<string, number> = {}
  for (const [key, count] of Object.entries(rawCounts)) {
    const parsed = number(count)
    if (!['.py', '.ts', '.tsx', '.js', '.mjs', '.cjs', '.jsx', '.java', '.sql', '.html', '.css', 'unknown', 'extensionless'].includes(key) || !Number.isInteger(parsed) || parsed < 0)
      throw new Error('Invalid API response')
    counts[key] = parsed
  }
  const total = nullableCount(item.totalEligibleSourceLines)
  const missingReason = nullable(item.missingReason, string)
  if ((status === 'available' && (total === null || missingReason !== null || Object.values(counts).reduce((sum, value) => sum + value, 0) !== total)) ||
      (status === 'unavailable' && (total !== null || missingReason === null))) throw new Error('Invalid API response')
  return { schemaVersion: string(item.schemaVersion), status, missingReason, extensionCounts: counts, totalEligibleSourceLines: total }
}
function parseContext(value: unknown) {
  const item = object(value)
  return {
    season: string(item.season), runId: string(item.runId), asOf: date(item.asOf), publishedAt: date(item.publishedAt),
    projectPk: string(item.projectPk), projectName: string(item.projectName), role: oneOf(item.role, ['engineer', 'tech_lead']),
    comparisonGroup: string(item.comparisonGroup), comparisonGroupLabel: string(item.comparisonGroupLabel),
    eligibility: nullable(item.eligibility, (input) => oneOf(input, ['engineer', 'tech_lead'])),
    score: nullableNumber(item.score), rankInGroup: nullableCount(item.rankInGroup), rankedInGroup: nullableCount(item.rankedInGroup),
    fileTypeEvidence: parseEvidence(item.fileTypeEvidence),
  }
}
function parseCandidate(value: unknown) {
  const item = object(value)
  const fit = nullableNumber(item.fit)
  if (fit !== null && (fit < 0 || fit > 100)) throw new Error('Invalid API response')
  if (typeof item.domainsUnverified !== 'boolean' || item.domainEvidence !== 'unverified') throw new Error('Invalid API response')
  return {
    userPk: string(item.userPk), name: string(item.name), eligibilityContexts: array(item.eligibilityContexts, parseContext),
    scoreContext: nullable(item.scoreContext, parseContext), latestMissingScoreContext: nullable(item.latestMissingScoreContext, parseContext),
    evidenceContext: parseContext(item.evidenceContext), fit, matchedSkills: array(item.matchedSkills, string),
    noObservedSkills: array(item.noObservedSkills, string), unverifiedSkills: array(item.unverifiedSkills, string),
    domainsUnverified: item.domainsUnverified, canonicalSkills: array(item.canonicalSkills, string),
    domains: array(item.domains, string), domainEvidence: 'unverified' as const,
  }
}

function parseRequirements(value: unknown): LeadRequirements {
  const item = object(value)
  return { skills: array(item.skills, string), domains: array(item.domains, string) }
}
function parseCandidates(value: unknown): LeadMatchResponse {
  const item = object(value)
  const publication = nullable(item.currentPublication, (input) => {
    const metadata = object(input)
    return { runId: string(metadata.runId), asOf: date(metadata.asOf), publishedAt: date(metadata.publishedAt) }
  })
  return { currentPublication: publication, data: array(item.data, parseCandidate), skills: array(item.skills, string), domains: array(item.domains, string) }
}
export const extractLeadRequirements = (sowText: string): ReadOperation<LeadRequirements> => ({
  path: '/api/v1/lead-matching', method: 'POST', body: { sowText }, parse: parseRequirements,
})
export const matchLeads = (skills: string[], domains: string[], season?: string): ReadOperation<LeadMatchResponse> => ({
  path: `/api/v1/lead-matching/candidates${season ? `?season=${encodeURIComponent(season)}` : ''}`,
  method: 'POST', body: { skills, domains }, parse: parseCandidates,
})
