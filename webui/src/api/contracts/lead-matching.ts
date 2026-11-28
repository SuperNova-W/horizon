import type { ReadOperation } from '../transport'
import { array, date, number, object, oneOf, string } from './parse'

export interface LeadRequirements { skills: string[]; domains: string[] }
export interface LeadFileTypeEvidence {
  schemaVersion: 'language-extensions-v1'
  status: 'available' | 'unavailable'
  missingReason: string | null
  extensionCounts: Record<string, number>
  totalEligibleSourceLines: number | null
}
export interface LeadCandidateContext {
  season: string
  runId: string
  asOf: string
  publishedAt: string
  projectPk: string
  projectName: string
  role: 'engineer' | 'tech_lead'
  status: 'ranked' | 'insufficient_data' | 'group_too_small'
  comparisonGroup: string
  comparisonGroupLabel: string
  eligibility: 'engineer' | 'tech_lead' | null
  score: number | null
  rankInGroup: number | null
  rankedInGroup: number | null
  fileTypeEvidence: LeadFileTypeEvidence
}
export interface LeadCandidate {
  userPk: string
  name: string
  eligibilityContexts: LeadCandidateContext[]
  scoreContext: LeadCandidateContext | null
  latestMissingScoreContext: LeadCandidateContext | null
  evidenceContext: LeadCandidateContext
  fit: number | null
  matchedSkills: string[]
  noObservedSkills: string[]
  unverifiedSkills: string[]
  domainsUnverified: boolean
  canonicalSkills: string[]
  domains: string[]
  domainEvidence: 'unverified'
}
export interface LeadMatchResponse {
  currentPublication: { runId: string; asOf: string; publishedAt: string } | null
  data: LeadCandidate[]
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
function parseEvidence(value: unknown): LeadFileTypeEvidence {
  const item = object(value)
  if (item.schemaVersion !== 'language-extensions-v1') throw new Error('Invalid API response')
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
  return { schemaVersion: 'language-extensions-v1' as const, status, missingReason, extensionCounts: counts, totalEligibleSourceLines: total }
}
function parseContext(value: unknown): LeadCandidateContext {
  const item = object(value)
  return {
    season: string(item.season), runId: string(item.runId), asOf: date(item.asOf), publishedAt: date(item.publishedAt),
    projectPk: string(item.projectPk), projectName: string(item.projectName), role: oneOf(item.role, ['engineer', 'tech_lead']),
    status: oneOf(item.status, ['ranked', 'insufficient_data', 'group_too_small']),
    comparisonGroup: string(item.comparisonGroup), comparisonGroupLabel: string(item.comparisonGroupLabel),
    eligibility: nullable(item.eligibility, (input) => oneOf(input, ['engineer', 'tech_lead'])),
    score: nullableNumber(item.score), rankInGroup: nullableCount(item.rankInGroup), rankedInGroup: nullableCount(item.rankedInGroup),
    fileTypeEvidence: parseEvidence(item.fileTypeEvidence),
  }
}
function parseCandidate(value: unknown): LeadCandidate {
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
