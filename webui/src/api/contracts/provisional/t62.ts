import type { ReadOperation } from '../../client'
import { isRunStale, type PublicationFreshness } from '../../publication'

export interface DraftT62Semester {
  season: string
  seasonType: 'FALL' | 'SPRING'
  seasonYear: number
  domains: string[]
}
export interface DraftT62Run {
  runId: string
  asOf: string
  publishedAt: string
  isFinal: boolean
  stale: boolean
}
export interface PublishedRankingRunSelector {
  runId: string
  asOf: string
  isFinal: boolean
  isCurrent: boolean
}
export interface DraftT62MemberDetail {
  data: Record<string, unknown>[]
  meta: DraftT62Run
}
export interface DraftT62Ranking {
  userPk: string
  name: string
  projectPk: string
  projectName: string
  role: 'engineer' | 'tech_lead'
  comparisonGroup: string
  comparisonGroupLabel: string | null
  status: 'ranked' | 'insufficient_data' | 'group_too_small'
  overallScore: number | null
  coverage: number
  rankInGroup: number | null
  rankedInGroup: number | null
  tenureSemesters: number
  bucketScores: Record<string, number | null>
}
export interface DraftT62RankingPage {
  data: DraftT62Ranking[]
  meta: DraftT62Run
  page: { limit: number; offset: number; total: number }
}

const record = (value: unknown): Record<string, unknown> => {
  if (!value || typeof value !== 'object' || Array.isArray(value))
    throw new Error('Invalid API response')
  return value as Record<string, unknown>
}
const text = (value: unknown) => {
  if (typeof value !== 'string') throw new Error('Invalid API response')
  return value
}
const number = (value: unknown) => {
  if (typeof value !== 'number' || !Number.isFinite(value)) throw new Error('Invalid API response')
  return value
}
const nullableNumber = (value: unknown) => (value === null ? null : number(value))
const integer = (value: unknown, minimum: number) => {
  const parsed = number(value)
  if (!Number.isInteger(parsed) || parsed < minimum) throw new Error('Invalid API response')
  return parsed
}
const bool = (value: unknown) => {
  if (typeof value !== 'boolean') throw new Error('Invalid API response')
  return value
}
const stringArray = (value: unknown) => {
  if (!Array.isArray(value)) throw new Error('Invalid API response')
  return value.map(text)
}

export function parseSemesters(value: unknown): DraftT62Semester[] {
  const rows = record(value).data
  if (!Array.isArray(rows)) throw new Error('Invalid API response')
  return rows.map((item) => {
    const row = record(item)
    if (row.seasonType !== 'FALL' && row.seasonType !== 'SPRING')
      throw new Error('Invalid API response')
    const season = text(row.season),
      seasonYear = integer(row.seasonYear, 2000)
    if (season !== `${row.seasonType}-${seasonYear}`) throw new Error('Invalid API response')
    return { season, seasonType: row.seasonType, seasonYear, domains: stringArray(row.domains) }
  })
}
export function parseRuns(value: unknown): PublishedRankingRunSelector[] {
  const rows = record(value).data
  if (!Array.isArray(rows)) throw new Error('Invalid API response')
  return rows.map((item) => {
    const row = record(item)
    return {
      runId: text(row.runId),
      asOf: text(row.asOf),
      isFinal: bool(row.isFinal),
      isCurrent: bool(row.isCurrent),
    }
  })
}
export function parseRankings(value: unknown): DraftT62RankingPage {
  const response = record(value),
    meta = record(response.meta),
    page = record(response.page)
  if (!Array.isArray(response.data)) throw new Error('Invalid API response')
  const data = response.data.map((item): DraftT62Ranking => {
    const row = record(item),
      buckets = record(row.bucketScores)
    if (row.role !== 'engineer' && row.role !== 'tech_lead') throw new Error('Invalid API response')
    if (!['ranked', 'insufficient_data', 'group_too_small'].includes(String(row.status)))
      throw new Error('Invalid API response')
    if (row.comparisonGroupLabel !== null && typeof row.comparisonGroupLabel !== 'string')
      throw new Error('Invalid API response')
    const overallScore = nullableNumber(row.overallScore),
      coverage = number(row.coverage)
    if (
      (overallScore !== null && (overallScore < 0 || overallScore > 100)) ||
      coverage < 0 ||
      coverage > 1
    )
      throw new Error('Invalid API response')
    const bucketScores = Object.fromEntries(
      Object.entries(buckets).map(([key, score]) => {
        const parsed = nullableNumber(score)
        if (parsed !== null && (parsed < 0 || parsed > 100)) throw new Error('Invalid API response')
        return [key, parsed]
      }),
    )
    return {
      userPk: text(row.userPk),
      name: text(row.name),
      projectPk: text(row.projectPk),
      projectName: text(row.projectName),
      role: row.role,
      comparisonGroup: text(row.comparisonGroup),
      comparisonGroupLabel: row.comparisonGroupLabel,
      status: row.status as DraftT62Ranking['status'],
      overallScore,
      coverage,
      rankInGroup: row.rankInGroup === null ? null : integer(row.rankInGroup, 1),
      rankedInGroup: row.rankedInGroup === null ? null : integer(row.rankedInGroup, 0),
      tenureSemesters: integer(row.tenureSemesters, 0),
      bucketScores,
    }
  })
  const limit = integer(page.limit, 1)
  if (limit > 200) throw new Error('Invalid API response')
  return {
    data,
    meta: {
      runId: text(meta.runId),
      asOf: text(meta.asOf),
      publishedAt: text(meta.publishedAt),
      isFinal: bool(meta.isFinal),
      stale: bool(meta.stale),
    },
    page: {
      limit,
      offset: integer(page.offset, 0),
      total: integer(page.total, 0),
    },
  }
}

const envelopeList = <T>(path: string, parse: (value: unknown) => T): ReadOperation<T> => ({
  path,
  parse,
})
export const semestersOperation = () => envelopeList('/api/v1/semesters', parseSemesters)
export const runsOperation = (season: string) =>
  envelopeList(`/api/v1/rankings/runs?${new URLSearchParams({ season })}`, parseRuns)
export function rankingsOperation(filters: {
  season: string
  run: string
  role: string
  projectPk: string
  limit: number
  offset: number
}): ReadOperation<RankingResponse> {
  const params = new URLSearchParams({
    season: filters.season,
    run: filters.run,
    role: filters.role,
    limit: String(filters.limit),
    offset: String(filters.offset),
  })
  if (filters.projectPk && filters.role === 'engineer') params.set('projectPk', filters.projectPk)
  return { path: `/api/v1/rankings?${params}`, parse: parseRankings }
}

// T6.4 consumes the exact public T6.2 DTOs; aliases preserve existing draft imports.
export type Semester = DraftT62Semester
export type RankingRun = PublishedRankingRunSelector
export type PublishedRankingRun = PublishedRankingRunSelector
export type RankingRow = DraftT62Ranking
export type RankingResponse = DraftT62RankingPage

export function rankingPublication(run: DraftT62Run, now = Date.now()): PublicationFreshness {
  return {
    state: run.stale || isRunStale(run.publishedAt, now) === true ? 'stale' : 'current',
    publishedAt: run.publishedAt,
  }
}
