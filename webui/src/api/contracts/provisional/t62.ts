import type { ReadOperation } from '../../client'
import { isRunStale, type PublicationFreshness } from '../../publication'
import { array, boolean, date, number as finiteNumber, object, oneOf, string } from '../parse'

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
  statusReason?: string | null
}
export interface DraftT62RankingPage {
  data: DraftT62Ranking[]
  meta: DraftT62Run
  page: { limit: number; offset: number; total: number }
}

export interface PublishedMemberDocument {
  rankingRunId: string
  asOf: string
  rubricVersion: string
  member: {
    userPk: string
    name: string
    role: 'engineer' | 'tech_lead'
    roleTitle: string | null
    projectPk: string
    projectName: string
  }
  overall: {
    status: 'ranked' | 'insufficient_data' | 'group_too_small'
    score: number | null
    coverage: number
    rankInGroup: number | null
    rankedInGroup: number | null
    comparisonGroup: string
    comparisonGroupLabel: string
    statusReason?: string | null
  }
  buckets: Array<{
    key: string
    label: string
    weight: number
    score: number | null
    metricCoverage: number
    note: string | null
    metrics: Array<{
      key: string
      label: string
      unit: string
      direction: 'higher_is_better' | 'lower_is_better'
      share: number
      rawValue: number | null
      percentile: number | null
      groupSize: number | null
      missingReason: string | null
      evidence: Record<string, unknown>
    }>
  }>
  explanation: { summary: string; dataGaps: string[]; model: string; generated: boolean } | null
  history: Array<{
    rankingRunId: string
    asOf: string
    status: 'ranked' | 'insufficient_data' | 'group_too_small'
    overallScore: number | null
    rankInGroup: number | null
  }>
}
export interface PublishedMemberResponse {
  data: PublishedMemberDocument[]
  meta: DraftT62Run
}

const ratio = (value: unknown) => {
  const parsed = finiteNumber(value)
  if (parsed < 0 || parsed > 1) throw new Error('Invalid API response')
  return parsed
}
const requiredNullable = <T>(value: unknown, parse: (value: unknown) => T): T | null => {
  if (value === undefined) throw new Error('Invalid API response')
  return value === null ? null : parse(value)
}
const boundedScore = (value: unknown) => {
  const parsed = requiredNullable(value, finiteNumber)
  if (parsed !== null && (parsed < 0 || parsed > 100)) throw new Error('Invalid API response')
  return parsed
}
const rankValue = (value: unknown) => {
  const parsed = requiredNullable(value, finiteNumber)
  if (parsed !== null && (!Number.isInteger(parsed) || parsed < 1)) throw new Error('Invalid API response')
  return parsed
}
const countValue = (value: unknown) => {
  const parsed = requiredNullable(value, finiteNumber)
  if (parsed !== null && (!Number.isInteger(parsed) || parsed < 0)) throw new Error('Invalid API response')
  return parsed
}
function parsePublishedMemberDocument(value: unknown): PublishedMemberDocument {
  const doc = object(value), member = object(doc.member), overall = object(doc.overall)
  const buckets = array(doc.buckets, (value) => {
    const bucket = object(value)
    return {
      key: string(bucket.key), label: string(bucket.label), weight: ratio(bucket.weight),
      score: boundedScore(bucket.score), metricCoverage: ratio(bucket.metricCoverage), note: requiredNullable(bucket.note, string),
      metrics: array(bucket.metrics, (value) => {
        const metric = object(value)
        return {
          key: string(metric.key), label: string(metric.label), unit: string(metric.unit),
          direction: oneOf(metric.direction, ['higher_is_better', 'lower_is_better']), share: ratio(metric.share),
          rawValue: requiredNullable(metric.rawValue, finiteNumber), percentile: requiredNullable(metric.percentile, (raw) => {
            const parsed = finiteNumber(raw)
            if (parsed < 0 || parsed > 100) throw new Error('Invalid API response')
            return parsed
          }),
          groupSize: countValue(metric.groupSize), missingReason: requiredNullable(metric.missingReason, string),
          evidence: object(metric.evidence),
        }
      }),
    }
  })
  const explanation = requiredNullable(doc.explanation, (value: unknown) => {
    const item = object(value)
    return { summary: string(item.summary), dataGaps: array(item.dataGaps, string), model: string(item.model), generated: boolean(item.generated) }
  })
  const status = () => oneOf(overall.status, ['ranked', 'insufficient_data', 'group_too_small'])
  return {
    rankingRunId: string(doc.rankingRunId), asOf: date(doc.asOf), rubricVersion: string(doc.rubricVersion),
    member: {
      userPk: string(member.userPk), name: string(member.name), role: oneOf(member.role, ['engineer', 'tech_lead']),
      roleTitle: requiredNullable(member.roleTitle, string), projectPk: string(member.projectPk), projectName: string(member.projectName),
    },
    overall: {
      status: status(), score: boundedScore(overall.score), coverage: ratio(overall.coverage), rankInGroup: rankValue(overall.rankInGroup),
      rankedInGroup: countValue(overall.rankedInGroup), comparisonGroup: string(overall.comparisonGroup),
      comparisonGroupLabel: string(overall.comparisonGroupLabel),
      statusReason: typeof overall.statusReason === 'string' ? overall.statusReason : null,
    }, buckets, explanation,
    history: array(doc.history, (value) => {
      const item = object(value)
      return { rankingRunId: string(item.rankingRunId), asOf: date(item.asOf), status: oneOf(item.status, ['ranked', 'insufficient_data', 'group_too_small']),
        overallScore: boundedScore(item.overallScore), rankInGroup: rankValue(item.rankInGroup) }
    }),
  }
}

export function parsePublishedMemberResponse(value: unknown): PublishedMemberResponse {
  const response = object(value), meta = object(response.meta)
  const parsedMeta = { runId: string(meta.runId), asOf: date(meta.asOf), publishedAt: date(meta.publishedAt), isFinal: boolean(meta.isFinal), stale: boolean(meta.stale) }
  const data = array(response.data, parsePublishedMemberDocument)
  if (data.some((document) => document.rankingRunId !== parsedMeta.runId || Date.parse(document.asOf) !== Date.parse(parsedMeta.asOf)))
    throw new Error('Invalid API response')
  return {
    data,
    meta: parsedMeta,
  }
}

export function publishedMemberOperation(userPk: string, parameters: { season: string; run: string }): ReadOperation<PublishedMemberResponse> {
  return { path: `/api/v1/rankings/members/${encodeURIComponent(userPk)}?${new URLSearchParams(parameters)}`, parse: parsePublishedMemberResponse }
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
      statusReason: typeof row.statusReason === 'string' ? row.statusReason : null,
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

export function shortlistCandidatesOperation(filters: {
  season: string
  run: string
  role: string
  minScore: number
  minCoverage: number
  projectPk: string
  minTenure: number
  limit: number
  offset: number
}): ReadOperation<DraftT62RankingPage> {
  const params = new URLSearchParams({
    season: filters.season,
    run: filters.run,
    minScore: String(filters.minScore),
    minCoverage: String(filters.minCoverage),
    minTenure: String(filters.minTenure),
    limit: String(filters.limit),
    offset: String(filters.offset),
  })
  if (filters.role) params.set('role', filters.role)
  if (filters.projectPk) params.set('projectPk', filters.projectPk)
  return { path: `/api/v1/rankings/shortlist-candidates?${params}`, parse: parseRankings }
}

// T6.4 consumes the exact public T6.2 DTOs; aliases preserve existing draft imports.
export type Semester = DraftT62Semester
export type RankingRun = PublishedRankingRunSelector
export type PublishedRankingRun = PublishedRankingRunSelector
export type RankingRow = DraftT62Ranking
export type RankingResponse = DraftT62RankingPage
export type MemberDocument = PublishedMemberDocument
export type MemberResponse = PublishedMemberResponse

export function rankingPublication(run: DraftT62Run, now = Date.now()): PublicationFreshness {
  return {
    state: run.stale || isRunStale(run.publishedAt, now) === true ? 'stale' : 'current',
    publishedAt: run.publishedAt,
  }
}
