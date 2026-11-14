/** Public T6.2 envelope aligned to horizon/server/openapi.json. */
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
  rankedInGroup: number
  tenureSemesters: number
  bucketScores: Record<string, number | null>
}
export interface DraftT62RankingPage {
  data: DraftT62Ranking[]
  meta: DraftT62Run
  page: { limit: number; offset: number; total: number }
}
export interface DraftT62MemberDetail {
  data: Record<string, unknown>[]
  meta: DraftT62Run
}

/** Called only after runtime response validation. It does not enable a live request. */
export function rankingPublication(run: DraftT62Run, now = Date.now()): PublicationFreshness {
  return {
    state: run.stale || isRunStale(run.publishedAt, now) === true ? 'stale' : 'current',
    publishedAt: run.publishedAt,
  }
}
