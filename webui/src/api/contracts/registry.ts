import type { ReadOperation } from '../client'
import type {
  DraftT62RankingPage,
  DraftT62Semester,
  PublishedMemberResponse,
  PublishedRankingRunSelector,
} from './provisional/t62'
import { rankingsOperation, runsOperation, semestersOperation, publishedMemberOperation, shortlistCandidatesOperation } from './provisional/t62'
import type {
  ProvisionalRankingHistory,
  ProvisionalRankingList,
  ProvisionalRankingListOptions,
  ProvisionalRankingPeriods,
  ProvisionalMemberDetail,
} from './provisional/rankings'
import type {
  ProvisionalProjectHealthHistory,
  ProvisionalProjectHealthList,
  ProvisionalProjectHealthOptions,
  ProvisionalProjectHealthPeriods,
  ProvisionalProjectHealthResult,
} from './provisional/project-health'
import { extractLeadRequirements, matchLeads } from './lead-matching'

export interface PublishedRankingsCapability {
  semesters: () => ReadOperation<DraftT62Semester[]>
  runs: (season: string) => ReadOperation<PublishedRankingRunSelector[]>
  rankings: (filters: {
    season: string
    run: string
    role: string
    projectPk: string
    limit: number
    offset: number
  }) => ReadOperation<DraftT62RankingPage>
  shortlistCandidates: (filters: {
    season: string
    run: string
    role: string
    minScore: number
    minCoverage: number
    projectPk: string
    minTenure: number
    limit: number
    offset: number
  }) => ReadOperation<DraftT62RankingPage>
  member: (userPk: string, selection: { season: string; run: string }) => ReadOperation<PublishedMemberResponse>
}

/** Builders must provide confirmed paths and runtime parsers. Types below remain draft
 * until reconciled with backend OpenAPI and moved out of provisional/. No URLs default here.
 */
export interface HorizonReadContractRegistry {
  reviewStatus: 'pending' | 'approved' | 'demo'
  publishedRankings?: PublishedRankingsCapability
  rankingPeriods?: () => ReadOperation<ProvisionalRankingPeriods>
  rankings?: (options: ProvisionalRankingListOptions) => ReadOperation<ProvisionalRankingList>
  member?: (memberId: string, periodId: string) => ReadOperation<ProvisionalMemberDetail>
  rankingHistory?: (
    memberId: string,
    cursor: string | null,
  ) => ReadOperation<ProvisionalRankingHistory>
  healthPeriods?: () => ReadOperation<ProvisionalProjectHealthPeriods>
  projectHealth?: (
    options: ProvisionalProjectHealthOptions,
  ) => ReadOperation<ProvisionalProjectHealthList>
  project?: (projectId: string, periodId: string) => ReadOperation<ProvisionalProjectHealthResult>
  leadMatching?: { extract: (sowText: string) => ReadOperation<{ skills: string[]; domains: string[] }>; candidates: (skills: string[], domains: string[], season?: string) => ReadOperation<import('./lead-matching').LeadMatchResponse> }
  healthHistory?: (
    projectId: string,
    cursor: string | null,
  ) => ReadOperation<ProvisionalProjectHealthHistory>
}

/** The T6.2 public offset API is reviewed and is the sole live rankings capability.
 * The older cursor-based draft operations remain absent and demo gating is unchanged.
 */
export const horizonReadContracts: HorizonReadContractRegistry = Object.freeze({
  reviewStatus: 'approved',
  publishedRankings: Object.freeze({
    semesters: semestersOperation,
    runs: runsOperation,
    rankings: rankingsOperation,
    shortlistCandidates: shortlistCandidatesOperation,
    member: publishedMemberOperation,
  }),
  leadMatching: Object.freeze({ extract: extractLeadRequirements, candidates: matchLeads }),
})

/** Fictional contracts are never approved production contracts. */
export function canUseReadContracts(registry: HorizonReadContractRegistry) {
  return (
    registry.reviewStatus === 'approved' ||
    (import.meta.env.DEV && __HORIZON_DEMO_BUILD_ALLOWED__ && registry.reviewStatus === 'demo')
  )
}
