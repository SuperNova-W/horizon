/** Existing cursor-based provisional feature hooks remain separate from published offset reads. */
import {
  canUseReadContracts,
  horizonReadContracts,
  type HorizonReadContractRegistry,
} from '../registry'
import {
  useHorizonInfiniteReadQuery,
  useHorizonReadQuery,
  horizonQueryKeys,
} from '../../use-horizon-query'
import { useHorizonReadClient } from '../../context'
import { useQuery } from '@tanstack/react-query'
import type { DraftT62RankingPage, DraftT62Semester, PublishedMemberResponse, PublishedRankingRunSelector } from './t62'
import type { ProvisionalReadOptions } from './common'

function listKey(options: ProvisionalReadOptions): Readonly<Record<string, string>> {
  return {
    period: options.periodId,
    pageSize: String(options.pageSize ?? ''),
    filters: JSON.stringify(
      Object.entries(options.filters ?? {}).sort(([a], [b]) => a.localeCompare(b)),
    ),
  }
}

export function useProvisionalRankingPeriods(registry = horizonReadContracts) {
  return useHorizonReadQuery({
    feature: 'ranking-periods',
    operation: canUseReadContracts(registry) ? registry.rankingPeriods?.() : undefined,
  })
}
export function useProvisionalMemberRankings(
  options: Omit<ProvisionalReadOptions, 'cursor'>,
  registry = horizonReadContracts,
) {
  const build = canUseReadContracts(registry) ? registry.rankings : undefined
  return useHorizonInfiniteReadQuery({
    feature: 'rankings',
    parameters: listKey(options),
    available: Boolean(options.periodId),
    operationForCursor: build ? (cursor) => build({ ...options, cursor }) : undefined,
    getNextCursor: (page) => page.page.nextCursor,
  })
}
export function useProvisionalMemberProfile(
  memberId: string,
  periodId: string,
  registry = horizonReadContracts,
) {
  return useHorizonReadQuery({
    feature: 'member',
    parameters: { memberId, periodId },
    available: Boolean(memberId && periodId),
    operation: canUseReadContracts(registry) ? registry.member?.(memberId, periodId) : undefined,
  })
}
export function useProvisionalRankingHistory(memberId: string, registry = horizonReadContracts) {
  const build = canUseReadContracts(registry) ? registry.rankingHistory : undefined
  return useHorizonInfiniteReadQuery({
    feature: 'ranking-history',
    parameters: { memberId },
    available: Boolean(memberId),
    operationForCursor: build ? (cursor) => build(memberId, cursor) : undefined,
    getNextCursor: (page) => page.page.nextCursor,
  })
}
export function useProvisionalHealthPeriods(registry = horizonReadContracts) {
  return useHorizonReadQuery({
    feature: 'health-periods',
    operation: canUseReadContracts(registry) ? registry.healthPeriods?.() : undefined,
  })
}
export function useProvisionalProjectHealth(
  options: Omit<ProvisionalReadOptions, 'cursor'>,
  registry = horizonReadContracts,
) {
  const build = canUseReadContracts(registry) ? registry.projectHealth : undefined
  return useHorizonInfiniteReadQuery({
    feature: 'project-health',
    parameters: listKey(options),
    available: Boolean(options.periodId),
    operationForCursor: build ? (cursor) => build({ ...options, cursor }) : undefined,
    getNextCursor: (page) => page.page.nextCursor,
  })
}
export function useProvisionalProjectDetails(
  projectId: string,
  periodId: string,
  registry = horizonReadContracts,
) {
  return useHorizonReadQuery({
    feature: 'project',
    parameters: { projectId, periodId },
    available: Boolean(projectId && periodId),
    operation: canUseReadContracts(registry) ? registry.project?.(projectId, periodId) : undefined,
  })
}
export function useProvisionalHealthHistory(
  projectId: string,
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const build = canUseReadContracts(registry) ? registry.healthHistory : undefined
  return useHorizonInfiniteReadQuery({
    feature: 'health-history',
    parameters: { projectId },
    available: Boolean(projectId),
    operationForCursor: build ? (cursor) => build(projectId, cursor) : undefined,
    getNextCursor: (page) => page.page.nextCursor,
  })
}

/** Approved T6.2 published offset reads share the established registry and query seam. */

export interface PublishedProjectChoice {
  projectPk: string
  projectName: string
  optionLabel: string
}

export function usePublishedSemesters(
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const capability = canUseReadContracts(registry) ? registry.publishedRankings : undefined
  return useHorizonReadQuery<DraftT62Semester[]>({
    feature: 'published-semesters',
    operation: capability?.semesters(),
  })
}

export function usePublishedRankingRuns(
  season: string,
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const capability = canUseReadContracts(registry) ? registry.publishedRankings : undefined
  return useHorizonReadQuery<PublishedRankingRunSelector[]>({
    feature: 'published-ranking-runs',
    parameters: { season },
    available: Boolean(season),
    operation: capability?.runs(season),
  })
}

export function usePublishedRankings(
  filters: {
    season: string
    runId: string
    runAlias?: string
    role: string
    projectPk: string
    limit: number
    offset: number
  },
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const capability = canUseReadContracts(registry) ? registry.publishedRankings : undefined
  const { runId, runAlias, ...parameters } = filters
  return useHorizonReadQuery<DraftT62RankingPage>({
    feature: 'published-rankings',
    parameters: {
      ...Object.fromEntries(Object.entries(parameters).map(([key, value]) => [key, String(value)])),
      runId,
    },
    available: Boolean(filters.season && runId),
    staleTime: 0,
    publicationAlias: runAlias === 'current' ? 'current' : undefined,
    operation: capability?.rankings({
      season: filters.season,
      run: runId,
      role: filters.role,
      projectPk: filters.projectPk,
      limit: filters.limit,
      offset: filters.offset,
    }),
  })
}

export function usePublishedShortlistCandidates(
  filters: {
    season: string
    runId: string
    role: string
    minScore: number
    minCoverage: number
    projectPk: string
    minTenure: number
    valid: boolean
    limit: number
    offset: number
  },
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const capability = canUseReadContracts(registry) ? registry.publishedRankings : undefined
  return useHorizonReadQuery<DraftT62RankingPage>({
    feature: 'published-shortlist-candidates',
    parameters: {
      ...Object.fromEntries(
        Object.entries(filters).map(([key, value]) => [key, String(value)]),
      ),
    },
    available: Boolean(filters.season && filters.runId && filters.valid),
    staleTime: 0,
    operation: capability?.shortlistCandidates({
      season: filters.season,
      run: filters.runId,
      role: filters.role,
      minScore: filters.minScore,
      minCoverage: filters.minCoverage,
      projectPk: filters.projectPk,
      minTenure: filters.minTenure,
      limit: filters.limit,
      offset: filters.offset,
    }),
  })
}

export function usePublishedMember(
  userPk: string,
  selection: { season: string; run: string },
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const capability = canUseReadContracts(registry) ? registry.publishedRankings : undefined
  return useHorizonReadQuery<PublishedMemberResponse>({
    feature: 'published-member',
    parameters: { userPk, season: selection.season, run: selection.run },
    available: Boolean(userPk && selection.season && selection.run),
    staleTime: 0,
    publicationAlias: selection.run === 'current' ? 'current' : undefined,
    operation: capability?.member(userPk, selection),
  })
}

export function usePublishedProjectChoices(
  season: string,
  runId: string,
  enabled: boolean,
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const client = useHorizonReadClient()
  const capability = canUseReadContracts(registry) ? registry.publishedRankings : undefined
  return useQuery({
    queryKey: horizonQueryKeys.read(client.scope, 'published-project-choices', { season, runId }),
    enabled: Boolean(enabled && season && runId && capability && client.isAvailable()),
    staleTime: 0,
    retry: false,
    queryFn: async ({ signal }): Promise<PublishedProjectChoice[]> => {
      if (!capability) throw new Error('No approved published rankings contract is available.')
      const first = await client.get(
        capability.rankings({
          season,
          run: runId,
          role: 'engineer',
          projectPk: '',
          limit: 200,
          offset: 0,
        }),
        signal,
      )
      if (first.meta.runId !== runId)
        throw new Error('The selected published run changed while loading project choices. Please retry.')
      const rows = [...first.data]
      for (let offset = first.page.limit; offset < first.page.total; offset += first.page.limit) {
        const page = await client.get(
          capability.rankings({
            season,
            run: first.meta.runId,
            role: 'engineer',
            projectPk: '',
            limit: first.page.limit,
            offset,
          }),
          signal,
        )
        if (page.meta.runId !== first.meta.runId)
          throw new Error('The published run changed while loading project choices. Please retry.')
        rows.push(...page.data)
      }
      const projects = new Map<
        string,
        { projectPk: string; projectName: string; contexts: Set<string> }
      >()
      for (const row of rows) {
        const project = projects.get(row.projectPk) ?? {
          projectPk: row.projectPk,
          projectName: row.projectName,
          contexts: new Set<string>(),
        }
        if (row.comparisonGroupLabel) project.contexts.add(row.comparisonGroupLabel)
        projects.set(row.projectPk, project)
      }
      const choices = [...projects.values()]
      const nameCounts = new Map<string, number>()
      for (const project of choices)
        nameCounts.set(project.projectName, (nameCounts.get(project.projectName) ?? 0) + 1)
      const contextCounts = new Map<string, number>()
      for (const project of choices) {
        const context = [...project.contexts].sort().join(', ')
        const key = JSON.stringify([project.projectName, context])
        contextCounts.set(key, (contextCounts.get(key) ?? 0) + 1)
      }
      return choices
        .map((project) => {
          const context = [...project.contexts].sort().join(', ')
          const contextKey = JSON.stringify([project.projectName, context])
          const disambiguator =
            context && contextCounts.get(contextKey) === 1 ? context : project.projectPk
          return {
            ...project,
            optionLabel:
              nameCounts.get(project.projectName) === 1
                ? project.projectName
                : `${project.projectName} · ${disambiguator}`,
          }
        })
        .sort(
          (a, b) =>
            a.projectName.localeCompare(b.projectName) || a.projectPk.localeCompare(b.projectPk),
        )
    },
  })
}

export function usePublishedShortlistProjectChoices(
  season: string,
  runId: string,
  registry: HorizonReadContractRegistry = horizonReadContracts,
) {
  const client = useHorizonReadClient()
  const capability = canUseReadContracts(registry) ? registry.publishedRankings : undefined
  return useQuery({
    queryKey: horizonQueryKeys.read(client.scope, 'shortlist-project-choices', { season, runId }),
    enabled: Boolean(season && runId && capability && client.isAvailable()),
    staleTime: 0,
    retry: false,
    queryFn: async ({ signal }): Promise<PublishedProjectChoice[]> => {
      if (!capability) throw new Error('No approved published rankings contract is available.')
      const rows: DraftT62RankingPage['data'] = []
      for (const role of ['engineer', 'tech_lead']) {
        const first = await client.get(
          capability.rankings({ season, run: runId, role, projectPk: '', limit: 200, offset: 0 }),
          signal,
        )
        if (first.meta.runId !== runId)
          throw new Error('The selected published run changed while loading project choices. Please retry.')
        rows.push(...first.data)
        for (let offset = first.page.limit; offset < first.page.total; offset += first.page.limit) {
          const page = await client.get(
            capability.rankings({ season, run: first.meta.runId, role, projectPk: '', limit: first.page.limit, offset }),
            signal,
          )
          if (page.meta.runId !== runId)
            throw new Error('The selected published run changed while loading project choices. Please retry.')
          rows.push(...page.data)
        }
      }
      const projects = new Map<string, { projectPk: string; projectName: string }>()
      for (const row of rows)
        projects.set(row.projectPk, { projectPk: row.projectPk, projectName: row.projectName })
      const choices = [...projects.values()]
      const nameCounts = new Map<string, number>()
      for (const project of choices)
        nameCounts.set(project.projectName, (nameCounts.get(project.projectName) ?? 0) + 1)
      return choices
        .map((project) => ({
          ...project,
          optionLabel:
            nameCounts.get(project.projectName) === 1
              ? project.projectName
              : `${project.projectName} · ${project.projectPk}`,
        }))
        .sort((a, b) =>
          a.projectName < b.projectName ? -1 : a.projectName > b.projectName ? 1 : a.projectPk < b.projectPk ? -1 : 1,
        )
    },
  })
}
