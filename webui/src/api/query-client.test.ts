import { QueryObserver } from '@tanstack/react-query'
import { describe, expect, it, vi } from 'vitest'
import { createHorizonQueryClient } from './query-client'

describe('Horizon publication query cache', () => {
  it('deduplicates in-flight reads, holds fresh results and shows stale data during revalidation', async () => {
    const client = createHorizonQueryClient()
    const queryKey = ['horizon', 'live', 'member', { userPk: 'fixture' }]
    const queryFn = vi.fn().mockResolvedValue('first')
    try {
      const options = { queryKey, queryFn }
      expect(await Promise.all([client.fetchQuery(options), client.fetchQuery(options)])).toEqual([
        'first',
        'first',
      ])
      expect(await client.fetchQuery(options)).toBe('first')
      expect(queryFn).toHaveBeenCalledTimes(1)
      client.setQueryData(queryKey, 'first', { updatedAt: Date.now() - 61_000 })
      queryFn.mockResolvedValue('revalidated')
      const observer = new QueryObserver(client, options)
      const unsubscribe = observer.subscribe(() => {})
      expect(observer.getCurrentResult()).toMatchObject({ data: 'first', isFetching: true })
      await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe('revalidated'))
      unsubscribe()
      expect(queryFn).toHaveBeenCalledTimes(2)
    } finally {
      client.clear()
    }
  })

  it('refreshes only the same-scope domain and season current views when its pointer moves', async () => {
    const client = createHorizonQueryClient()
    const season = 'FALL-2026'
    const currentPath = `/api/v1/rankings?season=${season}&run=current`
    const runListPath = `/api/v1/rankings/runs?season=${season}`
    const currentKey = ['horizon', 'live', 'rankings-current', { season }, currentPath]
    const pinnedKey = [
      'horizon',
      'live',
      'rankings-pinned',
      { season, runId: 'run-one' },
      `/api/v1/rankings?season=${season}&run=run-one`,
    ]
    const foreignScopeKey = [
      'horizon',
      'demo:fictional',
      'rankings-current',
      { season },
      currentPath,
    ]
    const otherDomainKey = [
      'horizon',
      'live',
      'projects-current',
      { season },
      `/api/v1/projects?season=${season}&run=current`,
    ]
    const otherSeasonKey = [
      'horizon',
      'live',
      'rankings-current',
      { season: 'SPRING-2027' },
      '/api/v1/rankings?season=SPRING-2027&run=current',
    ]
    try {
      await client.fetchQuery({
        queryKey: currentKey,
        meta: { publicationPath: currentPath, publicationAlias: 'current' },
        queryFn: async () => ({ meta: { runId: 'run-one', asOf: '2026-11-01T00:00:00Z' } }),
      })
      const runListKey = ['horizon', 'live', 'ranking-runs', { season }, runListPath]
      await client.fetchQuery({
        queryKey: runListKey,
        meta: { publicationPath: runListPath },
        queryFn: async () => [{ runId: 'run-one', asOf: '2026-11-01T00:00:00Z', isCurrent: true }],
      })
      for (const [queryKey, path] of [
        [pinnedKey, '/api/v1/rankings?season=FALL-2026&run=run-one'],
        [foreignScopeKey, currentPath],
        [otherDomainKey, '/api/v1/projects?season=FALL-2026&run=current'],
        [otherSeasonKey, '/api/v1/rankings?season=SPRING-2027&run=current'],
      ] as const) {
        await client.fetchQuery({
          queryKey,
          meta: {
            publicationPath: path,
            ...(path.includes('run=current') ? { publicationAlias: 'current' } : {}),
          },
          queryFn: async () => ({ preserved: true }),
        })
      }
      await client.fetchQuery({
        queryKey: currentKey,
        staleTime: 0,
        meta: { publicationPath: currentPath, publicationAlias: 'current' },
        queryFn: async () => ({ meta: { runId: 'run-two', asOf: '2026-11-08T00:00:00Z' } }),
      })
      expect(client.getQueryData(currentKey)).toEqual({
        meta: { runId: 'run-two', asOf: '2026-11-08T00:00:00Z' },
      })
      expect(client.getQueryData(runListKey)).toBeUndefined()
      expect(client.getQueryData(pinnedKey)).toEqual({ preserved: true })
      expect(client.getQueryData(foreignScopeKey)).toEqual({ preserved: true })
      expect(client.getQueryData(otherDomainKey)).toEqual({ preserved: true })
      expect(client.getQueryData(otherSeasonKey)).toEqual({ preserved: true })
    } finally {
      client.clear()
    }
  })

  it('does not let a late older current response move the pointer backward', async () => {
    const client = createHorizonQueryClient()
    const season = 'FALL-2026'
    const path = `/api/v1/rankings?season=${season}&run=current`
    const runListPath = `/api/v1/rankings/runs?season=${season}`
    const runListKey = ['horizon', 'live', 'ranking-runs', { season }, runListPath]
    try {
      await client.fetchQuery({
        queryKey: ['horizon', 'live', 'current-new', { season }, path],
        meta: { publicationPath: path, publicationAlias: 'current' },
        queryFn: async () => ({ meta: { runId: 'run-new', asOf: '2026-11-08T00:00:00Z' } }),
      })
      await client.fetchQuery({
        queryKey: runListKey,
        meta: { publicationPath: runListPath },
        queryFn: async () => [{ runId: 'run-new', asOf: '2026-11-08T00:00:00Z', isCurrent: true }],
      })
      await client.fetchQuery({
        queryKey: ['horizon', 'live', 'current-old-page', { season }, path],
        meta: { publicationPath: path, publicationAlias: 'current' },
        queryFn: async () => ({ meta: { runId: 'run-old', asOf: '2026-11-01T00:00:00Z' } }),
      })
      expect(client.getQueryData(runListKey)).toEqual([
        { runId: 'run-new', asOf: '2026-11-08T00:00:00Z', isCurrent: true },
      ])
    } finally {
      client.clear()
    }
  })
})
