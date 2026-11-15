import { QueryCache, QueryClient } from '@tanstack/react-query'
import { ReadApiError } from './client'

type PublicationPoint = { runId?: string; asOf?: string }

function publicationPoint(data: unknown): PublicationPoint | undefined {
  if (Array.isArray(data)) {
    const current = data.find(
      (row) => row && typeof row === 'object' && 'isCurrent' in row && row.isCurrent === true,
    ) as PublicationPoint | undefined
    return current
  }
  if (!data || typeof data !== 'object' || !('meta' in data)) return undefined
  return (data as { meta?: PublicationPoint }).meta
}

function keepNewestPublication(previous: unknown, next: unknown) {
  const oldPoint = publicationPoint(previous)
  const newPoint = publicationPoint(next)
  if (oldPoint?.asOf && newPoint?.asOf) {
    const oldTime = Date.parse(oldPoint.asOf)
    const newTime = Date.parse(newPoint.asOf)
    if (Number.isFinite(oldTime) && Number.isFinite(newTime) && newTime < oldTime) return previous
  }
  return next
}

function publicationIdentity(path: string, scope: string) {
  const url = new URL(path, window.location.origin)
  const parts = url.pathname.split('/').filter(Boolean)
  if (parts[0] !== 'api' || parts[1] !== 'v1' || !['rankings', 'projects'].includes(parts[2] ?? ''))
    return undefined
  const domain = parts[2]!
  const season = url.searchParams.get('season')
  if (!season) return undefined
  const isRunList = parts[3] === 'runs'
  return { domain, season, scope, isRunList, url }
}

export function createHorizonQueryClient() {
  const current = new Map<string, { runId: string; asOf?: string }>()
  const cache = new QueryCache({
    onSuccess(data, query) {
      const path = query.meta?.publicationPath
      if (typeof path !== 'string' || data === null || typeof data !== 'object') return
      const identity = publicationIdentity(path, String(query.queryKey[1] ?? ''))
      if (!identity) return
      const alias = query.meta?.publicationAlias
      const requestedRun = identity.url.searchParams.get('run')
      const isCurrentRead =
        alias === 'current' ||
        (['current', 'latest'].includes(requestedRun ?? '') && !identity.isRunList)
      if (!identity.isRunList && !isCurrentRead) return
      const point = publicationPoint(data)
      if (!point?.runId) return
      const key = JSON.stringify([identity.scope, identity.domain, identity.season])
      const previous = current.get(key)
      if (previous?.asOf && point.asOf && Date.parse(point.asOf) < Date.parse(previous.asOf)) return
      if (current.size >= 64 && !current.has(key)) current.delete(current.keys().next().value!)
      current.set(key, { runId: point.runId, asOf: point.asOf })
      if (previous && previous.runId !== point.runId) {
        const affected = (entry: {
          queryKey: readonly unknown[]
          meta?: Record<string, unknown>
        }) => {
          if (entry.queryKey[0] !== 'horizon' || entry.queryKey[1] !== identity.scope) return false
          const candidatePath = entry.meta?.publicationPath
          if (typeof candidatePath !== 'string') return false
          const candidate = publicationIdentity(candidatePath, identity.scope)
          if (
            !candidate ||
            candidate.domain !== identity.domain ||
            candidate.season !== identity.season
          )
            return false
          if (candidate.isRunList) return true
          const candidateAlias = entry.meta?.publicationAlias
          const candidateRun = candidate.url.searchParams.get('run')
          return candidateAlias === 'current' || ['current', 'latest'].includes(candidateRun ?? '')
        }
        client.removeQueries({ type: 'inactive', predicate: affected })
        void client.invalidateQueries({ predicate: affected }, { cancelRefetch: false })
      }
    },
  })
  const client = new QueryClient({
    queryCache: cache,
    defaultOptions: {
      queries: {
        staleTime: 60_000,
        gcTime: 5 * 60_000,
        refetchOnWindowFocus: true,
        structuralSharing: keepNewestPublication,
        retry: (failureCount, error) => {
          if (error instanceof ReadApiError && !['network', 'http'].includes(error.kind))
            return false
          if (error instanceof ReadApiError && error.status && error.status < 500) return false
          return failureCount < 2
        },
      },
    },
  })
  cache.subscribe((event) => {
    if (event.type !== 'added' || cache.getAll().length <= 128) return
    const inactive = cache
      .getAll()
      .filter(
        (query) =>
          query !== event.query && !query.getObserversCount() && query.state.fetchStatus === 'idle',
      )
    inactive.sort((a, b) => a.state.dataUpdatedAt - b.state.dataUpdatedAt)
    for (const query of inactive.slice(0, cache.getAll().length - 128)) cache.remove(query)
  })
  return client
}
