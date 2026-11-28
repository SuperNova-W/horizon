import { useQueryClient } from '@tanstack/react-query'
import type { ReadOperation } from './client'
import { useHorizonReadClient } from './context'
import {
  canUseHorizonReadClient,
  horizonReadQueryOptions,
  useHorizonReadQuery,
} from './use-horizon-query'

function publicationAlias<T>(operation: ReadOperation<T>) {
  const run = new URL(operation.path, window.location.origin).searchParams.get('run')
  return run === 'current' || run === 'latest' ? run : undefined
}

function projectReadSettings<T>(operation: ReadOperation<T>) {
  return {
    feature: 'public-projects',
    parameters: { request: operation.path },
    operation,
    publicationAlias: publicationAlias(operation),
    staleTime: operation.path.includes('/sow-timeline?') ? 5_000 : undefined,
  }
}

export function usePublicProjectQuery<T>(operation: ReadOperation<T>, enabled = true) {
  return useHorizonReadQuery<T>({ ...projectReadSettings(operation), available: enabled })
}

export function useProjectPrefetch() {
  const queries = useQueryClient()
  const client = useHorizonReadClient()
  return <T>(operation: ReadOperation<T>) => {
    if (!canUseHorizonReadClient(client)) return Promise.resolve()
    return queries.prefetchQuery(
      horizonReadQueryOptions({ client, ...projectReadSettings(operation) }),
    )
  }
}
