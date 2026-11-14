import { useInfiniteQuery, useQuery } from '@tanstack/react-query'
import { ReadApiError, type ReadOperation } from './client'
import { useHorizonReadClient } from './context'

export const horizonQueryKeys = {
  all: ['horizon'] as const,
  read: (
    scope: string,
    feature: string,
    parameters: Readonly<Record<string, string>>,
    path?: string,
  ) =>
    [
      'horizon',
      scope,
      feature,
      parameters,
      ...(path?.startsWith('/api/v1/') ? [path] : []),
    ] as const,
}

/** No default URL or fabricated domain response types. Register an agreed read contract first. */
export function useHorizonReadQuery<T>({
  feature,
  parameters = {},
  operation,
  available = true,
  staleTime,
  retry,
}: {
  feature: string
  parameters?: Readonly<Record<string, string>>
  operation?: ReadOperation<T>
  available?: boolean
  staleTime?: number
  retry?: boolean | number
}) {
  const client = useHorizonReadClient()
  const permitted =
    available &&
    Boolean(operation) &&
    client.isAvailable() &&
    (client.accessMode === 'live' ||
      (import.meta.env.DEV && __HORIZON_DEMO_BUILD_ALLOWED__ && client.accessMode === 'demo'))
  const result = useQuery({
    queryKey: horizonQueryKeys.read(client.scope, feature, parameters, operation?.path),
    meta: { publicationPath: operation?.path },
    queryFn: ({ signal }) => {
      if (!permitted || !operation)
        throw new ReadApiError('unavailable', 'No approved Horizon read is available.')
      return client.get(operation, signal)
    },
    enabled: permitted,
    ...(staleTime === undefined ? {} : { staleTime }),
    ...(retry === undefined ? {} : { retry }),
  })
  // A disabled query can still have cached results; never show them.
  return {
    ...result,
    data: permitted ? result.data : undefined,
    available: permitted,
  }
}

/** Cursor pagination stays opt-in; the API, not the UI, supplies the next cursor. */
export function useHorizonInfiniteReadQuery<T>({
  feature,
  parameters = {},
  operationForCursor,
  getNextCursor,
  available = true,
}: {
  feature: string
  parameters?: Readonly<Record<string, string>>
  operationForCursor?: (cursor: string | null) => ReadOperation<T>
  getNextCursor: (page: T) => string | null
  available?: boolean
}) {
  const client = useHorizonReadClient()
  const permitted =
    available &&
    Boolean(operationForCursor) &&
    client.isAvailable() &&
    (client.accessMode === 'live' ||
      (import.meta.env.DEV && __HORIZON_DEMO_BUILD_ALLOWED__ && client.accessMode === 'demo'))
  const result = useInfiniteQuery({
    queryKey: [...horizonQueryKeys.read(client.scope, feature, parameters, operation?.path), 'infinite'],
    initialPageParam: null as string | null,
    queryFn: ({ pageParam, signal }) => {
      if (!permitted || !operationForCursor)
        throw new ReadApiError('unavailable', 'No approved Horizon read is available.')
      return client.get(operationForCursor(pageParam), signal)
    },
    getNextPageParam: (lastPage) => getNextCursor(lastPage) ?? undefined,
    enabled: permitted,
  })
  return {
    ...result,
    data: permitted ? result.data : undefined,
    available: permitted,
  }
}
