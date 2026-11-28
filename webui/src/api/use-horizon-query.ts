import { useInfiniteQuery, useQuery, type QueryFunctionContext } from '@tanstack/react-query'
import { ReadApiError, type HorizonReadClient, type ReadOperation } from './client'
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

export function canUseHorizonReadClient(client: HorizonReadClient, available = true) {
  return (
    available &&
    client.isAvailable() &&
    (client.accessMode === 'live' ||
      (import.meta.env.DEV && __HORIZON_DEMO_BUILD_ALLOWED__ && client.accessMode === 'demo'))
  )
}

export function horizonReadQueryOptions<T>({
  client,
  feature,
  parameters = {},
  operation,
  available = true,
  publicationAlias,
  staleTime,
  retry,
}: {
  client: HorizonReadClient
  feature: string
  parameters?: Readonly<Record<string, string>>
  operation?: ReadOperation<T>
  available?: boolean
  publicationAlias?: string
  staleTime?: number
  retry?: boolean | number
}) {
  const permitted = canUseHorizonReadClient(client, available && Boolean(operation))
  return {
    queryKey: horizonQueryKeys.read(client.scope, feature, parameters, operation?.path),
    meta: {
      publicationPath: operation?.path,
      ...(publicationAlias ? { publicationAlias } : {}),
    },
    queryFn: ({ signal }: QueryFunctionContext) => {
      if (!permitted || !operation)
        throw new ReadApiError('unavailable', 'No approved Horizon read is available.')
      return client.get(operation, signal)
    },
    enabled: permitted,
    ...(staleTime === undefined ? {} : { staleTime }),
    ...(retry === undefined ? {} : { retry }),
  }
}

/** Shared public read hook; disabled queries never expose cached data. */
export function useHorizonReadQuery<T>({
  feature,
  parameters = {},
  operation,
  available = true,
  publicationAlias,
  staleTime,
  retry,
}: {
  feature: string
  parameters?: Readonly<Record<string, string>>
  operation?: ReadOperation<T>
  available?: boolean
  publicationAlias?: string
  staleTime?: number
  retry?: boolean | number
}) {
  const client = useHorizonReadClient()
  const options = horizonReadQueryOptions({
    client,
    feature,
    parameters,
    operation,
    available,
    publicationAlias,
    staleTime,
    retry,
  })
  const result = useQuery(options)
  return {
    ...result,
    data: options.enabled ? result.data : undefined,
    available: options.enabled,
  }
}

/** Cursor pagination remains opt-in and only keys from a registered builder. */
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
  const permitted = canUseHorizonReadClient(client, available && Boolean(operationForCursor))
  const firstOperation = permitted && operationForCursor ? operationForCursor(null) : undefined
  const result = useInfiniteQuery({
    queryKey: [
      ...horizonQueryKeys.read(client.scope, feature, parameters, firstOperation?.path),
      'infinite',
    ],
    meta: { publicationPath: firstOperation?.path },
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
