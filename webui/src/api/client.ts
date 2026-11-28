import { createReadTransport, ReadApiError, type ReadOperation } from './transport'
export { ReadApiError } from './transport'
export type { ReadOperation, ReadApiErrorKind } from './transport'

export interface ReadClientOptions {
  origin: string
  enabled: () => boolean
  fetcher?: typeof fetch
  revalidate?: boolean
}
export interface HorizonReadClient {
  readonly accessMode: 'live' | 'demo'
  readonly scope: string
  isAvailable(): boolean
  get<T>(operation: ReadOperation<T>, signal?: AbortSignal): Promise<T>
}

/** Live client. Horizon is open to everyone, so reads carry no token or cookies. */
export function createHorizonReadClient(options: ReadClientOptions): HorizonReadClient {
  const transport = createReadTransport({
    ...options,
    credentials: 'omit',
    revalidate: options.revalidate ?? true,
  })
  return {
    accessMode: 'live',
    scope: 'live',
    isAvailable: options.enabled,
    async get<T>(operation: ReadOperation<T>, signal?: AbortSignal): Promise<T> {
      if (!options.enabled())
        throw new ReadApiError('unavailable', 'Horizon read APIs are not connected yet.')
      return transport.get(operation, signal)
    },
  }
}
