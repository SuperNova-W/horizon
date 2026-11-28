export type ReadApiErrorKind = 'unavailable' | 'network' | 'http' | 'invalid-response'

export class ReadApiError extends Error {
  readonly kind: ReadApiErrorKind
  readonly status?: number
  constructor(kind: ReadApiErrorKind, message: string, status?: number) {
    super(message)
    this.name = 'ReadApiError'
    this.kind = kind
    this.status = status
  }
}

/** The feature supplies a confirmed endpoint and runtime response validator. */
export interface ReadOperation<T> {
  path: string
  parse: (value: unknown) => T
  method?: 'GET' | 'POST'
  body?: unknown
}

export interface TransportOptions {
  origin: string
  credentials: RequestCredentials
  fetcher?: typeof fetch
  allowPath?: (url: URL) => boolean
  requireDemoResponse?: boolean
  revalidate?: boolean
}

/** Shared HTTP behavior. Horizon reads are public (no sign-in), so no credentials are sent. */
export function createReadTransport(options: TransportOptions) {
  const validators = new Map<string, { etag: string; value: unknown }>()
  return {
    async get<T>(operation: ReadOperation<T>, signal?: AbortSignal): Promise<T> {
      const origin = new URL(options.origin)
      if (!['http:', 'https:'].includes(origin.protocol) || origin.username || origin.password) {
        throw new ReadApiError('unavailable', 'Invalid Horizon API origin.')
      }
      // Reads stay same-origin until a cross-origin deployment is reviewed.
      if (origin.origin !== window.location.origin) {
        throw new ReadApiError(
          'unavailable',
          'Horizon API requests must use the application origin.',
        )
      }
      if (
        !operation.path.startsWith('/') ||
        operation.path.startsWith('//') ||
        /[\\\r\n]/.test(operation.path)
      ) {
        throw new ReadApiError('unavailable', 'Expected a same-origin Horizon read path.')
      }
      const url = new URL(operation.path, origin.origin)
      if (url.origin !== origin.origin || url.hash)
        throw new ReadApiError('unavailable', 'Invalid Horizon read path.')
      if (options.allowPath && !options.allowPath(url))
        throw new ReadApiError(
          'unavailable',
          'This read path is not permitted in this environment.',
        )
      const method = operation.method ?? 'GET'
      const previous = method === 'GET' && options.revalidate ? validators.get(url.href) : undefined
      let response: Response
      try {
        response = await (options.fetcher ?? fetch)(url, {
          method,
          headers: {
            Accept: 'application/json',
            ...(method === 'POST' ? { 'Content-Type': 'application/json' } : {}),
            ...(previous ? { 'If-None-Match': previous.etag } : {}),
          },
          credentials: options.credentials,
          ...(method === 'POST' ? { body: JSON.stringify(operation.body) } : {}),
          redirect: 'error',
          cache: 'no-store',
          signal,
        })
      } catch (error) {
        if (signal?.aborted) throw error
        throw new ReadApiError('network', 'Horizon could not be reached. Please try again.')
      }
      if (options.requireDemoResponse && response.headers.get('x-horizon-demo') !== 'fictional')
        throw new ReadApiError(
          'unavailable',
          'Demo interception was not confirmed. No response will be displayed.',
        )
      if (response.status === 304 && previous) return operation.parse(previous.value)
      if (!response.ok)
        throw new ReadApiError('http', 'Horizon could not complete this request.', response.status)
      if (!response.headers.get('content-type')?.toLowerCase().includes('application/json')) {
        throw new ReadApiError('invalid-response', 'Horizon returned an unexpected response.')
      }
      try {
        const value: unknown = await response.json()
        const parsed = operation.parse(value)
        const etag = response.headers.get('ETag')
        if (method === 'GET' && options.revalidate && etag) {
          if (validators.size >= 32) validators.delete(validators.keys().next().value!)
          validators.set(url.href, { etag, value })
        } else {
          validators.delete(url.href)
        }
        return parsed
      } catch {
        throw new ReadApiError('invalid-response', 'Horizon returned an unexpected response.')
      }
    },
  }
}
