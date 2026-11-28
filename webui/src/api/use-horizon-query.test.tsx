import { act, renderHook, waitFor } from '@testing-library/react'
import { QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { createHorizonReadClient } from './client'
import { ReadClientContext } from './context'
import { createHorizonQueryClient } from './query-client'
import { HorizonReadProvider } from './HorizonReadProvider'
import { horizonQueryKeys, useHorizonReadQuery } from './use-horizon-query'

const operation = {
  path: '/test-only/hook',
  parse: (value: unknown) => {
    if (typeof value !== 'string') throw new Error('Invalid fixture')
    return value
  },
}

describe('Horizon React Query integration', () => {
  it('fetches through the typed client without sign-in, caches by parameters, and supports refetch', async () => {
    const queryClient = createHorizonQueryClient()
    const fetcher = vi
      .fn()
      .mockImplementation(
        async () =>
          new Response('"test-only-result"', { headers: { 'content-type': 'application/json' } }),
      )
    let enabled = true
    const client = createHorizonReadClient({
      origin: window.location.origin,
      enabled: () => enabled,
      fetcher,
    })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>
        <ReadClientContext.Provider value={client}>{children}</ReadClientContext.Provider>
      </QueryClientProvider>
    )
    const { result, rerender, unmount } = renderHook(
      () =>
        useHorizonReadQuery({
          feature: 'fixture',
          parameters: { period: 'fixture-period' },
          operation,
        }),
      { wrapper },
    )
    await waitFor(() => expect(result.current.data).toBe('test-only-result'))
    expect(
      queryClient.getQueryData(
        horizonQueryKeys.read('live', 'fixture', { period: 'fixture-period' }),
      ),
    ).toBe('test-only-result')
    rerender()
    expect(fetcher).toHaveBeenCalledOnce()
    await act(async () => {
      await result.current.refetch()
    })
    expect(fetcher).toHaveBeenCalledTimes(2)
    enabled = false
    rerender()
    expect(result.current.data).toBeUndefined()
    expect(result.current.available).toBe(false)
    unmount()
    queryClient.clear()
  })

  it('permits the approved public read and never attaches identity', async () => {
    const fetcher = vi.fn()
    vi.stubGlobal('fetch', fetcher)
    const queryClient = createHorizonQueryClient()
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>
        <HorizonReadProvider>{children}</HorizonReadProvider>
      </QueryClientProvider>
    )
    const { result, unmount } = renderHook(
      () => useHorizonReadQuery({ feature: 'fixture', operation }),
      { wrapper },
    )
    await act(async () => {
      await Promise.resolve()
    })
    expect(result.current.available).toBe(true)
    await act(async () => {
      await result.current.refetch()
    })
    expect(result.current.data).toBeUndefined()
    expect(fetcher).toHaveBeenCalled()
    expect(fetcher.mock.calls.every((call) => call[1]?.credentials === 'omit')).toBe(true)
    unmount()
    queryClient.clear()
  })
})
