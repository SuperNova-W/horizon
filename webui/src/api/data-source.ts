import { createContext, useContext } from 'react'
import type { HorizonReadClient } from './client'

export function parseDataSource(value: string | undefined) {
  if (!value || value === 'api') return 'api'
  if (value === 'mock') return 'mock'
  throw new Error('VITE_HORIZON_DATA_SOURCE must be mock or api.')
}

export const MockSourceContext = createContext<HorizonReadClient | null>(null)

export function useMockSource() {
  return useContext(MockSourceContext)
}

export function mockSourceAllowed() {
  return (
    import.meta.env.DEV &&
    __HORIZON_DEMO_BUILD_ALLOWED__ &&
    import.meta.env.VITE_HORIZON_DATA_SOURCE === 'mock'
  )
}

export async function loadMockSource() {
  // This explicit development boundary is folded away in production builds.
  if (mockSourceAllowed()) {
    return (await import('../mocks/horizon/fixtures')).mockSource
  }
  return null
}
