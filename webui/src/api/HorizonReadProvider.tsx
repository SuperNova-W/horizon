import { useMemo, type ReactNode } from 'react'
import { horizonIntegrations } from '../app/integrations'
import { createHorizonReadClient } from './client'
import { ReadClientContext } from './context'
import { useMockSource } from './data-source'

export function HorizonReadProvider({ children }: { children: ReactNode }) {
  const mockSource = useMockSource()
  const publicClient = useMemo(
    () =>
      createHorizonReadClient({
        origin: window.location.origin,
        enabled: () => horizonIntegrations.readApis,
        revalidate: true,
      }),
    [],
  )
  return (
    <ReadClientContext.Provider value={mockSource ?? publicClient}>
      {children}
    </ReadClientContext.Provider>
  )
}
