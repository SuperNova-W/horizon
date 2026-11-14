import { useMemo, type ReactNode } from 'react'
import { horizonIntegrations } from '../app/integrations'
import { createHorizonReadClient } from './client'
import { ReadClientContext } from './context'

export function HorizonReadProvider({ children }: { children: ReactNode }) {
  const client = useMemo(
    () =>
      createHorizonReadClient({
        origin: window.location.origin,
        enabled: () => horizonIntegrations.readApis,
      }),
    [],
  )
  return <ReadClientContext.Provider value={client}>{children}</ReadClientContext.Provider>
}
