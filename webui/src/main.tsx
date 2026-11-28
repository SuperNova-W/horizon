import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { BrowserRouter } from 'react-router-dom'
import { App, type AppExperience } from './app/App'
import type { HorizonReadClient } from './api/client'
import './styles.css'
import './features/portfolio/portfolio.css'

const root = createRoot(document.getElementById('root')!)
function render(experience?: AppExperience, mockSource?: HorizonReadClient | null) {
  root.render(
    <StrictMode>
      <BrowserRouter>
        <App experience={experience} mockSource={mockSource} />
      </BrowserRouter>
    </StrictMode>,
  )
}

// Both conditions are replaced at build time. Production cannot import fixture sources.
if (
  import.meta.env.DEV &&
  __HORIZON_DEMO_BUILD_ALLOWED__ &&
  import.meta.env.VITE_HORIZON_DATA_SOURCE === 'mock'
) {
  import('./api/data-source')
    .then(({ loadMockSource }) => loadMockSource())
    .then((source) => {
      if (!source) throw new Error('The explicit development fixture source is unavailable.')
      render(undefined, source)
    })
    .catch(() => {
      root.render(
        <main className="startup-error">
          <h1>Local fixture unavailable</h1>
          <p>No data requests were enabled. Fix the fixture source and reload.</p>
        </main>,
      )
    })
} else if (
  import.meta.env.DEV &&
  __HORIZON_DEMO_BUILD_ALLOWED__ &&
  import.meta.env.VITE_HORIZON_DEMO === 'true'
) {
  import('./demo/browser')
    .then(async ({ startDemoExperience }) => render(await startDemoExperience()))
    .catch(() => {
      // Never fall back to live requests when interception is unavailable.
      root.render(
        <main className="startup-error">
          <h1>Demo environment unavailable</h1>
          <p>
            No data requests were enabled. Use the local demo server in a browser supporting service
            workers, then reload.
          </p>
        </main>,
      )
    })
} else {
  render()
}
