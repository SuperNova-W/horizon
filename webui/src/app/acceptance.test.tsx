import { render, screen } from '@testing-library/react'
import { MemoryRouter, Routes, Route } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { AppearanceProvider } from '../theme/AppearanceProvider'
import { AppLayout } from '../components/layout/AppLayout'
import { ScoreBar } from '../components/ui/ScoreBar'
import { isRunStale } from '../api/publication'

describe('T6.1 open access and shared components', () => {
  it('shows ranking navigation to everyone, with no sign-in or sign-out controls', () => {
    render(
      <AppearanceProvider>
        <MemoryRouter>
          <Routes>
            <Route element={<AppLayout />} path="/" />
          </Routes>
        </MemoryRouter>
      </AppearanceProvider>,
    )
    expect(screen.getAllByRole('link', { name: 'Member Rankings' }).length).toBeGreaterThan(0)
    expect(screen.queryByText(/sign in|sign out|sign-in details/i)).not.toBeInTheDocument()
  })
  it('preserves missing scores and uses only explicit meter bounds', () => {
    render(
      <>
        <ScoreBar value={75} maximum={100} label="Test score" />
        <ScoreBar value={null} maximum={100} label="Missing" />
      </>,
    )
    expect(screen.getByRole('meter', { name: 'Test score' })).toHaveAttribute('value', '75')
    expect(screen.getByLabelText('Missing: not available')).toHaveTextContent('Not available')
    expect(screen.queryByRole('meter', { name: 'Missing' })).not.toBeInTheDocument()
  })
  it('marks run age strictly greater than eight days and never substitutes cache age', () => {
    const now = Date.parse('2026-11-08T12:00:00Z')
    expect(isRunStale('2026-10-31T12:00:00Z', now)).toBe(false)
    expect(isRunStale('2026-10-31T11:59:59Z', now)).toBe(true)
    expect(isRunStale(null, now)).toBeNull()
    expect(isRunStale('bad date', now)).toBeNull()
  })
})
