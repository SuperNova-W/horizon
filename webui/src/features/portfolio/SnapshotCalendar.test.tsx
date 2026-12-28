import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, it, vi } from 'vitest'
import { renderReadPage } from '../../test/render-read-page'
import { PortfolioDashboard, SnapshotControl } from './PortfolioPages'
import { PortfolioProvider } from './PortfolioProvider'
import { datedSnapshots } from './snapshot-dates'

afterEach(() => vi.unstubAllEnvs())

const snapshots = [
  { id: 'dec-24-late', label: 'Latest Dec 24, 2026 4:14 PM ET' },
  { id: 'dec-24-early', label: 'Published Dec 24, 2026 9:27 AM ET' },
  { id: 'dec-13', label: 'Published Dec 13, 2026' },
  { id: 'nov-08', label: 'Published Nov 08, 2026' },
]

function dashboard() {
  vi.stubEnv('VITE_HORIZON_DATA_SOURCE', 'api')
  return renderReadPage(
    '/dashboard',
    <PortfolioProvider>
      <SnapshotControl />
      <PortfolioDashboard />
    </PortfolioProvider>,
    (url) => ({
      snapshotId: url.searchParams.get('run') ?? 'dec-24-late',
      snapshots,
      projects: [
        {
          id: 'atlas',
          companyId: 'atlas',
          company: 'Atlas',
          name: 'Atlas',
          semester: '',
          status: 'clear',
          summary: '',
          concerns: [],
          activityDays: null,
          openPrs: null,
          reviewLatencyDays: null,
          oldestPrDays: null,
          branchesAhead: null,
          openIssues: null,
        },
      ],
      changes: [],
      publication: { state: 'current', publishedAt: '2026-12-24T21:14:00Z' },
    }),
  )
}
const openCalendar = async (user: ReturnType<typeof userEvent.setup>) => {
  await user.click(await screen.findByRole('button', { name: /View portfolio as of/ }))
  return screen.getByRole('dialog', { name: 'Choose a snapshot date' })
}

it('offers only published days, loads the chosen one and keeps it on project links', async () => {
  const user = userEvent.setup()
  const fetcher = dashboard()
  let calendar = await openCalendar(user)
  expect(within(calendar).getByText('December 2026')).toBeInTheDocument()
  expect(within(calendar).getByRole('button', { name: 'Next month' })).toBeDisabled()
  expect(within(calendar).queryByRole('button', { name: /December 14/ })).not.toBeInTheDocument()
  await user.click(within(calendar).getByRole('button', { name: 'Previous month' }))
  expect(within(calendar).getByRole('button', { name: 'Previous month' })).toBeDisabled()
  await user.click(within(calendar).getByRole('button', { name: 'Sunday, November 8, 2026' }))

  expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  expect(
    screen.getByRole('button', { name: /View portfolio as of November 8, 2026/ }),
  ).toHaveFocus()
  expect(String(fetcher.mock.calls.at(-1)![0])).toContain('/api/v1/portfolio?run=nov-08')
  expect(await screen.findByRole('link', { name: /Atlas/ })).toHaveAttribute(
    'href',
    '/projects/atlas?run=nov-08',
  )

  calendar = await openCalendar(user)
  expect(within(calendar).getByText('November 2026')).toBeInTheDocument()
  await user.click(within(calendar).getByRole('button', { name: 'Latest' }))
  expect(await screen.findByRole('link', { name: /Atlas/ })).toHaveAttribute(
    'href',
    '/projects/atlas?run=dec-24-late',
  )
})

it('lists every run of a day with several, and closes on Escape', async () => {
  const user = userEvent.setup()
  dashboard()
  const calendar = await openCalendar(user)
  expect(
    within(calendar).getByRole('button', { name: 'Published Dec 24, 2026 9:27 AM ET' }),
  ).toHaveAttribute('aria-pressed', 'false')
  await user.keyboard('{Escape}')
  expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  expect(screen.getByRole('button', { name: /View portfolio as of/ })).toHaveFocus()
})

it('reads days only from labels that carry a full date', () => {
  expect(datedSnapshots(snapshots)?.map((entry) => entry.day)).toEqual([
    '2026-12-24',
    '2026-12-24',
    '2026-12-13',
    '2026-11-08',
  ])
  expect(datedSnapshots([{ id: 'a', label: 'Published Dec 3' }])).toBeNull()
  expect(datedSnapshots([])).toBeNull()
})
