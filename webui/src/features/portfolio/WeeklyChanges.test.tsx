import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, it, vi } from 'vitest'
import type { PortfolioChangeItem } from '../../api/contracts/provisional/portfolio'
import { renderReadPage } from '../../test/render-read-page'
import { PortfolioProvider } from './PortfolioProvider'
import { PortfolioDashboard } from './PortfolioPages'

afterEach(() => vi.unstubAllEnvs())

function item(key: string, values: Partial<PortfolioChangeItem>): PortfolioChangeItem {
  return {
    key,
    category: 'delivery',
    direction: 'improved',
    notable: false,
    message: key,
    previous: null,
    current: null,
    previousStatus: null,
    currentStatus: null,
    titles: [],
    ...values,
  }
}

function dashboard(items: Record<string, PortfolioChangeItem[]>) {
  vi.stubEnv('VITE_HORIZON_DATA_SOURCE', 'api')
  renderReadPage(
    '/dashboard',
    <PortfolioProvider>
      <PortfolioDashboard />
    </PortfolioProvider>,
    () => ({
      snapshotId: 'run',
      snapshots: [{ id: 'run', label: 'Published Dec 31' }],
      projects: Object.keys(items).map((id) => ({
        id,
        companyId: id,
        company: id,
        name: id,
        semester: '',
        status: 'clear',
        summary: '',
        concerns: [],
      })),
      changes: ['Aster: Finished 2 SOW tasks.'],
      changesState: 'computed',
      projectChanges: Object.entries(items).map(([id, list]) => ({
        projectId: id,
        project: id,
        baselineWeek: '2026-12-21',
        items: list,
      })),
      publication: { state: 'current', publishedAt: '2026-12-31T12:00:00Z' },
    }),
  )
  return screen.getByRole('region', { name: 'What Changed This Week' })
}

it('shows one row per changed project, worst first, with the tasks inside', async () => {
  const card = dashboard({
    Aster: [
      item('health_status', {
        category: 'health',
        notable: true,
        previousStatus: 'risk',
        currentStatus: 'clear',
      }),
      item('sow_completion', { previous: 0.14, current: 0.71 }),
      item('tasks_completed', { notable: true, current: 2, titles: ['Login page', 'API docs'] }),
      item('health_rubric_changed', { category: 'health', direction: 'neutral' }),
    ],
    Birch: [
      item('activity:prs_merged', {
        category: 'activity',
        direction: 'worsened',
        notable: true,
        previous: 2,
        current: 0,
      }),
    ],
    Cedar: [item('tasks_completed', { direction: 'neutral', current: 0 })],
  })
  const names = (await within(card).findAllByRole('listitem'))
    .map((row) => row.querySelector('.change-project')?.textContent)
    .filter(Boolean)
  expect(names).toEqual(['Birch', 'Aster'])
  const aster = within(card).getByText('Aster').closest('details')!
  expect(aster).toHaveTextContent('At Risk')
  expect(aster).toHaveTextContent('14%to71%')
  expect(aster).toHaveTextContent('2 newly confirmed')
  expect(aster.open).toBe(false)
  await userEvent.click(within(card).getByText('Aster'))
  expect(aster.open).toBe(true)
  expect(within(aster).getByText('API docs')).toBeInTheDocument()
  expect(within(aster).getByRole('link', { name: 'Open Aster' })).toHaveAttribute(
    'href',
    '/projects/Aster?run=run',
  )
  expect(card).toHaveTextContent('No notable change: Cedar')
  expect(card).toHaveTextContent('Scoring changed since the week of Dec 21.')
  expect(within(card).queryByText('Open risks')).not.toBeInTheDocument()
})

it('adds the risk column when risks were compared', async () => {
  const card = dashboard({
    Aster: [
      item('risk_raised:no_sow', { category: 'risk', notable: true, direction: 'worsened' }),
      item('open_risks', { category: 'risk', previous: 0, current: 1 }),
    ],
  })
  expect((await within(card).findAllByText('Open risks')).length).toBeGreaterThan(0)
  expect(card).not.toHaveTextContent('Scoring changed')
})
