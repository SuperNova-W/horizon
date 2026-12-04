import { screen, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import type { PortfolioProject } from '../../api/contracts/provisional/portfolio'
import { renderReadPage } from '../../test/render-read-page'
import { PortfolioProvider } from './PortfolioProvider'
import { PortfolioDashboard } from './PortfolioPages'

afterEach(() => vi.unstubAllEnvs())

function project(id: string, activity: Partial<PortfolioProject>): PortfolioProject {
  return {
    id,
    companyId: id,
    company: id,
    name: id,
    semester: 'Fall 2026',
    status: 'watch',
    summary: 'Published health',
    concerns: [],
    activityDays: null,
    reviewLatencyDays: null,
    openPrs: null,
    oldestPrDays: null,
    branchesAhead: null,
    openIssues: null,
    ...activity,
  }
}

function dashboard(projects: PortfolioProject[]) {
  vi.stubEnv('VITE_HORIZON_DATA_SOURCE', 'api')
  return renderReadPage(
    '/dashboard',
    <PortfolioProvider>
      <PortfolioDashboard />
    </PortfolioProvider>,
    (url) => {
      expect(url.pathname).toBe('/api/v1/portfolio')
      return {
        snapshotId: 'published-run',
        snapshots: [{ id: 'published-run', label: 'Published Dec 3' }],
        projects,
        changes: [],
        publication: { state: 'current', publishedAt: '2026-12-03T12:00:00Z' },
      }
    },
  )
}

it('shows published activity totals, maximum PR age and partial coverage through the API transport', async () => {
  const fetcher = dashboard([
    project('first', { openPrs: 3, oldestPrDays: 8, branchesAhead: 2, openIssues: 0 }),
    project('second', { openPrs: 4, oldestPrDays: 2, branchesAhead: 0, openIssues: null }),
  ])
  const activity = screen.getByRole('region', { name: 'Activity snapshot' })
  await within(activity).findByText('8d')
  for (const [label, value] of [
    ['Open PRs', '7'],
    ['Oldest PR', '8d'],
    ['Branches ahead', '2'],
    ['Open issues', '0'],
  ]) {
    expect(within(activity).getByText(label!).parentElement).toHaveTextContent(value!)
  }
  expect(
    within(activity).getByText('1 / 2 projects reporting; known values only'),
  ).toBeInTheDocument()
  expect(fetcher).toHaveBeenCalledOnce()
})

it('distinguishes a measured zero from a missing metric or no open PRs', async () => {
  dashboard([project('quiet', { openPrs: 0, branchesAhead: 0 })])
  const activity = screen.getByRole('region', { name: 'Activity snapshot' })
  await within(activity).findByText('No open PRs')
  expect(within(activity).getByText('Open PRs').parentElement).toHaveTextContent('0')
  expect(within(activity).getByText('Open issues').parentElement).toHaveTextContent(
    'Not available in this snapshot',
  )
})
