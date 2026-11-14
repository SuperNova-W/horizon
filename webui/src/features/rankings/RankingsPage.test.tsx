import { QueryClientProvider } from '@tanstack/react-query'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, useLocation } from 'react-router-dom'
import type { ReactNode } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { createHorizonReadClient } from '../../api/client'
import { ReadClientContext } from '../../api/context'
import { createHorizonQueryClient } from '../../api/query-client'
import { RankingsPage } from './RankingsPage'

const row = (values: Partial<Record<string, unknown>> = {}) => ({
  userPk: 'u-ranked',
  name: 'Ari Ranked',
  projectPk: 'proj-a',
  projectName: 'Project A',
  role: 'engineer',
  comparisonGroup: 'project:proj-a:engineer',
  comparisonGroupLabel: 'Project A engineers',
  status: 'ranked',
  overallScore: 84,
  coverage: 0.8,
  rankInGroup: 1,
  rankedInGroup: 2,
  tenureSemesters: 2,
  bucketScores: { code_ownership: 81, delivery: null },
  ...values,
})

function setup(
  initialEntry = '/rankings?season=FALL-2026&role=engineer&run=current',
  overrides: {
    rows?: unknown[]
    metadata?: Partial<{ isFinal: boolean; stale: boolean }>
    total?: number
  } = {},
) {
  const requests: { url: string; init?: RequestInit }[] = []
  const responses = {
    semesters: [
      { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] },
    ],
    runs: [
      { runId: 'run-current', asOf: '2026-11-08T00:00:00Z', isFinal: false, isCurrent: true },
      { runId: 'run-old', asOf: '2026-11-01T00:00:00Z', isFinal: false, isCurrent: false },
    ],
    rankings: [
      row({
        userPk: 'u-unranked',
        name: 'Zed Unranked',
        status: 'insufficient_data',
        rankInGroup: null,
        overallScore: null,
        coverage: 0.2,
        bucketScores: { code_ownership: null, delivery: null },
      }),
      row(),
      row({
        userPk: 'u-other',
        name: 'Bea Other',
        projectPk: 'proj-b',
        projectName: 'Project B',
        comparisonGroup: 'project:proj-b:engineer',
        comparisonGroupLabel: 'Project B engineers',
      }),
    ],
  }
  const fetcher = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    requests.push({ url, init })
    const body = url.includes('/semesters')
      ? { data: responses.semesters }
      : url.includes('/rankings/runs')
        ? { data: responses.runs }
        : {
            data: overrides.rows ?? responses.rankings,
            meta: {
              runId: url.includes('run=run-old') ? 'run-old' : 'run-current',
              asOf: '2026-11-08T00:00:00Z',
              publishedAt: '2026-11-08T01:00:00Z',
              isFinal: overrides.metadata?.isFinal ?? false,
              stale: overrides.metadata?.stale ?? false,
            },
            page: { limit: 50, offset: 0, total: overrides.total ?? responses.rankings.length },
          }
    return new Response(JSON.stringify(body), { headers: { 'content-type': 'application/json' } })
  })
  const queryClient = createHorizonQueryClient()
  const client = createHorizonReadClient({
    origin: window.location.origin,
    enabled: () => true,
    fetcher,
  })
  function LocationProbe() {
    const location = useLocation()
    return <output data-testid="location">{location.search}</output>
  }
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>
      <ReadClientContext.Provider value={client}>
        <MemoryRouter initialEntries={[initialEntry]}>
          {children}
          <LocationProbe />
        </MemoryRouter>
      </ReadClientContext.Provider>
    </QueryClientProvider>
  )
  render(<RankingsPage />, { wrapper })
  return { requests, fetcher, queryClient }
}

describe('T6.4 rankings page', () => {
  it('groups engineers by comparison group and puts unranked rows after ranked rows', async () => {
    const { queryClient } = setup()
    const projectA = await screen.findByRole('region', { name: 'Project A engineers rankings' })
    const names = within(projectA)
      .getAllByRole('link')
      .map((link) => link.textContent)
    expect(names).toEqual(['Ari Ranked', 'Zed Unranked'])
    expect(screen.getByRole('region', { name: 'Project B engineers rankings' })).toBeInTheDocument()
    expect(within(projectA).getByText('Not ranked')).toHaveAttribute(
      'title',
      expect.stringContaining('not enough evidence'),
    )
    const memberLink = within(projectA).getByRole('link', { name: 'Ari Ranked' })
    expect(memberLink).toHaveAttribute(
      'href',
      '/rankings/members/u-ranked?season=FALL-2026&run=run-current',
    )
    expect(within(projectA).getAllByText('Not available')).toHaveLength(3)
    queryClient.clear()
  })

  it('keeps filters in the URL, refetches on change, and omits Final when unavailable', async () => {
    const user = userEvent.setup()
    const { requests, queryClient } = setup()
    await screen.findByRole('region', { name: 'Project A engineers rankings' })
    expect(screen.queryByRole('option', { name: 'Final run' })).not.toBeInTheDocument()
    await user.selectOptions(screen.getByRole('combobox', { name: 'Role' }), 'tech_lead')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('role=tech_lead'))
    await waitFor(() =>
      expect(requests.some(({ url }) => url.includes('role=tech_lead'))).toBe(true),
    )
    await user.selectOptions(screen.getByRole('combobox', { name: 'Published run' }), 'run-old')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=run-old'))
    await waitFor(() => expect(requests.some(({ url }) => url.includes('run=run-old'))).toBe(true))
    expect(
      requests.every(
        ({ init }) =>
          init?.credentials === 'omit' && !new Headers(init.headers).has('authorization'),
      ),
    ).toBe(true)
    queryClient.clear()
  })

  it('shows published stale and empty states without inventing rankings', async () => {
    const { queryClient } = setup('/rankings?season=FALL-2026&role=engineer&run=current', {
      rows: [],
      metadata: { isFinal: true, stale: true },
      total: 0,
    })
    expect(await screen.findByText('No rankings in this view')).toBeInTheDocument()
    expect(screen.getByText('Final')).toBeInTheDocument()
    expect(screen.getByText('Rubric v1')).toBeInTheDocument()
    expect(screen.getByText(/This information may be out of date/)).toBeInTheDocument()
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
    queryClient.clear()
  })

  it('paginates with the filters preserved in the URL and refetched request', async () => {
    const user = userEvent.setup()
    const { requests, queryClient } = setup(
      '/rankings?season=FALL-2026&role=engineer&projectPk=proj-a&run=current',
      { total: 51 },
    )
    await screen.findByRole('region', { name: 'Project A engineers rankings' })
    await user.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('offset=50'))
    await waitFor(() =>
      expect(
        requests.some(({ url }) => url.includes('projectPk=proj-a') && url.includes('offset=50')),
      ).toBe(true),
    )
    queryClient.clear()
  })
})
