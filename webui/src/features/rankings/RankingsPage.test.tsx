import { QueryClientProvider } from '@tanstack/react-query'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, useLocation, useNavigate } from 'react-router-dom'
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
    semesters?: {
      season: string
      seasonType: 'FALL' | 'SPRING'
      seasonYear: number
      domains: string[]
    }[]
    runs?: { runId: string; asOf: string; isFinal: boolean; isCurrent: boolean }[]
    choiceCount?: number
    projectsBySeason?: Record<
      string,
      { projectPk: string; projectName: string; comparisonGroupLabel?: string }[]
    >
    rowsBySeason?: Record<string, unknown[]>
    deferSeason?: string
    failChoiceSecondPageOnce?: boolean
  } = {},
) {
  const requests: { url: string; init?: RequestInit }[] = []
  const responses = {
    semesters: overrides.semesters ?? [
      { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] },
    ],
    runs: overrides.runs ?? [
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
  const pendingResponses: { url: string; signal?: AbortSignal; release: () => void }[] = []
  const makeResponse = (body: unknown, status = 200) =>
    new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } })
  let allowChoicePageRetry = false
  const bodyForUrl = (url: string) => {
    const params = new URL(url).searchParams
    const isProjectChoicePage = params.get('limit') === '200' && !params.has('projectPk')
    const seasonProjects = overrides.projectsBySeason?.[params.get('season') ?? '']
    const choices =
      overrides.choiceCount !== undefined
        ? Array.from({ length: overrides.choiceCount }, (_, index) => ({
            projectPk: ['project-alpha', 'project-beta', 'project-gamma'][
              Math.min(2, Math.floor(index / 200))
            ]!,
            projectName: ['Alpha', 'Beta', 'Gamma'][Math.min(2, Math.floor(index / 200))]!,
          }))
        : (seasonProjects ??
          responses.rankings.map((item) => ({
            projectPk: String(item.projectPk),
            projectName: String(item.projectName),
          })))
    const choiceRows = choices.map((project, index) =>
      row({
        userPk: `choice-user-${index}`,
        name: `Choice User ${index}`,
        projectPk: project.projectPk,
        projectName: project.projectName,
        comparisonGroupLabel:
          ('comparisonGroupLabel' in project && project.comparisonGroupLabel) ||
          `${project.projectName} engineers`,
      }),
    )
    const rows =
      overrides.rowsBySeason?.[params.get('season') ?? ''] ?? overrides.rows ?? responses.rankings
    if (url.includes('/semesters')) return { data: overrides.semesters ?? responses.semesters }
    if (url.includes('/rankings/runs')) return { data: overrides.runs ?? responses.runs }
    if (isProjectChoicePage) {
      const offset = Number(params.get('offset') ?? 0)
      const limit = Number(params.get('limit') ?? 200)
      return {
        data: choiceRows.slice(offset, offset + limit),
        meta: {
          runId: params.get('run') ?? 'run-current',
          asOf: '2026-11-08T00:00:00Z',
          publishedAt: '2026-11-08T01:00:00Z',
          isFinal: false,
          stale: false,
        },
        page: { limit, offset, total: choiceRows.length },
      }
    }
    const offset = Number(params.get('offset') ?? 0)
    return {
      data: rows,
      meta: {
        runId: params.get('run') ?? 'run-current',
        asOf: '2026-11-08T00:00:00Z',
        publishedAt: '2026-11-08T01:00:00Z',
        isFinal: overrides.metadata?.isFinal ?? false,
        stale: overrides.metadata?.stale ?? false,
      },
      page: { limit: 50, offset, total: overrides.total ?? rows.length },
    }
  }
  const fetcher = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    requests.push({ url, init })
    const params = new URL(url).searchParams
    const isProjectChoicePage = params.get('limit') === '200' && !params.has('projectPk')
    const isRankingResponse = !url.includes('/semesters') && !url.includes('/rankings/runs')
    if (
      overrides.deferSeason &&
      isRankingResponse &&
      params.get('season') === overrides.deferSeason
    ) {
      return new Promise<Response>((resolve) => {
        pendingResponses.push({
          url,
          signal: init?.signal ?? undefined,
          release: () => resolve(makeResponse(bodyForUrl(url))),
        })
      })
    }
    if (
      overrides.failChoiceSecondPageOnce &&
      isProjectChoicePage &&
      params.get('offset') === '200' &&
      !allowChoicePageRetry
    ) {
      return makeResponse({ detail: 'Temporary project page failure' }, 503)
    }
    return makeResponse(bodyForUrl(url))
  })
  const queryClient = createHorizonQueryClient()
  const client = createHorizonReadClient({
    origin: window.location.origin,
    enabled: () => true,
    fetcher,
  })
  function LocationProbe() {
    const location = useLocation()
    const navigate = useNavigate()
    return (
      <>
        <output data-testid="location">{location.search}</output>
        <button onClick={() => navigate(-1)}>Test back</button>
        <button onClick={() => navigate(1)}>Test forward</button>
      </>
    )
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
  return {
    requests,
    fetcher,
    queryClient,
    pendingResponses,
    enableChoicePageRetry: () => {
      allowChoicePageRetry = true
    },
  }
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
    expect(within(projectA).getByText('No rank in this run')).toHaveAttribute(
      'title',
      expect.stringContaining('before every member was ranked'),
    )
    const memberLink = within(projectA).getByRole('link', { name: 'Ari Ranked' })
    expect(memberLink).toHaveAttribute(
      'href',
      '/rankings/members/u-ranked?season=FALL-2026&run=run-current&projectPk=proj-a&back=%2Frankings%3Fseason%3DFALL-2026%26role%3Dengineer%26run%3Drun-current',
    )
    expect(within(projectA).getAllByText('—').length).toBeGreaterThan(0)
    queryClient.clear()
  })

  it.each([
    ['current', 'ranking-current-uuid'],
    ['final', 'ranking-final-uuid'],
  ])('keeps %s member navigation and return link pinned to the resolved snapshot', async (alias, resolvedRunId) => {
    const runs = [
      { runId: 'ranking-current-uuid', asOf: '2026-11-08T00:00:00Z', isFinal: false, isCurrent: true },
      { runId: 'ranking-final-uuid', asOf: '2026-11-01T00:00:00Z', isFinal: true, isCurrent: false },
    ]
    setup(`/rankings?season=FALL-2026&role=engineer&run=${alias}&projectPk=proj-a&offset=50`, { runs })
    const projectA = await screen.findByRole('region', { name: 'Project A engineers rankings' })
    const memberLink = within(projectA).getByRole('link', { name: 'Ari Ranked' })
    const memberUrl = new URL(memberLink.getAttribute('href')!, 'http://horizon.test')
    expect(memberUrl.searchParams.get('run')).toBe(resolvedRunId)
    const returnParams = new URLSearchParams(memberUrl.searchParams.get('back')!.split('?')[1])
    expect(returnParams.get('run')).toBe(resolvedRunId)
    expect(returnParams.get('role')).toBe('engineer')
    expect(returnParams.get('projectPk')).toBe('proj-a')
    expect(returnParams.get('offset')).toBe('50')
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
    expect(await screen.findByText('No members match these filters.')).toBeInTheDocument()
    expect(screen.getByText('Final')).toBeInTheDocument()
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

  it('defaults to the latest semester returned by the API when the URL omits season', async () => {
    const { requests, queryClient } = setup('/rankings', {
      semesters: [
        { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['projects'] },
        { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] },
      ],
      runs: [],
    })
    expect(await screen.findByText('No published rankings')).toBeInTheDocument()
    expect(screen.getByRole('combobox', { name: 'Semester' })).toHaveValue('SPRING-2027')
    await waitFor(() =>
      expect(screen.getByTestId('location')).toHaveTextContent('season=SPRING-2027'),
    )
    await waitFor(() =>
      expect(requests.some(({ url }) => url.includes('rankings/runs?season=SPRING-2027'))).toBe(
        true,
      ),
    )
    expect(requests.some(({ url }) => url.includes('FALL-2026'))).toBe(false)
    expect(requests.some(({ url }) => url.includes('/api/v1/rankings?'))).toBe(false)
    queryClient.clear()
  })

  it('loads named project choices across all pages, pins them to the run and resets them on role change', async () => {
    const user = userEvent.setup()
    const { requests, queryClient } = setup(undefined, { choiceCount: 450 })
    const projectSelect = await screen.findByRole('combobox', { name: 'Project' })
    await screen.findByRole('option', { name: 'Gamma' })
    expect(screen.queryByRole('option', { name: /project-gamma/ })).not.toBeInTheDocument()
    expect(projectSelect.querySelectorAll('option')).toHaveLength(4)
    const choicePages = requests
      .map(({ url }) => new URL(url))
      .filter((url) => url.searchParams.get('limit') === '200')
    expect(choicePages.map((url) => url.searchParams.get('offset'))).toEqual(['0', '200', '400'])
    expect(choicePages.every((url) => url.searchParams.get('run') === 'run-current')).toBe(true)
    await user.selectOptions(projectSelect, 'project-gamma')
    await waitFor(() =>
      expect(screen.getByTestId('location')).toHaveTextContent('projectPk=project-gamma'),
    )
    expect(projectSelect).toHaveValue('project-gamma')
    await user.selectOptions(screen.getByRole('combobox', { name: 'Role' }), 'tech_lead')
    await waitFor(() => expect(screen.getByTestId('location')).not.toHaveTextContent('projectPk='))
    expect(screen.queryByRole('combobox', { name: 'Project' })).not.toBeInTheDocument()
    queryClient.clear()
  })

  it('clears project and page selections when the semester or run changes', async () => {
    const user = userEvent.setup()
    const { queryClient } = setup(
      '/rankings?season=FALL-2026&role=engineer&run=current&projectPk=proj-a&offset=50',
      {
        semesters: [
          { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] },
          { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['rankings'] },
        ],
        total: 51,
      },
    )
    const project = await screen.findByRole('combobox', { name: 'Project' })
    await screen.findByRole('option', { name: 'Oct 31, 2026' })
    await waitFor(() => expect(project).toHaveValue('proj-a'))
    await user.selectOptions(screen.getByRole('combobox', { name: 'Published run' }), 'run-old')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=run-old'))
    expect(screen.getByTestId('location')).not.toHaveTextContent('projectPk=')
    expect(screen.getByTestId('location')).not.toHaveTextContent('offset=')
    await user.selectOptions(project, 'proj-a')
    await waitFor(() =>
      expect(screen.getByTestId('location')).toHaveTextContent('projectPk=proj-a'),
    )
    await user.selectOptions(screen.getByRole('combobox', { name: 'Semester' }), 'SPRING-2027')
    await waitFor(() =>
      expect(screen.getByTestId('location')).toHaveTextContent('season=SPRING-2027'),
    )
    expect(screen.getByTestId('location')).toHaveTextContent('run=current')
    expect(screen.getByTestId('location')).not.toHaveTextContent('projectPk=')
    queryClient.clear()
  })

  it('aligns bucket scores to rubric-ordered columns when row key order or presence differs', async () => {
    const rows = [
      row({ bucketScores: { delivery: 72, code_ownership: 91 } }),
      row({
        userPk: 'u-missing',
        name: 'Missing bucket',
        rankInGroup: 2,
        bucketScores: { delivery: null },
      }),
    ]
    const { queryClient } = setup(undefined, { rows })
    const table = await screen.findByRole('region', { name: 'Project A engineers rankings' })
    expect(
      within(table)
        .getAllByRole('columnheader')
        .map((header) => header.textContent),
    ).toEqual(['Rank', 'Member', 'Score', 'Code', 'SOW', 'Consistency', 'Reviews', 'Club'])
    const rowsInTable = within(table).getAllByRole('row')
    expect(within(rowsInTable[1]!).getByLabelText('Code: 91 · Weight 60%')).toHaveTextContent('91')
    expect(within(rowsInTable[1]!).getByLabelText(/Delivery against the SOW: 72/)).toHaveTextContent('72')
    expect(
      within(rowsInTable[2]!).getByLabelText('Code: No data · Weight 60%'),
    ).toBeInTheDocument()
    expect(within(rowsInTable[2]!).getByLabelText('Delivery against the SOW: No data · Weight 40%')).toBeInTheDocument()
    expect(within(rowsInTable[2]!).getByLabelText(/^Review and collaboration: Counts for nobody/)).toHaveTextContent('—')
    expect(within(rowsInTable[2]!).queryAllByRole('cell')).toHaveLength(8)
    queryClient.clear()
  })

  it('says when no Gitea repository is linked to a project', async () => {
    const { queryClient } = setup(undefined, { rows: [row({ statusReason: 'no_project_repositories' })] })
    expect(await screen.findByText(/^No Gitea repository is linked to Horizon for Project A\./)).toBeInTheDocument()
    queryClient.clear()
  })

  it('keeps two project contexts for the same tech lead as distinct rows', async () => {
    const rows = [
      row({
        userPk: 'lead-1',
        name: 'Taylor Lead',
        role: 'tech_lead',
        projectPk: 'proj-a',
        projectName: 'Alpha',
      }),
      row({
        userPk: 'lead-1',
        name: 'Taylor Lead',
        role: 'tech_lead',
        projectPk: 'proj-b',
        projectName: 'Beta',
      }),
    ]
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const { queryClient } = setup('/rankings?season=FALL-2026&role=tech_lead&run=current', { rows })
    const region = await screen.findByRole('region', { name: 'All tech leads rankings' })
    expect(within(region).getAllByRole('link', { name: 'Taylor Lead' })).toHaveLength(2)
    expect(within(region).getAllByRole('row')).toHaveLength(3)
    expect(consoleError.mock.calls.flat().join(' ')).not.toContain('same key')
    consoleError.mockRestore()
    queryClient.clear()
  })

  it('restores run selection with browser back and forward and refetches each run', async () => {
    const user = userEvent.setup()
    const { requests, queryClient } = setup()
    await screen.findByRole('region', { name: 'Project A engineers rankings' })
    await user.selectOptions(screen.getByRole('combobox', { name: 'Role' }), 'tech_lead')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('role=tech_lead'))
    await user.selectOptions(screen.getByRole('combobox', { name: 'Published run' }), 'run-old')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=run-old'))
    await user.click(screen.getByRole('button', { name: 'Test back' }))
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('role=tech_lead'))
    expect(screen.getByRole('combobox', { name: 'Published run' })).toHaveValue('current')
    await waitFor(() =>
      expect(
        requests.some(
          ({ url }) =>
            new URL(url).searchParams.get('run') === 'run-current' &&
            new URL(url).searchParams.get('role') === 'tech_lead',
        ),
      ).toBe(true),
    )
    await user.click(screen.getByRole('button', { name: 'Test forward' }))
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=run-old'))
    expect(screen.getByRole('combobox', { name: 'Published run' })).toHaveValue('run-old')
    await waitFor(() =>
      expect(
        requests.some(
          ({ url }) =>
            new URL(url).searchParams.get('run') === 'run-old' &&
            new URL(url).searchParams.get('role') === 'tech_lead',
        ),
      ).toBe(true),
    )
    queryClient.clear()
  })

  it('keeps an explicit current-run UUID selected separately from the moving current alias', async () => {
    const user = userEvent.setup()
    const { requests, queryClient } = setup(
      '/rankings?season=FALL-2026&role=engineer&run=run-current',
    )
    const runSelect = await screen.findByRole('combobox', { name: 'Published run' })
    await screen.findByRole('region', { name: 'Project A engineers rankings' })
    expect(runSelect).toHaveValue('run-current')
    expect(screen.getByRole('option', { name: 'Nov 7, 2026' })).toHaveValue('run-current')
    await user.selectOptions(runSelect, 'current')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=current'))
    expect(runSelect).toHaveValue('current')
    await user.click(screen.getByRole('button', { name: 'Test back' }))
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=run-current'))
    expect(runSelect).toHaveValue('run-current')
    await user.click(screen.getByRole('button', { name: 'Test forward' }))
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=current'))
    expect(runSelect).toHaveValue('current')
    expect(requests.some(({ url }) => new URL(url).searchParams.get('run') === 'run-current')).toBe(
      true,
    )
    queryClient.clear()
  })

  it('shows a retry state when a later project-choice page fails and does not expose a partial list', async () => {
    const user = userEvent.setup()
    const { requests, queryClient, enableChoicePageRetry } = setup(
      '/rankings?season=FALL-2026&role=engineer&run=current&projectPk=project-alpha',
      { choiceCount: 450, failChoiceSecondPageOnce: true },
    )
    const projectSelect = await screen.findByRole('combobox', { name: 'Project' })
    await waitFor(() =>
      expect(
        requests.some(
          ({ url }) =>
            new URL(url).searchParams.get('limit') === '200' &&
            new URL(url).searchParams.get('offset') === '200',
        ),
      ).toBe(true),
    )
    const retry = await screen.findByRole('button', { name: 'Try again' })
    expect(screen.getByRole('alert')).toHaveTextContent('complete project list')
    expect(projectSelect).toBeDisabled()
    expect(projectSelect).toHaveValue('project-alpha')
    expect(projectSelect.querySelectorAll('option')).toHaveLength(2)
    expect(projectSelect.querySelector('option[value="project-alpha"]')).toHaveTextContent(
      'Selected project',
    )
    expect(projectSelect.textContent).not.toContain('project-alpha')
    enableChoicePageRetry()
    await user.click(retry)
    await screen.findByRole('option', { name: 'Gamma' })
    await waitFor(() => expect(projectSelect).toBeEnabled())
    expect(projectSelect).toHaveValue('project-alpha')
    expect(
      requests.filter(
        ({ url }) =>
          new URL(url).searchParams.get('limit') === '200' &&
          new URL(url).searchParams.get('offset') === '200',
      ),
    ).toHaveLength(2)
    queryClient.clear()
  })

  it('disambiguates duplicate project names with comparison-group context only', async () => {
    const { queryClient } = setup(undefined, {
      projectsBySeason: {
        'FALL-2026': [
          { projectPk: 'proj-a', projectName: 'Platform', comparisonGroupLabel: 'Platform Team A' },
          { projectPk: 'proj-b', projectName: 'Platform', comparisonGroupLabel: 'Platform Team B' },
        ],
      },
    })
    const projectSelect = await screen.findByRole('combobox', { name: 'Project' })
    expect(
      await screen.findByRole('option', { name: 'Platform · Platform Team A' }),
    ).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'Platform · Platform Team B' })).toBeInTheDocument()
    expect(projectSelect.textContent).not.toMatch(/proj-[ab]/)
    queryClient.clear()
  })

  it('uses project identifiers only when duplicate names have identical context', async () => {
    const { queryClient } = setup(undefined, {
      projectsBySeason: {
        'FALL-2026': [
          { projectPk: 'proj-a', projectName: 'Platform', comparisonGroupLabel: 'Platform Team' },
          { projectPk: 'proj-b', projectName: 'Platform', comparisonGroupLabel: 'Platform Team' },
          { projectPk: 'proj-c', projectName: 'Research', comparisonGroupLabel: 'Research Team' },
        ],
      },
    })
    const projectSelect = await screen.findByRole('combobox', { name: 'Project' })
    expect(await screen.findByRole('option', { name: 'Platform · proj-a' })).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'Platform · proj-b' })).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'Research' })).toBeInTheDocument()
    expect(projectSelect.textContent).not.toContain('proj-c')
    queryClient.clear()
  })

  it('cancels stale ranking and choice queries across filters and ignores late responses', async () => {
    const user = userEvent.setup()
    const { pendingResponses, queryClient } = setup(
      '/rankings?season=FALL-2026&role=engineer&run=current',
      {
        semesters: [
          { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] },
          { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['rankings'] },
        ],
        projectsBySeason: {
          'FALL-2026': [{ projectPk: 'fall-proj', projectName: 'Fall Project' }],
          'SPRING-2027': [{ projectPk: 'spring-proj', projectName: 'Spring Project' }],
        },
        rowsBySeason: {
          'FALL-2026': [
            row({
              userPk: 'fall-user',
              name: 'Fall member',
              projectPk: 'fall-proj',
              projectName: 'Fall Project',
            }),
          ],
          'SPRING-2027': [
            row({
              userPk: 'spring-user',
              name: 'Spring member',
              projectPk: 'spring-proj',
              projectName: 'Spring Project',
            }),
          ],
        },
        deferSeason: 'FALL-2026',
      },
    )
    await waitFor(() => expect(pendingResponses).toHaveLength(2))
    expect(pendingResponses.every(({ signal }) => signal instanceof AbortSignal)).toBe(true)
    await user.selectOptions(screen.getByRole('combobox', { name: 'Role' }), 'tech_lead')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('role=tech_lead'))
    await user.selectOptions(screen.getByRole('combobox', { name: 'Published run' }), 'run-old')
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent('run=run-old'))
    await user.selectOptions(screen.getByRole('combobox', { name: 'Semester' }), 'SPRING-2027')
    await waitFor(() =>
      expect(screen.getByTestId('location')).toHaveTextContent('season=SPRING-2027'),
    )
    await user.selectOptions(screen.getByRole('combobox', { name: 'Role' }), 'engineer')
    expect(await screen.findByRole('link', { name: 'Spring member' })).toBeInTheDocument()
    expect(await screen.findByRole('option', { name: 'Spring Project' })).toBeInTheDocument()
    expect(pendingResponses.every(({ signal }) => signal?.aborted)).toBe(true)
    for (const pending of pendingResponses) pending.release()
    await waitFor(() =>
      expect(screen.getByRole('link', { name: 'Spring member' })).toBeInTheDocument(),
    )
    expect(screen.queryByRole('link', { name: 'Fall member' })).not.toBeInTheDocument()
    expect(screen.getByRole('combobox', { name: 'Project' })).toHaveValue('')
    queryClient.clear()
  })
})
