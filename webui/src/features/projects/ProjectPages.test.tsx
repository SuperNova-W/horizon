import { act, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { projectOperations, type SowTimelineDocument } from '../../api/contracts/projects'
import { renderReadPage } from '../../test/render-read-page'
import { ProjectPage } from './ProjectPages'
import { ProjectsPage } from './ProjectsListPage'
import { SowTimeline } from './SowTimeline'

const meta = {
  runId: '31c031ca-3965-452c-aa21-078da74808dc',
  asOf: '2026-11-09T00:00:00Z',
  publishedAt: '2026-11-09T01:00:00Z',
  isFinal: false,
  stale: false,
}
const summary = {
  projectPk: 'beacon',
  friendlyName: 'Beacon',
  windowStart: '2026-08-01',
  windowEnd: '2026-12-01',
  hasSow: true,
  tasksTotal: 4,
  tasksDue: 2,
  tasksDone: 1,
  tasksPartial: 1,
  tasksOverdue: 1,
  percentComplete: 0.5,
  riskCounts: { info: 0, warning: 2, critical: 0 },
}
const baseTask = {
  taskId: 'task-1',
  taskKey: 'UI:1',
  title: 'Prepare the release',
  timelineStatus: 'done' as const,
  dueDate: '2026-11-01',
  dueDateSource: 'stated' as const,
  owners: [{ userPk: 'user-a', name: 'Ada' }],
  description: 'Publish the release guide.',
  acceptanceCriteria: 'Link the deployed guide.',
  milestone: null,
  completion: 'done' as const,
  evidenceState: 'supported' as const,
  completedAt: '2026-11-01T12:00:00Z',
  sourceRef: 'page 4',
  matchedPrs: [
    {
      repository: 'beacon/web',
      number: 16,
      title: 'Add release guide',
      url: 'https://git.example.com/beacon/web/pulls/16',
      merged: true,
      mergedAt: '2026-11-01T12:00:00Z',
      confidence: 'high' as const,
      reason: 'Includes the release guide.',
    },
  ],
  override: {
    completion: 'done' as const,
    reason: 'Verified manually',
    setBy: 'private-user-id',
    setAt: '2026-11-02T12:00:00Z',
  },
  pendingOverride: {
    completion: 'partial' as const,
    ownerPks: null,
    reason: 'Review requested',
    setAt: '2026-11-09T12:00:00Z',
  },
}
const tasks = [
  baseTask,
  {
    ...baseTask,
    taskId: 'task-2',
    taskKey: '2',
    title: 'Untimed task',
    timelineStatus: 'not_started' as const,
    dueDate: null,
    dueDateSource: 'none' as const,
    owners: [],
    completion: null,
    evidenceState: 'none' as const,
    completedAt: null,
    matchedPrs: [],
    override: null,
    pendingOverride: null,
  },
  {
    ...baseTask,
    taskId: 'task-3',
    taskKey: '3',
    title: 'Finish handoff',
    timelineStatus: 'overdue' as const,
    dueDate: '2026-11-05',
    dueDateSource: 'inferred' as const,
    owners: [],
    completion: 'not_done' as const,
    evidenceState: 'none' as const,
    completedAt: null,
    matchedPrs: [],
    override: null,
    pendingOverride: null,
  },
  {
    ...baseTask,
    taskId: 'task-4',
    taskKey: '4',
    title: 'Start operations',
    timelineStatus: 'in_progress' as const,
    dueDate: '2026-11-15',
    dueDateSource: 'inferred' as const,
    owners: [],
    completion: 'partial' as const,
    evidenceState: 'uncertain' as const,
    completedAt: null,
    matchedPrs: [],
    override: null,
    pendingOverride: null,
  },
  {
    ...baseTask,
    taskId: 'task-5',
    taskKey: '5',
    title: 'No deadline',
    timelineStatus: 'not_started' as const,
    dueDate: null,
    dueDateSource: 'none' as const,
    owners: [],
    completion: 'not_done' as const,
    evidenceState: 'none' as const,
    completedAt: null,
    matchedPrs: [],
    override: null,
    pendingOverride: null,
  },
]
const timeline = {
  runId: meta.runId,
  asOf: meta.asOf,
  projectPk: 'beacon',
  sow: { sowId: 'sow-beacon', fileName: 'Beacon SOW.pdf', uploadedAt: '2026-08-01T00:00:00Z' },
  progress: { percentComplete: 0.5, done: 1, partial: 1, notStarted: 1, total: 4, overdue: 1 },
  tasks,
}
const metrics = {
  weeks: ['2026-11-01', '2026-11-08'],
  series: {
    prs_merged: [2, 4],
    median_time_to_first_review_hours: [12, 6],
    median_open_pr_age_days: [30, null],
  },
  labels: {
    prs_merged: 'Merged pull requests',
    median_time_to_first_review_hours: 'Median time to first review',
    median_open_pr_age_days: 'Median open PR age',
  },
  units: {
    prs_merged: 'pull requests',
    median_time_to_first_review_hours: 'hours',
    median_open_pr_age_days: 'days',
  },
}
const detail = {
  runId: meta.runId,
  asOf: meta.asOf,
  projectPk: 'beacon',
  friendlyName: 'Beacon',
  metrics,
  ownership: {
    busFactor50: 2,
    topOwnerShare: 0.6,
    activeContributors: null,
    teamSizeEngineering: 0,
    unresolvedIdentityShare: null,
  },
  health: {
    rubricVersion: 'project-health-v1',
    reportingWeek: '2026-11-02',
    score: 67.5,
    status: 'at_risk',
    coverage: 0.55,
    dimensions: [
      { key: 'delivery', weight: 0.25, score: 67.5, missingReason: null, measures: [
        { key: 'supported_share', direction: 'higher', value: 0.55, band: 'at_risk', score: 67.5, skippedReason: null },
        { key: 'completion_share', direction: 'higher', value: null, band: null, score: null, skippedReason: 'No SOW tasks.' },
      ] },
      { key: 'flow', weight: 0.25, score: null, missingReason: 'No complete reporting week.', measures: [
        { key: 'active_contributors', direction: 'context', value: null, band: null, score: null, skippedReason: 'Ownership source unavailable.' },
      ] },
      ...['quality', 'ownership', 'risk'].map((key) => ({
        key, weight: 1 / 6, score: null, missingReason: 'Insufficient source data.', measures: [],
      })),
    ],
  },
  riskFlags: [
    { key: 'review_delay', severity: 'warning', message: 'Two reviews are overdue.', evidence: { private: 'not rendered' } },
  ],
  findings: [
    {
      findingId: 'finding-1',
      type: 'other',
      severity: 'info',
      summary: 'More PRs merged this week (UI:1).',
      taskKeys: ['UI:1'],
      prRefs: [{ repository: 'beacon/web', number: 16 }],
      reviewStatus: 'open',
    },
  ],
}

function readTimeline(wire: unknown = timeline) {
  return projectOperations
    .timeline('beacon', { season: 'FALL-2026', run: 'current' })
    .parse({ meta, data: wire }).data
}

function showTimeline(document: SowTimelineDocument) {
  return render(
    <MemoryRouter>
      <SowTimeline
        document={document}
        projectPk="beacon"
        now={() => new Date('2026-11-10T12:00:00Z')}
      />
    </MemoryRouter>,
  )
}

describe('project wire contracts', () => {
  it('requires nullable SOW and ownership fields while preserving explicit null', () => {
    expect(() => projectOperations.timeline('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta,
      data: { ...timeline, sow: undefined },
    })).toThrow('Invalid API response')
    expect(projectOperations.timeline('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta,
      data: { ...timeline, sow: null },
    }).data.sow).toBeNull()

    const missingOwnership = structuredClone(detail)
    delete (missingOwnership.ownership as Partial<typeof detail.ownership>).unresolvedIdentityShare
    expect(() => projectOperations.detail('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta,
      data: { summary, detail: missingOwnership },
    })).toThrow('Invalid API response')

    const missingPendingOwners = {
      ...timeline,
      tasks: [{ ...tasks[0], pendingOverride: { ...tasks[0]!.pendingOverride!, ownerPks: undefined } }],
    }
    expect(() => projectOperations.timeline('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta, data: missingPendingOwners,
    })).toThrow('Invalid API response')
    expect(projectOperations.timeline('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta, data: { ...timeline, tasks: [{ ...tasks[0], pendingOverride: { ...tasks[0]!.pendingOverride!, ownerPks: [] } }] },
    }).data.tasks[0]?.pendingOverride?.ownerPks).toEqual([])

    expect(projectOperations.detail('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta,
      data: { summary, detail },
    }).data.detail.ownership.unresolvedIdentityShare).toBeNull()
    expect(projectOperations.detail('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta, data: { summary, detail },
    }).data.detail.ownership.activeContributors).toBeNull()
    const observedZero = { ...detail, ownership: { ...detail.ownership, activeContributors: 0 } }
    expect(projectOperations.detail('beacon', { season: 'FALL-2026', run: 'current' }).parse({
      meta, data: { summary, detail: observedZero },
    }).data.detail.ownership.activeContributors).toBe(0)
    for (const invalid of [true, -1]) {
      const invalidDetail = { ...detail, ownership: { ...detail.ownership, activeContributors: invalid } }
      expect(() => projectOperations.detail('beacon', { season: 'FALL-2026', run: 'current' }).parse({
        meta, data: { summary, detail: invalidDetail },
      })).toThrow('Invalid API response')
    }
  })
})

describe('published project health presentation', () => {
  it('shows incomplete coverage and unavailable context without turning missing values into zero', async () => {
    const insufficientDetail = {
      ...detail,
      health: {
        ...detail.health,
        score: null,
        status: 'insufficient_data',
        coverage: 0.55,
        dimensions: detail.health.dimensions.map((dimension) => ({
          ...dimension,
          score: null,
          missingReason: 'Source coverage is incomplete.',
          measures: dimension.key === 'flow' ? [{
            key: 'active_contributors', direction: 'context' as const, value: null,
            band: null, score: null, skippedReason: 'Ownership data was unavailable.',
          }] : [],
        })),
      },
    }
    renderReadPage('/projects/beacon?season=FALL-2026', <Routes>
      <Route path="/projects/:projectPk" element={<ProjectPage />} />
    </Routes>, (url) => {
      if (url.pathname.endsWith('/semesters'))
        return { data: [{ season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['projects'] }] }
      if (url.pathname.endsWith('/sow-timeline')) return { meta, data: timeline }
      if (url.pathname.endsWith('/history')) return { meta, page: { limit: 50, offset: 0, total: 0 }, data: [] }
      return { meta, data: { summary, detail: insufficientDetail } }
    }, true)
    const health = await screen.findByRole('region', { name: 'Project health' })
    expect(health).toHaveTextContent('Insufficient data')
    expect(health).toHaveTextContent('Rubric coverage55%')
    expect(health).toHaveTextContent('Not scored: Source coverage is incomplete.')
    expect(health).toHaveTextContent('Active contributorsOwnership data was unavailable.No dataContext')
    expect(health).not.toHaveTextContent(/Active contributors.*\b0\b/)
  })
})

describe('SOW timeline', () => {
  it('preserves publisher order, renders all statuses and places Today at the first future due task', () => {
    showTimeline(readTimeline())
    const list = screen.getByRole('list', { name: 'SOW tasks' })
    expect(
      [...list.children].map(
        (item) => item.querySelector('strong')?.textContent ?? item.textContent,
      ),
    ).toEqual([
      'Prepare the release',
      'Untimed task',
      'Finish handoff',
      'Today',
      'Start operations',
      'No deadline',
    ])
    expect(screen.getByText('Done').closest('li')).toHaveClass('sow-task-done')
    expect(screen.getByText('In progress').closest('li')).toHaveClass('sow-task-in_progress')
    expect(screen.getByText('Overdue').closest('li')).toHaveClass('sow-task-overdue')
    expect(screen.getAllByText('Not started')[0]?.closest('li')).toHaveClass('sow-task-not_started')
    expect(screen.getAllByText('No date', { exact: false })).toHaveLength(2)
    expect(screen.getByRole('progressbar', { name: 'SOW completion' })).toHaveAttribute(
      'max',
      '1',
    )
    expect(screen.getByText('50% complete · 1 / 4 done · 1 overdue')).toBeInTheDocument()
  })

  it.each([
    ['all past', [tasks[0], tasks[1]], ['sow-task sow-task-done', 'sow-today', 'sow-task sow-task-not_started']],
    ['all future', [{ ...tasks[0], dueDate: '2026-11-11' }, tasks[1]], ['sow-today', 'sow-task sow-task-done', 'sow-task sow-task-not_started']],
    ['due today', [{ ...tasks[0], dueDate: '2026-11-10' }, tasks[1]], ['sow-today', 'sow-task sow-task-done', 'sow-task sow-task-not_started']],
  ])('places Today for %s without sorting publisher order', (_name, rows, expected) => {
    showTimeline(readTimeline({ ...timeline, tasks: rows as typeof tasks }))
    expect([...screen.getByRole('list', { name: 'SOW tasks' }).children].map((item) => item.className)).toEqual(expected)
  })

  it('omits Today when all tasks are undated and keeps duplicate task keys as distinct cards with one anchor', () => {
    const duplicate = { ...tasks[1]!, taskId: 'task-2-copy' }
    showTimeline(readTimeline({ ...timeline, tasks: [tasks[1]!, duplicate] }))
    const list = screen.getByRole('list', { name: 'SOW tasks' })
    expect(list.querySelectorAll('.sow-today')).toHaveLength(0)
    expect(list.querySelectorAll('#task-2')).toHaveLength(1)
    expect(list.querySelectorAll('li.sow-task')).toHaveLength(2)
    expect([...list.querySelectorAll('strong')].map((node) => node.textContent)).toEqual([
      'Untimed task', 'Untimed task',
    ])
  })

  it('expands a task to show safe evidence, string criteria, names, confidence enums and both override states', async () => {
    const user = userEvent.setup()
    showTimeline(readTimeline())
    const title = screen.getByText('Prepare the release')
    expect(title.closest('details')).not.toHaveAttribute('open')
    expect(screen.getByText('Pending next run', { exact: true })).toBeVisible()
    await user.click(title)
    expect(title.closest('details')).toHaveAttribute('open')
    const taskCard = title.closest('li')!
    expect(within(taskCard).getByText('Publish the release guide.')).toBeVisible()
    expect(within(taskCard).getByText('Link the deployed guide.')).toBeVisible()
    expect(within(taskCard).getByText('Source page 4')).toBeVisible()
    expect(screen.getByRole('link', { name: 'beacon/web #16' })).toHaveAttribute(
      'href',
      'https://git.example.com/beacon/web/pulls/16',
    )
    expect(screen.getByText(/high confidence/)).toBeVisible()
    expect(screen.getByText('Includes the release guide.')).toBeVisible()
    expect(screen.getByText('Applied override · completion done · Verified manually')).toBeVisible()
    expect(screen.getByText('Pending next run · completion partial · Review requested')).toBeVisible()
    expect(screen.queryByText('private-user-id')).not.toBeInTheDocument()
  })

  it('retains a valid timeline envelope for no-SOW and empty-task states', () => {
    const noSow = readTimeline({ ...timeline, sow: null, tasks: [] })
    expect(noSow).toMatchObject({ runId: meta.runId, projectPk: 'beacon', sow: null, progress: { total: 4 } })
    showTimeline(noSow)
    expect(screen.getByRole('heading', { name: 'No SOW yet' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Open team in People Portal' })).toHaveAttribute(
      'href',
      'https://corp.appdevclub.com/org/teams/beacon',
    )
    render(<MemoryRouter><SowTimeline document={readTimeline({ ...timeline, tasks: [] })} projectPk="beacon" /></MemoryRouter>)
    expect(screen.getByRole('heading', { name: 'No SOW tasks' })).toBeInTheDocument()
  })
})

describe('published project pages', () => {
  it('shows paginated project cards, ratios, exact risk counts, freshness and pinned links', async () => {
    const user = userEvent.setup()
    const fetcher = renderReadPage(
      '/projects?season=FALL-2026&offset=50',
      <ProjectsPage />,
      (url) => {
        if (url.pathname.endsWith('/semesters'))
          return { data: [
            { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['rankings'] },
            { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['projects'] },
          ] }
        if (url.searchParams.get('offset') === '0') {
          const firstPage = Array.from({ length: 50 }, (_, index) => ({
            ...summary,
            projectPk: index === 0 ? 'beacon' : `project-${index}`,
            friendlyName: index === 0 ? 'Beacon' : `Project ${index}`,
            hasSow: index === 0,
            riskCounts: index === 0 ? summary.riskCounts : { info: 0, warning: 0, critical: 0 },
          }))
          return { meta, page: { limit: 50, offset: 0, total: 51 }, data: firstPage }
        }
        return {
          meta,
          page: { limit: 50, offset: 50, total: 51 },
          data: [summary],
        }
      },
      true,
    )
    expect(await screen.findByText('50% complete · 1 overdue')).toBeInTheDocument()
    expect(screen.getByText('warning 2')).toBeInTheDocument()
    expect(screen.getByText(/Published/)).toHaveTextContent('Nov 9, 2026')
    expect(screen.getByRole('link', { name: 'View Beacon' })).toHaveAttribute(
      'href',
      `/projects/beacon?season=FALL-2026&run=${meta.runId}&offset=50`,
    )
    expect(screen.getByText('Showing 51–51 of 51 projects')).toBeInTheDocument()
    expect(fetcher).toHaveBeenCalledWith(
      expect.any(URL),
      expect.objectContaining({ credentials: 'omit' }),
    )
    await user.click(screen.getByRole('button', { name: 'Previous projects' }))
    expect(await screen.findByText('Showing 1–50 of 51 projects')).toBeInTheDocument()
    const calls = fetcher.mock.calls.map(([input]) => new URL(String(input)))
    expect(calls.filter((url) => url.pathname === '/api/v1/projects')
      .every((url) => url.searchParams.get('season') === 'FALL-2026')).toBe(true)
    expect(calls.some((url) => url.searchParams.get('offset') === '0' && url.searchParams.get('run') === meta.runId)).toBe(true)
  })

  it('selects the newest published semester across domains without falling back to older projects', async () => {
    const fetcher = renderReadPage(
      '/projects',
      <ProjectsPage />,
      (url) => {
        if (url.pathname.endsWith('/semesters')) return { data: [
          { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['rankings'] },
          { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['projects'] },
        ] }
        return undefined
      },
      true,
    )
    expect(await screen.findByRole('heading', { name: 'No project publication' })).toBeInTheDocument()
    const projectReads = fetcher.mock.calls.map(([input]) => new URL(String(input)))
      .filter((url) => url.pathname === '/api/v1/projects')
    expect(projectReads.length).toBeGreaterThan(0)
    expect(projectReads.every((url) => url.searchParams.get('season') === 'SPRING-2027')).toBe(true)
  })

  it('waits for the semester registry, then uses one resolved season for detail, history, timeline and back link', async () => {
    let releaseSemesters!: (value: unknown) => void
    const delayedSemesters = new Promise<unknown>((resolve) => { releaseSemesters = resolve })
    const fetcher = renderReadPage(
      '/projects/beacon?run=current&offset=25&historyOffset=50',
      <Routes><Route path="/projects/:projectPk" element={<ProjectPage />} /></Routes>,
      (url) => {
        if (url.pathname.endsWith('/semesters')) return delayedSemesters
        if (url.pathname.endsWith('/sow-timeline')) return { meta, data: timeline }
        if (url.pathname.endsWith('/history')) return {
          meta,
          page: { limit: 50, offset: 50, total: 51 },
          data: [{ runId: meta.runId, asOf: meta.asOf, percentComplete: 0.5, tasksOverdue: 1, riskCounts: { info: 0, warning: 2, critical: 0 } }],
        }
        return { meta, data: { summary, detail } }
      },
      true,
    )
    await waitFor(() => expect(fetcher.mock.calls.some(([input]) => new URL(String(input)).pathname.endsWith('/semesters'))).toBe(true))
    const publicationPaths = ['/api/v1/projects/beacon', '/api/v1/projects/beacon/history', '/api/v1/projects/beacon/sow-timeline']
    expect(fetcher.mock.calls.map(([input]) => new URL(String(input)).pathname).filter((path) => publicationPaths.includes(path))).toEqual([])

    await act(async () => {
      releaseSemesters({ data: [
        { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['rankings'] },
        { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['projects'] },
      ] })
    })
    expect(await screen.findByRole('heading', { name: 'Beacon' })).toBeInTheDocument()
    await waitFor(() => {
      const reads = fetcher.mock.calls.map(([input]) => new URL(String(input))).filter((url) => publicationPaths.includes(url.pathname))
      expect(reads.map((url) => url.pathname).sort()).toEqual([...publicationPaths].sort())
      expect(reads.every((url) => url.searchParams.get('season') === 'SPRING-2027')).toBe(true)
    })
    const requests = fetcher.mock.calls.map(([input]) => new URL(String(input)))
    expect(requests.find((url) => url.pathname === publicationPaths[0])?.searchParams.get('run')).toBe('current')
    expect(requests.find((url) => url.pathname === publicationPaths[1])?.searchParams.get('offset')).toBe('50')
    expect(requests.find((url) => url.pathname === publicationPaths[2])?.searchParams.get('run')).toBe(meta.runId)
    expect(screen.getByRole('link', { name: 'Back to projects' })).toHaveAttribute(
      'href', `/projects?run=${meta.runId}&offset=25&season=SPRING-2027`,
    )
  })

  it('does not block an explicit historical season and run while the semester registry is pending', async () => {
    const pinnedRun = '64c864ab-f97e-48e5-b7df-b754b86fc22f'
    const pinnedMeta = { ...meta, runId: pinnedRun }
    const pinnedDetail = { ...detail, runId: pinnedRun }
    const pinnedTimeline = { ...timeline, runId: pinnedRun }
    let releaseSemesters!: (value: unknown) => void
    const delayedSemesters = new Promise<unknown>((resolve) => { releaseSemesters = resolve })
    const fetcher = renderReadPage(
      `/projects/beacon?season=FALL-2026&run=${pinnedRun}&offset=25`,
      <Routes><Route path="/projects/:projectPk" element={<ProjectPage />} /></Routes>,
      (url) => {
        if (url.pathname.endsWith('/semesters')) return delayedSemesters
        if (url.pathname.endsWith('/sow-timeline')) return { meta: pinnedMeta, data: pinnedTimeline }
        if (url.pathname.endsWith('/history')) return {
          meta: pinnedMeta,
          page: { limit: 50, offset: 0, total: 0 },
          data: [],
        }
        return { meta: pinnedMeta, data: { summary, detail: pinnedDetail } }
      },
      true,
    )
    await waitFor(() => expect(fetcher.mock.calls.some(([input]) => {
      const url = new URL(String(input))
      return url.pathname === '/api/v1/projects/beacon' && url.searchParams.get('season') === 'FALL-2026' && url.searchParams.get('run') === pinnedRun
    })).toBe(true))
    expect(await screen.findByRole('heading', { name: 'Beacon' })).toBeInTheDocument()
    await waitFor(() => {
      const reads = fetcher.mock.calls.map(([input]) => new URL(String(input))).filter((url) => url.pathname.startsWith('/api/v1/projects/beacon'))
      expect(reads.filter((url) => url.pathname.endsWith('/history') || url.pathname.endsWith('/sow-timeline')).length).toBe(2)
      expect(reads.every((url) => url.searchParams.get('season') === 'FALL-2026')).toBe(true)
      expect(reads.every((url) => url.pathname.endsWith('/history') || url.searchParams.get('run') === pinnedRun)).toBe(true)
    })
    await act(async () => {
      releaseSemesters({ data: [
        { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['rankings'] },
        { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['projects'] },
      ] })
    })
    expect(screen.getByRole('link', { name: 'Back to projects' })).toHaveAttribute(
      'href', `/projects?season=FALL-2026&run=${pinnedRun}&offset=25`,
    )
  })

  it('loads exact detail/history envelopes and pins the timeline to the resolved project run', async () => {
    const fetcher = renderReadPage(
      '/projects/beacon?run=current&offset=50#task-UI%3A1',
      <Routes>
        <Route path="/projects/:projectPk" element={<ProjectPage />} />
      </Routes>,
      (url) => {
        if (url.pathname.endsWith('/semesters'))
          return { data: [
            { season: 'SPRING-2027', seasonType: 'SPRING', seasonYear: 2027, domains: ['rankings'] },
            { season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['projects'] },
          ] }
        if (url.pathname.endsWith('/sow-timeline')) return { meta, data: timeline }
        if (url.pathname.endsWith('/history'))
          return {
            meta,
            page: { limit: 50, offset: 0, total: 2 },
            data: [
              {
                runId: 'prior', asOf: '2026-11-01T00:00:00Z', percentComplete: 0,
                tasksOverdue: 0, riskCounts: { info: 0, warning: 0, critical: 0 },
              },
              {
                runId: meta.runId, asOf: meta.asOf, percentComplete: 0.5,
                tasksOverdue: 1, riskCounts: { info: 0, warning: 2, critical: 0 },
              },
            ],
          }
        return { meta, data: { summary, detail } }
      },
      true,
    )
    expect(await screen.findByRole('heading', { name: 'Beacon' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Back to projects' })).toHaveAttribute(
      'href', `/projects?run=${meta.runId}&offset=50&season=SPRING-2027`,
    )
    expect(await screen.findByRole('heading', { name: 'SOW progress' })).toBeInTheDocument()
    expect(within(screen.getByRole('complementary', { name: 'SOW timeline' })).getByText('Prepare the release').closest('details')).toHaveAttribute('open')
    const flags = screen.getByRole('region', { name: 'Risk flags' })
    expect(flags).toHaveTextContent('1 warning')
    expect(within(flags).getByText('Review delay')).toBeInTheDocument()
    expect(within(flags).getByText('Two reviews are overdue.')).toBeInTheDocument()
    const health = screen.getByRole('region', { name: 'Project health' })
    expect(health).toHaveTextContent('68/ 100At risk')
    expect(health).toHaveTextContent('Rubric coverage55%')
    expect(health).toHaveTextContent('Delivery25% weight68')
    expect(health).toHaveTextContent('Tasks with supporting evidence55%At risk')
    expect(health).toHaveTextContent('Context')
    expect(health).toHaveTextContent('Ownership source unavailable.')
    expect(health).toHaveTextContent('Not scored: Insufficient source data.')
    const findings = screen.getByRole('region', { name: 'Findings' })
    expect(within(findings).getByText('Observation')).toBeInTheDocument()
    expect(await within(findings).findByText('More PRs merged this week.')).toBeInTheDocument()
    expect(within(findings).getByRole('link', { name: 'Prepare the release' })).toHaveAttribute(
      'href', expect.stringContaining('#task-UI'),
    )
    expect(within(findings).getByText('PR #16')).toBeInTheDocument()
    expect(findings).not.toHaveTextContent('UI:1')
    expect(screen.queryByText('not rendered')).not.toBeInTheDocument()
    const ownership = screen.getByRole('region', { name: 'Ownership' })
    expect(within(ownership).getByText('0')).toBeInTheDocument()
    expect(within(ownership).getByText('60%')).toBeInTheDocument()
    expect(within(ownership).getAllByText('—')).toHaveLength(2)
    expect(await screen.findByText('Median open PR age')).toBeInTheDocument()
    expect(screen.getByText('Median open PR age').closest('figure')).toHaveTextContent('days')
    const history = await screen.findByText('SOW completion by run')
    const [first, last] = history.closest('figure')!.querySelectorAll('circle')
    expect(first).toHaveAttribute('cy', '126')
    expect(last).toHaveAttribute('cy', '69')
    const calls = fetcher.mock.calls.map(([input]) => new URL(String(input)))
    expect(
      calls.find((url) => url.pathname.endsWith('/sow-timeline'))?.searchParams.get('run'),
    ).toBe(meta.runId)
    expect(calls.find((url) => url.pathname.endsWith('/history'))?.searchParams.get('limit')).toBe('50')
  })
})
