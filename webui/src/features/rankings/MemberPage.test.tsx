import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { ada, currentRun } from '../../test/rankingFixtures'
import { renderReadPage } from '../../test/render-read-page'
import { formatMetric } from './formatMetric'
import { MemberPage } from './MemberPage'
import { parsePublishedMemberResponse } from '../../api/contracts/provisional/t62'

const reviewMissing = {
  key: 'review_turnaround_hours',
  label: 'Review turnaround',
  unit: 'hours',
  direction: 'lower_is_better',
  share: 0.5,
  rawValue: null,
  percentile: null,
  groupSize: 0,
  missingReason: 'no_review_requests',
  evidence: {},
}
const document = {
  rankingRunId: currentRun.rankingRunId,
  asOf: '2026-11-01T00:00:00Z',
  rubricVersion: 'v1',
  member: { ...ada, roleTitle: null },
  overall: {
    score: 80,
    rankInGroup: 2,
    rankedInGroup: 5,
    comparisonGroup: 'project:beacon:engineer',
    comparisonGroupLabel: 'Project Beacon',
    coverage: 0.8,
    status: 'ranked',
  },
  explanation: {
    summary: 'Ada completed the first delivery milestone.',
    generated: true,
    model: 'fixture',
    dataGaps: ['no_review_requests'],
  },
  buckets: [
    {
      key: 'delivery',
      label: 'Delivery',
      weight: 0.2,
      score: 71,
      metricCoverage: 0.75,
      note: 'Based on published task matches.',
      metrics: [
        {
          key: 'on_time_rate',
          label: 'On-time completion',
          direction: 'higher_is_better',
          share: 0.5,
          unit: 'ratio',
          rawValue: 0.75,
          percentile: 84,
          groupSize: 0,
          missingReason: null,
          evidence: { pr_refs: [{ organization: 'beacon', repository: 'web', number: 16, url: 'https://git.example.com/beacon/web/pulls/16' }], task_keys: ['UI:1'] },
        },
        reviewMissing,
      ],
    },
  ],
  history: [
    { rankingRunId: 'run-1', asOf: '2026-11-01T00:00:00Z', status: 'ranked', overallScore: 72, rankInGroup: 3 },
    { rankingRunId: 'run-2', asOf: '2026-11-08T00:00:00Z', status: 'ranked', overallScore: 80, rankInGroup: 2 },
  ],
}
const otherDocument = {
  ...document,
  member: { ...ada, roleTitle: null, projectPk: 'atlas', projectName: 'Atlas' },
  overall: {
    ...document.overall,
    comparisonGroupLabel: 'Project Atlas',
    status: 'insufficient_data',
    score: null,
    rankInGroup: null,
    rankedInGroup: null,
  },
  explanation: {
    summary: 'Too few records for a score.',
    generated: false,
    model: 'automatic',
    dataGaps: ['no_peer_ratings'],
  },
  buckets: [{ key: 'review', label: 'Review', weight: 0.15, score: null, metricCoverage: 0, note: null, metrics: [reviewMissing] }],
}
const path = `/rankings/members/member-a?season=FALL-2026&run=${currentRun.rankingRunId}&projectPk=beacon`

function show(url: string, wire: unknown) {
  return renderReadPage(
    url,
    <Routes>
      <Route path="/rankings/members/:userPk" element={<MemberPage />} />
    </Routes>,
    (request) => (request.pathname === '/api/v1/rankings/members/member-a' ? wire : undefined),
  )
}

describe('member ranking detail', () => {
  it('renders publication numbers, missing evidence, trend values and evidence links', async () => {
    expect(() => parsePublishedMemberResponse({ data: [document], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })).not.toThrow()
    const fetcher = show(path, { data: [document], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })
    expect(await screen.findByRole('heading', { name: 'Ada' })).toBeInTheDocument()
    expect(screen.getByText('2 of 5 in Project Beacon')).toBeInTheDocument()
    expect(screen.getByText('80% of the rubric has data')).toBeInTheDocument()
    expect(screen.getByRole('meter', { name: 'Overall score' })).toHaveAttribute('value', '80')
    expect(screen.getByRole('heading', { name: 'Summary' })).toBeInTheDocument()
    expect(screen.getByText(/Written by AI from the numbers below/)).toBeInTheDocument()
    expect(screen.getAllByText('No review requests were available in this semester.')).toHaveLength(
      2,
    )
    expect(screen.getByText('75%')).toBeInTheDocument()
    expect(screen.getByText('Percentile 84')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'web #16' })).toHaveAttribute(
      'href',
      'https://git.example.com/beacon/web/pulls/16',
    )
    expect(screen.getByRole('link', { name: /UI:1/ })).toHaveAttribute(
      'href',
      '/projects/beacon?season=FALL-2026#task-UI%3A1',
    )
    expect(screen.getByText(/current project timeline/)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Flag for calibration' })).not.toBeInTheDocument()
    expect(
      (await screen.findByText('Score by run')).closest('figure')?.querySelectorAll('circle'),
    ).toHaveLength(2)
    expect(
      screen.getByText('Rank by run').closest('figure')?.querySelectorAll('circle'),
    ).toHaveLength(2)
    expect(String(fetcher.mock.calls[0]?.[0])).toContain(`run=${currentRun.rankingRunId}`)
  })

  it('switches between projects without refetching and shows reasons with withheld scores', async () => {
    const user = userEvent.setup()
    expect(() => parsePublishedMemberResponse({ data: [document, otherDocument], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })).not.toThrow()
    const fetcher = show(path, { data: [document, otherDocument], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })
    const select = await screen.findByRole('combobox', { name: 'Project' })
    await user.selectOptions(select, 'atlas')
    expect(screen.getByLabelText('Location')).toHaveTextContent('projectPk=atlas')
    expect(
      within(screen.getByRole('region', { name: 'Overall ranking' })).queryByRole('meter'),
    ).not.toBeInTheDocument()
    expect(
      screen.getByText('Too little evidence was available to publish a score.'),
    ).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: 'Summary' })).toBeInTheDocument()
    expect(screen.getByText('Written automatically from the numbers below.')).toBeInTheDocument()
    expect(screen.getByText('No eligible peer ratings were recorded.')).toBeInTheDocument()
    expect(fetcher).toHaveBeenCalledTimes(1)
  })

  it('says why a member is not ranked and marks a part nobody on the team has data for', async () => {
    const unranked = {
      ...otherDocument,
      overall: { ...otherDocument.overall, statusReason: 'no_merged_code' },
      buckets: [{ ...otherDocument.buckets[0], weight: 0, metrics: [{ ...reviewMissing, rawValue: 0, missingReason: 'no_team_data' }] }],
    }
    show(path.replace('beacon', 'atlas'), { data: [unranked], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })
    expect(await screen.findByText('No merged code')).toBeInTheDocument()
    const part = screen.getByRole('region', { name: 'Review' })
    expect(within(part).getByText('No data yet')).toBeInTheDocument()
    expect(within(part).getByText('Counts for nobody in this group')).toBeInTheDocument()
    expect(within(part).getByText('The team has too little of this data yet to compare people.')).toBeInTheDocument()
  })

  it('canonicalizes alias runs from the published response for project switches and back links', async () => {
    const user = userEvent.setup()
    const rankingRunId = 'resolved-ranking-uuid'
    const publishedDocuments = [
      { ...document, rankingRunId },
      { ...otherDocument, rankingRunId },
    ]
    const back = '/rankings?season=FALL-2026&role=engineer&run=current&projectPk=beacon&offset=50'
    const wire = {
      data: publishedDocuments,
      meta: { runId: rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false },
    }
    show(`/rankings/members/member-a?season=FALL-2026&run=current&projectPk=beacon&back=${encodeURIComponent(back)}`, wire)
    await screen.findByRole('heading', { name: 'Ada' })
    const backLink = screen.getByRole('link', { name: 'Back to rankings' })
    expect(backLink).toHaveAttribute('href', '/rankings?season=FALL-2026&role=engineer&run=resolved-ranking-uuid&projectPk=beacon&offset=50')

    await user.selectOptions(screen.getByRole('combobox', { name: 'Project' }), 'atlas')
    expect(screen.getByLabelText('Location')).toHaveTextContent('run=resolved-ranking-uuid')
    expect(screen.getByLabelText('Location')).toHaveTextContent('projectPk=atlas')
    expect(screen.getByRole('link', { name: 'Back to rankings' })).toHaveAttribute('href', '/rankings?season=FALL-2026&role=engineer&run=resolved-ranking-uuid&projectPk=beacon&offset=50')
  })

  it('does not substitute another project when the URL project is invalid', async () => {
    show(path.replace('projectPk=beacon', 'projectPk=missing'), { data: [document, otherDocument], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })
    expect(await screen.findByRole('alert')).toHaveTextContent('not available for this published member snapshot')
    expect(screen.queryByRole('heading', { name: 'Ada' })).not.toBeInTheDocument()
  })

  it('keeps bare PR numbers as text and rejects unsafe targets without exposing extra evidence fields', async () => {
    const privateValue = 'private-sentinel-not-for-display'
    const evidenceDocument = {
      ...document,
      buckets: [{
        ...document.buckets[0]!,
        metrics: [{
          ...document.buckets[0]!.metrics[0]!,
          evidence: {
            pr_numbers: [17],
            pr_refs: [
              { organization: 'beacon', repository: 'web', number: 18, url: 'javascript:alert(1)' },
              { organization: 'beacon', repository: 'web', number: 19, url: 'https://user:pass@git.example.com/beacon/web/pulls/19' },
              { organization: 'beacon', repository: 'web', number: 20, url: 'https://git.example.com/beacon/other/pulls/20' },
            ],
            task_keys: ['UI:1'], private_contact: privateValue,
          },
        }],
      }],
    }
    show(path, { data: [evidenceDocument], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })
    await screen.findByRole('heading', { name: 'Ada' })
    expect(screen.getByText('PR #17')).not.toHaveAttribute('href')
    expect(screen.getByText('web #18')).not.toHaveAttribute('href')
    expect(screen.getByText('web #19')).not.toHaveAttribute('href')
    expect(screen.getByText('web #20')).not.toHaveAttribute('href')
    expect(screen.queryByText(privateValue)).not.toBeInTheDocument()
  })

  it('keeps same-number PR references distinct by repository', async () => {
    const evidenceDocument = {
      ...document,
      buckets: [{ ...document.buckets[0]!, metrics: [{ ...document.buckets[0]!.metrics[0]!, evidence: {
        pr_refs: [
          { organization: 'beacon', repository: 'frontend', number: 42, url: 'https://git.example.com/beacon/frontend/pulls/42' },
          { organization: 'beacon', repository: 'backend', number: 42, url: 'https://git.example.com/beacon/backend/pulls/42' },
        ],
      } }] }],
    }
    show(path, { data: [evidenceDocument], meta: { runId: currentRun.rankingRunId, asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } })
    await screen.findByRole('heading', { name: 'Ada' })
    expect(screen.getByRole('link', { name: 'frontend #42' })).toHaveAttribute('href', 'https://git.example.com/beacon/frontend/pulls/42')
    expect(screen.getByRole('link', { name: 'backend #42' })).toHaveAttribute('href', 'https://git.example.com/beacon/backend/pulls/42')
  })

  it.each([
    [123, 'lines', '123 lines'],
    [8, 'files', '8 files'],
    [11, 'commits', '11 commits'],
    [2, 'PRs', '2 PRs'],
    [1.5, 'hours', '1.5 hours'],
    [0.75, 'ratio', '75%'],
    [2.6, 'rating_1_3', '2.6 / 3'],
    [3, 'semesters', '3 semesters'],
  ] as const)('formats %d %s', (value, unit, expected) => {
    expect(formatMetric(value, unit)).toBe(expected)
  })
})
