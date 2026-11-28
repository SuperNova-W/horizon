import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Route, Routes } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { renderReadPage } from '../../test/render-read-page'
import { ada, currentRun, finalRun } from '../../test/rankingFixtures'
import { RankingsPage } from './RankingsPage'

const rows = [
  { ...ada, userPk: 'member-d', name: 'Dora', status: 'insufficient_data', rankInGroup: null, overallScore: null },
  ada,
  { ...ada, userPk: 'member-c', name: 'Clara', status: 'group_too_small', rankInGroup: null, overallScore: null },
  { ...ada, userPk: 'member-b', name: 'Finn', projectPk: 'atlas', projectName: 'Atlas', comparisonGroup: 'atlas-group', comparisonGroupLabel: 'Project Atlas' },
]

const toT62 = (row: (typeof rows)[number]) => ({
  userPk: row.userPk,
  name: row.name,
  projectPk: row.projectPk,
  projectName: row.projectName,
  role: row.role,
  comparisonGroup: row.comparisonGroup,
  comparisonGroupLabel: row.comparisonGroupLabel,
  status: row.status === 'ranked' ? 'ranked' : row.status,
  overallScore: row.overallScore,
  coverage: row.coverage,
  rankInGroup: row.rankInGroup,
  rankedInGroup: row.rankedInGroup,
  tenureSemesters: 1,
  bucketScores: Object.fromEntries(row.buckets.map((bucket) => [bucket.bucketKey, bucket.score])),
})

function rankings(url: URL) {
  if (url.pathname === '/api/v1/semesters')
    return { data: [{ season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] }] }
  if (url.pathname.endsWith('/runs'))
    return { data: [currentRun, finalRun].map((run, index) => ({ runId: run.rankingRunId, asOf: run.asOf, isFinal: run.isFinal, isCurrent: index === 0 })) }
  if (url.pathname !== '/api/v1/rankings') return undefined
  const requestedRun = url.searchParams.get('run')
  const run = requestedRun === 'final' || requestedRun === finalRun.rankingRunId ? finalRun : currentRun
  const techLeads = url.searchParams.get('role') === 'tech_lead'
  const project = url.searchParams.get('projectPk')
  const matching = (techLeads ? [rows[1]!, rows[3]!] : rows).filter((row) => !project || row.projectPk === project)
  const limit = Number(url.searchParams.get('limit') ?? 50)
  const offset = Number(url.searchParams.get('offset') ?? 0)
  return {
    data: matching.slice(offset, offset + limit).map((row) => toT62(techLeads ? { ...row, role: 'tech_lead' } : row)),
    meta: { runId: run.rankingRunId, asOf: run.asOf, publishedAt: run.asOf, isFinal: run.isFinal, stale: run.stale },
    page: { limit, offset, total: matching.length },
  }
}

function renderRankings(path = '/rankings?season=FALL-2026') {
  return renderReadPage(path, <Routes>
    <Route path="/rankings" element={<RankingsPage />} />
    <Route path="/rankings/members/:userPk" element={<h1>Member detail</h1>} />
  </Routes>, rankings)
}

describe('published rankings with the peer presentation', () => {
  it('uses the public run in member links and prefetches route code without calling the incompatible member endpoint', async () => {
    const user = userEvent.setup()
    const fetcher = renderRankings()
    const link = await screen.findByRole('link', { name: 'Ada' })
    await user.hover(link)
    await waitFor(() => expect(link).toHaveAttribute('href', expect.stringContaining(`run=${currentRun.rankingRunId}`)))
    expect(fetcher.mock.calls.some(([input]) => new URL(String(input)).pathname.includes('/rankings/members/'))).toBe(false)
    await user.click(link)
    expect(await screen.findByRole('heading', { name: 'Member detail' })).toBeInTheDocument()
  })

  it('groups engineers and orders unranked rows after ranked rows without scores', async () => {
    renderRankings()
    const beacon = await screen.findByRole('region', { name: 'Project Beacon rankings' })
    expect(screen.getByRole('heading', { name: 'Project Atlas' })).toBeInTheDocument()
    const [, first, second, third] = within(beacon).getAllByRole('row')
    expect(first).toHaveTextContent('Ada')
    expect(second).toHaveTextContent('Clara')
    expect(third).toHaveTextContent('Dora')
    expect(within(second!).queryByRole('meter')).not.toBeInTheDocument()
    expect(within(third!).queryByRole('meter')).not.toBeInTheDocument()
    expect(screen.getByText('Provisional')).toBeInTheDocument()
  })

  it('writes filters to the URL and uses one club-wide tech lead list', async () => {
    const user = userEvent.setup()
    const fetcher = renderRankings()
    await screen.findByRole('link', { name: 'Finn' })
    await user.selectOptions(screen.getByRole('combobox', { name: 'Project' }), 'atlas')
    expect(await screen.findByRole('region', { name: 'Project Atlas rankings' })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Ada' })).not.toBeInTheDocument()
    expect(screen.getByLabelText('Location')).toHaveTextContent('projectPk=atlas')
    await user.selectOptions(screen.getByRole('combobox', { name: 'Role' }), 'tech_lead')
    expect(await screen.findByRole('region', { name: 'All tech leads rankings' })).toBeInTheDocument()
    expect(screen.queryByRole('combobox', { name: 'Project' })).not.toBeInTheDocument()
    expect(screen.getByLabelText('Location')).not.toHaveTextContent('projectPk')
    expect(fetcher.mock.calls.some(([input]) => new URL(String(input)).searchParams.get('role') === 'tech_lead')).toBe(true)
  })

  it('selects final and preserves the exact displayed run on member navigation', async () => {
    const user = userEvent.setup()
    renderRankings()
    const selector = await screen.findByRole('combobox', { name: 'Published run' })
    await screen.findByRole('option', { name: /Final ·/ })
    await user.selectOptions(selector, 'final')
    expect(await screen.findByText('Final', { exact: true })).toBeInTheDocument()
    expect(screen.getByLabelText('Location')).toHaveTextContent('run=final')
    await user.selectOptions(selector, currentRun.rankingRunId)
    const link = await screen.findByRole('link', { name: 'Ada' })
    expect(link).toHaveAttribute('href', expect.stringContaining(`run=${currentRun.rankingRunId}`))
    await user.click(link)
    expect(screen.getByRole('heading', { name: 'Member detail' })).toBeInTheDocument()
  })
})
