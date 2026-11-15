import { describe, expect, it, vi } from 'vitest'
import { fireEvent, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { renderReadPage } from '../../test/render-read-page'
import { ShortlistPage } from './ShortlistPage'

const runId = '00000000-0000-0000-0000-000000000002'
const asOf = '2026-11-08T13:00:00Z'
const row = (values: Record<string, unknown> = {}) => ({
  userPk: 'person-1', name: 'Ari Example', projectPk: 'project-a', projectName: 'Project A',
  role: 'engineer', comparisonGroup: 'project:project-a:engineer',
  comparisonGroupLabel: 'Project A engineers', status: 'ranked', overallScore: 91,
  coverage: 0.9, rankInGroup: 1, rankedInGroup: 2, tenureSemesters: 2,
  bucketScores: { code_ownership: 90, delivery: null }, ...values,
})

function setup(path = '/rankings/shortlist?season=FALL-2026&run=current') {
  const requests: URL[] = []
  const handler = (url: URL) => {
    requests.push(url)
    const params = url.searchParams
    if (url.pathname.endsWith('/semesters'))
      return { data: [{ season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] }] }
    if (url.pathname.endsWith('/rankings/runs'))
      return { data: [
        { runId, asOf, isFinal: false, isCurrent: true },
        { runId: '00000000-0000-0000-0000-000000000001', asOf: '2026-11-01T13:00:00Z', isFinal: false, isCurrent: false },
      ] }
    if (url.pathname === '/api/v1/rankings') {
      const project = params.get('role') === 'tech_lead'
        ? row({ role: 'tech_lead', projectPk: 'project-b', projectName: 'Project B', comparisonGroup: 'club:tech_lead', comparisonGroupLabel: 'Tech leads', overallScore: 88 })
        : row()
      return { data: [project], meta: { runId: params.get('run'), asOf, publishedAt: asOf, isFinal: false, stale: false }, page: { limit: 200, offset: 0, total: 1 } }
    }
    if (url.pathname.endsWith('/shortlist-candidates')) {
      let data = params.get('role') === 'tech_lead'
        ? [row({ role: 'tech_lead', projectPk: 'project-b', projectName: 'Project B', comparisonGroup: 'club:tech_lead', comparisonGroupLabel: 'Tech leads', overallScore: 88 })]
        : [row(), row({ userPk: 'person-2', name: 'Bea Example', projectPk: 'project-a', projectName: 'Project A', overallScore: 82, rankInGroup: 2 })]
      if (Number(params.get('minScore')) >= 99) data = []
      if (params.get('offset') === '50') data = [row({ userPk: 'person-3', name: 'Cam Example', rankInGroup: 3 })]
      return { data, meta: { runId: params.get('run'), asOf, publishedAt: asOf, isFinal: false, stale: false }, page: { limit: 50, offset: Number(params.get('offset')), total: params.get('offset') === '50' ? 51 : 51 } }
    }
    return undefined
  }
  renderReadPage(path, <ShortlistPage />, handler)
  return requests
}

describe('event shortlist', () => {
  it('builds exact candidate filters from URL state and requests the resolved UUID', async () => {
    const user = userEvent.setup()
    const requests = setup()
    await screen.findByRole('region', { name: 'Shortlist candidates' })
    await user.selectOptions(screen.getByLabelText('Role'), 'tech_lead')
    await user.selectOptions(screen.getByLabelText('Project'), 'project-b')
    await user.clear(screen.getByLabelText('Minimum score'))
    await user.type(screen.getByLabelText('Minimum score'), '80')
    await user.clear(screen.getByLabelText('Minimum coverage'))
    await user.type(screen.getByLabelText('Minimum coverage'), '0.5')
    await user.clear(screen.getByLabelText('Minimum tenure'))
    await user.type(screen.getByLabelText('Minimum tenure'), '2')
    await waitFor(() => {
      const request = requests.filter((url) => url.pathname.endsWith('/shortlist-candidates')).at(-1)
      expect(request?.searchParams.get('run')).toBe(runId)
      expect(request?.searchParams.get('role')).toBe('tech_lead')
      expect(request?.searchParams.get('projectPk')).toBe('project-b')
      expect(request?.searchParams.get('minScore')).toBe('80')
      expect(request?.searchParams.get('minCoverage')).toBe('0.5')
      expect(request?.searchParams.get('minTenure')).toBe('2')
    })
    expect(screen.getByLabelText('Location')).toHaveTextContent('role=tech_lead')
  })

  it('keeps an unavailable explicit UUID visible instead of substituting the current run', async () => {
    const unavailableRun = '00000000-0000-0000-0000-000000000099'
    const requests: URL[] = []
    renderReadPage(`/rankings/shortlist?run=${unavailableRun}`, <ShortlistPage />, (url) => {
      requests.push(url)
      if (url.pathname.endsWith('/semesters')) return { data: [{ season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] }] }
      if (url.pathname.endsWith('/runs')) return { data: [{ runId, asOf, isFinal: false, isCurrent: true }] }
      return undefined
    })
    expect(await screen.findByText('The selected published run is not available for this semester. Choose a listed run to continue.')).toBeInTheDocument()
    expect(screen.getByLabelText('Location')).toHaveTextContent(`run=${unavailableRun}`)
    expect(requests.some((url) => url.pathname.endsWith('/shortlist-candidates'))).toBe(false)
  })

  it('sends explicit zero boundary thresholds without coercion', async () => {
    const requests = setup('/rankings/shortlist?season=FALL-2026&run=current&minScore=0&minCoverage=0&minTenure=0')
    await screen.findByRole('region', { name: 'Shortlist candidates' })
    await waitFor(() => {
      const request = requests.filter((url) => url.pathname.endsWith('/shortlist-candidates')).at(-1)
      expect(request?.searchParams.get('minScore')).toBe('0')
      expect(request?.searchParams.get('minCoverage')).toBe('0')
      expect(request?.searchParams.get('minTenure')).toBe('0')
    })
  })

  it('replaces a person context visibly, retains it across filter and page changes, and exports the pinned date', async () => {
    const user = userEvent.setup()
    const requests = setup()
    await screen.findByRole('checkbox', { name: /Ari Example, engineer, Project A/ })
    await user.click(screen.getByRole('checkbox', { name: /Ari Example, engineer, Project A/ }))
    expect(within(screen.getByRole('listitem')).getByText('Ari Example')).toBeInTheDocument()
    expect(screen.getByRole('listitem')).toHaveTextContent('Engineer')
    expect(screen.getByRole('listitem')).toHaveTextContent('Project A')

    await user.selectOptions(screen.getByLabelText('Role'), 'tech_lead')
    await screen.findByRole('checkbox', { name: /Ari Example, tech lead, Project B/ })
    await user.click(screen.getByRole('checkbox', { name: /Ari Example, tech lead, Project B/ }))
    expect(screen.getAllByRole('listitem')).toHaveLength(1)
    expect(screen.getByRole('listitem')).toHaveTextContent('Tech lead')
    expect(screen.getByRole('listitem')).toHaveTextContent('Project B')

    await user.clear(screen.getByLabelText('Minimum score'))
    await user.type(screen.getByLabelText('Minimum score'), '99')
    expect(await screen.findByText('No ranked members match these filters.')).toBeInTheDocument()
    expect(screen.getByRole('listitem')).toHaveTextContent('Tech lead')
    expect(screen.getByRole('button', { name: /Export CSV/ })).toBeEnabled()

    let downloaded: Blob | undefined
    const createObjectURL = vi.fn((blob: Blob) => { downloaded = blob; return 'blob:shortlist' })
    const revokeObjectURL = vi.fn()
    vi.stubGlobal('URL', { ...URL, createObjectURL, revokeObjectURL })
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
      expect(this.download).toBe('horizon-shortlist-fall-2026-2026-11-08.csv')
    })
    fireEvent.click(screen.getByRole('button', { name: /Export CSV/ }))
    expect(createObjectURL).toHaveBeenCalledOnce()
    expect(downloaded?.type).toBe('text/csv;charset=utf-8')
    expect(downloaded).toBeInstanceOf(Blob)
    expect(click).toHaveBeenCalledOnce()
    expect(requests.filter((url) => url.pathname.endsWith('/shortlist-candidates')).every((url) => url.searchParams.get('run') === runId)).toBe(true)
    click.mockRestore()
    vi.unstubAllGlobals()
  })

  it('keeps selection on a different page and provides explicit removal', async () => {
    const user = userEvent.setup()
    setup()
    await user.click(await screen.findByRole('checkbox', { name: /Ari Example, engineer, Project A/ }))
    await user.click(screen.getByRole('button', { name: /Next/ }))
    await screen.findByRole('checkbox', { name: /Cam Example/ })
    expect(screen.getByRole('listitem')).toHaveTextContent('Ari Example')
    expect(screen.getByRole('listitem')).toHaveTextContent('Engineer')
    await user.click(screen.getByRole('button', { name: /Remove Ari Example from shortlist/ }))
    expect(screen.getByText('No people selected.')).toBeInTheDocument()
  })

  it('blocks invalid thresholds without broadening requests and retains same-run selections until correction', async () => {
    const user = userEvent.setup()
    const requests = setup('/rankings/shortlist?season=FALL-2026&run=current&minScore=80')
    await user.click(await screen.findByRole('checkbox', { name: /Ari Example, engineer, Project A/ }))

    const requestCountBeforeInvalidEdit = requests.filter((url) => url.pathname.endsWith('/shortlist-candidates')).length
    fireEvent.change(screen.getByLabelText('Minimum score'), { target: { value: '101' } })
    expect(await screen.findByRole('alert')).toHaveTextContent('Minimum score must be a finite number from 0 to 100.')
    expect(screen.getByLabelText('Minimum score')).toHaveAttribute('aria-invalid', 'true')
    expect(screen.getByText(/CSV export is paused until minimum filters are valid/)).toBeInTheDocument()
    expect(screen.getByRole('listitem')).toHaveTextContent('Ari Example')
    expect(screen.getByRole('button', { name: /Export CSV/ })).toBeDisabled()
    expect(requests.filter((url) => url.pathname.endsWith('/shortlist-candidates')).slice(requestCountBeforeInvalidEdit).some((url) => url.searchParams.get('minScore') === '0')).toBe(false)

    fireEvent.change(screen.getByLabelText('Minimum score'), { target: { value: '100' } })
    fireEvent.change(screen.getByLabelText('Minimum coverage'), { target: { value: '1' } })
    fireEvent.change(screen.getByLabelText('Minimum tenure'), { target: { value: '0' } })
    await waitFor(() => {
      const request = requests.filter((url) => url.pathname.endsWith('/shortlist-candidates')).at(-1)
      expect(request?.searchParams.get('minScore')).toBe('100')
      expect(request?.searchParams.get('minCoverage')).toBe('1')
      expect(request?.searchParams.get('minTenure')).toBe('0')
    })
    expect(screen.getByRole('listitem')).toHaveTextContent('Ari Example')
  })

  it.each([
    ['negative score', 'minScore=-1'],
    ['malformed score', 'minScore=0x10'],
    ['nonfinite coverage', 'minCoverage=Infinity'],
    ['negative coverage', 'minCoverage=-0.1'],
    ['coverage above one', 'minCoverage=1.1'],
    ['fractional tenure', 'minTenure=2.5'],
    ['negative tenure', 'minTenure=-1'],
    ['nonfinite score', 'minScore=NaN'],
  ])('shows validation and blocks candidate reads for %s', async (_label, query) => {
    const requests: URL[] = []
    renderReadPage(`/rankings/shortlist?season=FALL-2026&run=current&${query}`, <ShortlistPage />, (url) => {
      requests.push(url)
      if (url.pathname.endsWith('/semesters')) return { data: [{ season: 'FALL-2026', seasonType: 'FALL', seasonYear: 2026, domains: ['rankings'] }] }
      if (url.pathname.endsWith('/runs')) return { data: [{ runId, asOf, isFinal: false, isCurrent: true }] }
      if (url.pathname.endsWith('/rankings/runs') || url.pathname.endsWith('/rankings')) return { data: [], meta: { runId, asOf, publishedAt: asOf, isFinal: false, stale: false }, page: { limit: 50, offset: 0, total: 0 } }
      return undefined
    })
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(requests.some((url) => url.pathname.endsWith('/shortlist-candidates'))).toBe(false)
    expect(screen.getByRole('button', { name: /Export CSV/ })).toBeDisabled()
  })
})
