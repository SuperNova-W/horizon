import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { App } from '../app/App'
import { loadMockSource, parseDataSource } from './data-source'
import { rankingsOperation, runsOperation, semestersOperation } from './contracts/provisional/t62'
import { projectOperations } from './contracts/projects'
import { memberOperation } from './contracts/member'

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllEnvs()
})

describe('Horizon data sources', () => {
  it.each([
    [undefined, 'api'],
    ['', 'api'],
    ['mock', 'mock'],
    ['api', 'api'],
  ] as const)('resolves %s to %s', (input, source) => expect(parseDataSource(input)).toBe(source))

  it('loads no fixture client in API mode', async () => {
    vi.stubEnv('VITE_HORIZON_DATA_SOURCE', 'api')
    expect(await loadMockSource()).toBeNull()
    render(
      <MemoryRouter>
        <App />
      </MemoryRouter>,
    )
    expect(screen.queryByText('Demo data')).not.toBeInTheDocument()
  })

  it('does not fall back to live reads when explicit local fixture loading fails', () => {
    vi.stubEnv('VITE_HORIZON_DATA_SOURCE', 'mock')
    render(
      <MemoryRouter>
        <App mockSource={null} />
      </MemoryRouter>,
    )
    expect(screen.getByRole('heading', { name: 'Local fixture unavailable' })).toBeInTheDocument()
    expect(screen.queryByText('Demo data')).not.toBeInTheDocument()
  })

  it('populates the dashboard, preserves snapshot selection and dismisses the preview notice', async () => {
    // Demo snapshots are dated back from today. Mid-month keeps two of them on one calendar page.
    vi.useFakeTimers({ toFake: ['Date'], now: new Date('2026-11-18T12:00:00Z') })
    vi.stubEnv('VITE_HORIZON_DATA_SOURCE', 'mock')
    const client = await loadMockSource()
    const user = userEvent.setup()
    render(
      <MemoryRouter initialEntries={['/dashboard']}>
        <App mockSource={client} />
      </MemoryRouter>,
    )
    await screen.findByRole('link', { name: /Northstar Studio/ })
    expect(screen.getByRole('link', { name: /Active Projects/ })).toHaveTextContent('6')
    const activity = screen.getByRole('region', { name: 'Activity snapshot' })
    expect(within(activity).getByText('26')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /View portfolio as of/ }))
    const calendar = screen.getByRole('dialog', { name: 'Choose a snapshot date' })
    await user.click(within(calendar).getAllByRole('button', { pressed: false }).at(-1)!)
    expect(await within(activity).findByText('32')).toBeInTheDocument()
    const sidebar = screen.getByRole('complementary', { name: 'Workspace sidebar' })
    expect(within(sidebar).queryByLabelText(/account menu/i)).not.toBeInTheDocument()
    expect(within(sidebar).queryByRole('button', { name: /sign out/i })).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Dismiss preview notice' }))
    expect(screen.queryByText('Demo data')).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Insights' })).not.toBeInTheDocument()
  })

  it('marks the demo shell and validates fixtures through the real response parsers', async () => {
    vi.stubEnv('VITE_HORIZON_DATA_SOURCE', 'mock')
    const client = await loadMockSource()
    expect(client).toBeTruthy()
    if (!client) throw new Error('Fixture client unavailable.')
    render(
      <MemoryRouter>
        <App mockSource={client} />
      </MemoryRouter>,
    )
    expect(screen.getByText(/Demo data/)).toBeInTheDocument()
    const [semester] = await client.get(semestersOperation())
    const season = semester!.season
    const selection = { season, run: 'current' }
    const [runs, rankings, member, timeline, history, detail] = await Promise.all([
      client.get(runsOperation(season)),
      client.get(rankingsOperation({ ...selection, role: 'engineer', projectPk: '', limit: 50, offset: 0 })),
      client.get(memberOperation('member-a', selection)),
      client.get(projectOperations.timeline('beacon', selection)),
      client.get(projectOperations.history('beacon', season!)),
      client.get(projectOperations.detail('beacon', selection)),
    ])
    expect(runs).toHaveLength(6)
    expect(new Set(rankings.data.map((row) => row.status))).toEqual(
      new Set(['ranked', 'group_too_small', 'insufficient_data']),
    )
    expect(member.data).toHaveLength(2)
    expect(timeline.data?.tasks).toHaveLength(12)
    expect(history.data).toHaveLength(6)
    expect(detail.data.detail.metrics.weeks).toHaveLength(12)
    expect((await client.get(projectOperations.timeline('atlas', selection))).data.sow).toBeNull()
  })
})
