import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { describe, expect, it, vi } from 'vitest'
import { App } from './App'

function renderApp(path = '/') {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )
}

describe('Horizon workspace', () => {
  it('opens the dashboard reading only the published portfolio snapshot', async () => {
    const fetcher = vi.fn()
    vi.stubGlobal('fetch', fetcher)
    renderApp()
    expect(await screen.findByRole('heading', { name: 'Your Horizon Outlook' })).toBeInTheDocument()
    expect(
      screen.getByText('No rankings, project scores, or evidence have been loaded.', {
        exact: false,
      }),
    ).toBeInTheDocument()
    // Since 837bb1e the dashboard reads GET /api/v1/portfolio and nothing else.
    for (const [url] of fetcher.mock.calls) {
      expect(String(url)).toMatch(/\/api\/v1\/portfolio$/)
    }
  })

  it('navigates between all three routes while preserving the shell', async () => {
    const user = userEvent.setup()
    const fetcher = vi.fn(async () => new Response(null, { status: 404 }))
    vi.stubGlobal('fetch', fetcher)
    renderApp('/dashboard')
    const nav = screen.getByRole('navigation', { name: 'Primary navigation' })
    expect(within(nav).getByRole('link', { name: 'Member Rankings' })).toBeInTheDocument()
    await user.click(within(nav).getByRole('link', { name: 'Member Rankings' }))
    expect(await screen.findByRole('heading', { name: 'Member Rankings' })).toBeInTheDocument()
    await user.click(within(nav).getByRole('link', { name: 'Dashboard' }))
    expect(await screen.findByRole('heading', { name: 'Your Horizon Outlook' })).toBeInTheDocument()
    expect(fetcher).not.toHaveBeenCalledWith(
      expect.objectContaining({ pathname: '/api/v1/projects' }),
      expect.anything(),
    )
  })

  it('makes tech lead matching discoverable from primary navigation', async () => {
    const user = userEvent.setup()
    vi.stubGlobal('fetch', vi.fn())
    renderApp('/dashboard')
    const nav = screen.getByRole('navigation', { name: 'Primary navigation' })
    await user.click(within(nav).getByRole('link', { name: 'Tech lead matching' }))
    expect(await screen.findByRole('heading', { name: 'Tech lead matching' })).toBeInTheDocument()
  })

  it('marks only tech lead matching current in the sidebar and mobile drawer', async () => {
    const user = userEvent.setup()
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(null, { status: 404 })),
    )
    renderApp('/projects/lead-matching')

    const sidebar = screen.getByRole('navigation', { name: 'Primary navigation' })
    const sidebarCurrent = within(sidebar).getAllByRole('link', { current: 'page' })
    expect(sidebarCurrent).toHaveLength(1)
    expect(sidebarCurrent[0]).toHaveAccessibleName('Tech lead matching')
    expect(within(sidebar).getByRole('link', { name: 'Dashboard' })).not.toHaveClass('active')

    await user.click(screen.getByRole('button', { name: 'Open navigation' }))
    const drawer = screen.getByRole('dialog', { name: 'Workspace navigation' })
    const drawerNav = within(drawer).getByRole('navigation', { name: 'Primary navigation' })
    const drawerCurrent = within(drawerNav).getAllByRole('link', { current: 'page' })
    expect(drawerCurrent).toHaveLength(1)
    expect(drawerCurrent[0]).toHaveAccessibleName('Tech lead matching')
    expect(within(drawerNav).getByRole('link', { name: 'Dashboard' })).not.toHaveClass('active')
  })

  it.each(['/projects/beacon'])('keeps Dashboard current on a project page (%s)', (path) => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(null, { status: 404 })),
    )
    renderApp(path)
    const nav = screen.getByRole('navigation', { name: 'Primary navigation' })
    const current = within(nav).getAllByRole('link', { current: 'page' })
    expect(current).toHaveLength(1)
    expect(current[0]).toHaveAccessibleName('Dashboard')
    expect(within(nav).queryByRole('link', { name: 'Projects' })).not.toBeInTheDocument()
    expect(within(nav).queryByRole('link', { name: 'Insights' })).not.toBeInTheDocument()
    expect(within(nav).getByRole('link', { name: 'Tech lead matching' })).not.toHaveClass('active')
  })

  it('supports direct feature links and does not show invented records', async () => {
    renderApp('/rankings')
    expect(await screen.findByRole('heading', { name: 'Member Rankings' })).toBeInTheDocument()
    expect(screen.getByRole('combobox', { name: 'Semester' })).toBeDisabled()
    expect(await screen.findByText('Loading semesters')).toBeInTheDocument()
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
  })

  it('has no sign-in page: Horizon is open to everyone', () => {
    renderApp('/sign-in')
    expect(
      screen.getByRole('heading', { name: 'This page is beyond the horizon' }),
    ).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /authentik/i })).not.toBeInTheDocument()
  })

  it('provides a useful fallback for unknown routes', () => {
    renderApp('/not-a-feature')
    expect(
      screen.getByRole('heading', { name: 'This page is beyond the horizon' }),
    ).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Back to dashboard' })).toHaveAttribute(
      'href',
      '/dashboard',
    )
  })

  it('opens the mobile navigation and closes it after route selection', async () => {
    const user = userEvent.setup()
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(null, { status: 404 })),
    )
    renderApp()
    await user.click(screen.getByRole('button', { name: 'Open navigation' }))
    const dialog = screen.getByRole('dialog', { name: 'Workspace navigation' })
    expect(dialog).toHaveAttribute('open')
    await user.click(within(dialog).getByRole('link', { name: 'Member Rankings' }))
    expect(dialog).not.toHaveAttribute('open')
    expect(await screen.findByRole('heading', { name: 'Member Rankings' })).toBeInTheDocument()
  })
})
