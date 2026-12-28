import { Suspense, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { Link, Outlet, useLocation, matchPath } from 'react-router-dom'
import {
  PanelLeft,
  ChevronRight,
  X,
  Monitor,
  Moon,
  Sun,
} from 'lucide-react'
import { horizonRoutes, type HorizonRoute } from '../../app/routes'
import { useAppearance } from '../../theme/context'
import { SnapshotControl } from '../../features/portfolio/PortfolioPages'
import { LoadingState } from '../ui/States'
import { moveFrom } from '../ui/motion'
import './portal-shell.css'

function Navigation({
  routes,
  onNavigate,
}: {
  routes: readonly HorizonRoute[]
  onNavigate?: () => void
}) {
  const location = useLocation()
  const navigation = useRef<HTMLElement>(null)
  const previous = useRef<DOMRect>(null)
  useLayoutEffect(() => {
    const marker = navigation.current?.querySelector<HTMLElement>('.active .portal-nav-marker')
    if (!marker) return
    if (previous.current) moveFrom(marker, previous.current)
    previous.current = marker.getBoundingClientRect()
  }, [location.pathname])
  const order = ['/dashboard', '/projects/lead-matching', '/insights', '/rankings', '/settings']
  const visible = routes
    .filter((route) => route.navigation)
    .sort((a, b) => order.indexOf(a.path) - order.indexOf(b.path))
  const exactRoute = visible.find((route) => matchPath({ path: route.path, end: true }, location.pathname))
  // A project page is opened from the dashboard, so the dashboard stays current there.
  const fromDashboard = matchPath({ path: '/projects/:projectPk', end: true }, location.pathname)
  const activeRoute = exactRoute ?? visible
    .filter((route) => matchPath({ path: route.path, end: false }, location.pathname))
    .sort((a, b) => b.path.length - a.path.length)[0]
    ?? (fromDashboard ? visible.find((route) => route.path === '/dashboard') : undefined)
  return (
    <nav ref={navigation} aria-label="Primary navigation" className="portfolio-navigation">
      {visible.map((route) => (
        <Link
          key={route.path}
          to={route.path}
          aria-current={route.path === activeRoute?.path ? 'page' : undefined}
          onClick={onNavigate}
          onPointerEnter={() => void route.preload?.()}
          onFocus={() => void route.preload?.()}
          onPointerDown={() => void route.preload?.()}
          className={route.path === activeRoute?.path ? 'top-nav-link active' : 'top-nav-link'}
        >
          <i className="portal-nav-marker" aria-hidden="true" />
          {route.navigation && <route.navigation.icon size={16} aria-hidden="true" />}
          <span>{route.title}</span>
        </Link>
      ))}
    </nav>
  )
}
function SidebarBrand() {
  return (
    <Link className="portfolio-brand" to="/dashboard" aria-label="Horizon dashboard">
      <span className="portfolio-logo" aria-hidden="true">
        <img src="/favicon.svg" width={32} height={32} alt="" />
      </span>
      <span className="portal-brand-label">
        <strong>App Dev Club</strong>
        <span>Horizon Portal</span>
      </span>
    </Link>
  )
}

export function AppLayout({
  routes = horizonRoutes,
  banner,
}: {
  routes?: readonly HorizonRoute[]
  banner?: ReactNode
}) {
  const location = useLocation()
  const route = routes.find((item) => matchPath({ path: item.path, end: true }, location.pathname))
  const title = route?.title ?? 'Page not found'
  const dialogRef = useRef<HTMLDialogElement>(null)
  const mainRef = useRef<HTMLElement>(null)
  const { appearance, resolved } = useAppearance()
  const AppearanceIcon = appearance === 'system' ? Monitor : resolved === 'dark' ? Moon : Sun
  const [collapsed, setCollapsed] = useState(false)
  const [showPreview, setShowPreview] = useState(true)
  useEffect(() => {
    const sync = () => {
      document.documentElement.dataset.paused = String(document.hidden)
    }
    sync()
    document.addEventListener('visibilitychange', sync)
    return () => document.removeEventListener('visibilitychange', sync)
  }, [])
  useEffect(() => {
    document.title = title + ' · Horizon'
    mainRef.current?.focus({ preventScroll: true })
  }, [title])
  return (
    <div
      className="portfolio-shell portal-shell"
      data-sidebar-collapsed={collapsed}
      data-workspace={location.pathname.startsWith('/projects/') ? 'project' : undefined}
    >
      <a href="#main-content" className="skip-link">
        Skip to content
      </a>
      <aside className="portal-sidebar" aria-label="Workspace sidebar">
        <SidebarBrand />
        <p className="portal-nav-label">Workspace</p>
        <Navigation routes={routes} />
      </aside>
      <div className="portal-inset">
        <header className="portal-toolbar">
          <button
            type="button"
            className="icon-button portal-sheet-trigger"
            aria-label="Open navigation"
            onClick={() => dialogRef.current?.showModal()}
          >
            <PanelLeft size={18} />
          </button>
          <button
            type="button"
            className="icon-button portal-sidebar-trigger"
            aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            aria-expanded={!collapsed}
            onClick={() => setCollapsed((value) => !value)}
          >
            <PanelLeft size={18} />
          </button>
          <span className="portal-divider" aria-hidden="true" />
          <nav aria-label="Breadcrumb" className="portal-breadcrumb">
            <Link to="/dashboard">Horizon</Link>
            <ChevronRight size={13} aria-hidden="true" />
            <span aria-current="page">{title}</span>
          </nav>
          <div className="portfolio-header-actions">
            {(banner ||
              ['/dashboard', '/insights', '/project-health'].includes(location.pathname)) && (
              <SnapshotControl />
            )}
            <Link
              to="/settings"
              className="icon-button"
              aria-label="Appearance settings"
              title={'Appearance: ' + appearance}
            >
              <AppearanceIcon size={18} />
            </Link>
          </div>
        </header>
        <dialog
          ref={dialogRef}
          className="mobile-drawer"
          aria-label="Workspace navigation"
          onClick={(event) => {
            if (event.target === event.currentTarget) dialogRef.current?.close()
          }}
        >
          <button
            className="icon-button drawer-close"
            aria-label="Close navigation"
            onClick={() => dialogRef.current?.close()}
          >
            <X size={20} />
          </button>
          <h2 className="sr-only">Horizon workspace</h2>
          <SidebarBrand />
          <p className="portal-nav-label">Workspace</p>
          <Navigation routes={routes} onNavigate={() => dialogRef.current?.close()} />
        </dialog>
        <main id="main-content" className="portfolio-main" ref={mainRef} tabIndex={-1}>
          <Suspense fallback={<LoadingState />}>
            <Outlet />
          </Suspense>
        </main>
        <footer className="portfolio-footer">
          <span>App Dev Horizon</span>
          <Link to="/settings">Settings</Link>
        </footer>
      </div>
      {banner && showPreview && (
        <aside className="portal-preview-notice" aria-label="Local preview">
          {banner}
          <button
            className="icon-button"
            type="button"
            onClick={() => setShowPreview(false)}
            aria-label="Dismiss preview notice"
          >
            <X size={16} aria-hidden="true" />
          </button>
        </aside>
      )}
    </div>
  )
}
