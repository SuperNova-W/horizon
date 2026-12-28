import { MemberRoute } from './MemberRoute'
import { lazy, type ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'
import { LayoutDashboard, Settings2, UsersRound } from 'lucide-react'
import { Navigate } from 'react-router-dom'
import {
  PortfolioDashboard,
  PortfolioProjects,
  PortfolioInsights,
} from '../features/portfolio/PortfolioPages'
import { SettingsPage } from '../features/settings/SettingsPage'
import { loadLeadMatching, loadMember, loadProject, loadRankings, loadShortlist } from './route-loaders'

const RankingsPage = lazy(() => loadRankings().then((module) => ({ default: module.RankingsPage })))
const ShortlistPage = lazy(() => loadShortlist().then((module) => ({ default: module.ShortlistPage })))
const ProjectPage = lazy(() => loadProject().then((module) => ({ default: module.ProjectPage })))
const LeadMatchingPage = lazy(() => loadLeadMatching().then((module) => ({ default: module.LeadMatchingPage })))

export interface HorizonRoute {
  path: string
  title: string
  element: ReactNode
  preload?: () => Promise<unknown>
  navigation?: {
    icon: LucideIcon
    description: string
    group?: 'preferences'
  }
}

/** Horizon is open to everyone: every route is public. Data pages wait for the read API. */
export const horizonRoutes: readonly HorizonRoute[] = [
  {
    path: '/dashboard',
    title: 'Dashboard',
    element: <PortfolioDashboard />,
    navigation: { icon: LayoutDashboard, description: 'Your workspace overview' },
  },
  {
    path: '/rankings',
    preload: loadRankings,
    title: 'Member Rankings',
    element: <RankingsPage />,
    navigation: { icon: UsersRound, description: 'People & contributions' },
  },
  {
    path: '/rankings/shortlist',
    preload: loadShortlist,
    title: 'Event shortlist',
    element: <ShortlistPage />,
  },
  // The projects list duplicated the dashboard and was removed (2026-12-25); old links land on the dashboard.
  { path: '/projects', title: 'Dashboard', element: <Navigate to="/dashboard" replace /> },
  { path: '/project-health', title: 'Projects', element: <PortfolioProjects /> },
  { path: '/projects/lead-matching', preload: loadLeadMatching, title: 'Tech lead matching', element: <LeadMatchingPage />, navigation: { icon: UsersRound, description: 'Published file evidence matching' } },
  {
    path: '/insights',
    title: 'Insights',
    // Hidden from the sidebar for now (2026-12-25); the page still works at /insights.
    element: <PortfolioInsights />,
  },
  {
    path: '/rankings/members/:userPk',
    preload: loadMember,
    title: 'Member profile',
    element: <MemberRoute />,
  },
  {
    path: '/projects/:projectPk',
    preload: loadProject,
    title: 'Project detail',
    element: <ProjectPage />,
  },
  {
    path: '/settings',
    title: 'Settings',
    element: <SettingsPage />,
    navigation: { icon: Settings2, description: 'Appearance & workspace', group: 'preferences' },
  },
]
