import type { ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'
import { ChartNoAxesCombined, LayoutDashboard, Settings2, UsersRound } from 'lucide-react'
import { MemberPage } from '../features/rankings/MemberPage'
import { RankingsPage } from '../features/rankings/RankingsPage'
import {
  PortfolioDashboard,
  PortfolioProjects,
  PortfolioInsights,
} from '../features/portfolio/PortfolioPages'
import { SettingsPage } from '../features/settings/SettingsPage'
import { ProjectPage, ProjectsPage } from '../features/projects/ProjectPages'

export interface HorizonRoute {
  path: string
  title: string
  element: ReactNode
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
    title: 'Member Rankings',
    element: <RankingsPage />,
    navigation: { icon: UsersRound, description: 'People & contributions' },
  },
  {
    path: '/projects',
    title: 'Projects',
    element: <ProjectsPage />,
    navigation: { icon: ChartNoAxesCombined, description: 'Projects & progress' },
  },
  { path: '/project-health', title: 'Projects', element: <PortfolioProjects /> },
  {
    path: '/insights',
    title: 'Insights',
    element: <PortfolioInsights />,
    navigation: { icon: ChartNoAxesCombined, description: 'Portfolio comparison' },
  },
  {
    path: '/rankings/members/:userPk',
    title: 'Member profile',
    element: <MemberPage />,
  },
  {
    path: '/projects/:projectPk',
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
