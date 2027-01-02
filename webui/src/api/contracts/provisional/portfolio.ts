import type { ProvisionalPublicationMetadata } from './common'

/** Presentation draft for T6.6, NOT an approved live API or persisted data model. */
export type PortfolioStatus = 'clear' | 'watch' | 'risk' | 'insufficient' | 'no_code' | 'no_sow' | 'no_progress_list'
export interface PortfolioProject {
  id: string
  companyId: string
  company: string
  name: string
  semester: string
  status: PortfolioStatus
  summary: string
  concerns: string[]
  activityDays: number | null
  openPrs: number | null
  reviewLatencyDays: number | null
  oldestPrDays: number | null
  branchesAhead: number | null
  openIssues: number | null
}
/** One stored week-over-week comparison. Shares are 0 to 1; durations are hours. */
export interface PortfolioChangeItem {
  key: string
  category: 'health' | 'delivery' | 'risk' | 'activity'
  direction: 'improved' | 'worsened' | 'neutral'
  notable: boolean
  message: string
  previous: number | null
  current: number | null
  previousStatus: PortfolioStatus | null
  currentStatus: PortfolioStatus | null
  titles: string[]
}
export interface PortfolioProjectChanges {
  projectId: string
  project: string
  /** Monday of the week compared with; null when there is no earlier snapshot. */
  baselineWeek: string | null
  items: PortfolioChangeItem[]
}
export interface PortfolioSnapshot {
  snapshotId: string
  snapshots: { id: string; label: string }[]
  projects: PortfolioProject[]
  changes: string[]
  /** "computed": stored week-over-week changes; "no_baseline": first week, nothing earlier to
   * compare with; "unavailable": the publication predates the changes stage. Absent in mocks. */
  changesState?: 'computed' | 'no_baseline' | 'unavailable'
  /** Every comparison by project. Absent in mocks and empty in demos, which only have `changes`. */
  projectChanges?: PortfolioProjectChanges[]
  publication: ProvisionalPublicationMetadata
}
