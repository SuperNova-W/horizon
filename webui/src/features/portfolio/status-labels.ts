import type { PortfolioStatus } from '../../api/contracts/provisional/portfolio'

export const statusLabels: Record<PortfolioStatus, string> = {
  clear: 'Clear',
  watch: 'Watch',
  risk: 'At Risk',
  insufficient: 'Insufficient Data',
  no_code: 'No Code Yet',
  no_sow: 'No SOW Yet',
  no_progress_list: 'No Progress List',
}
