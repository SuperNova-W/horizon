import type { PortfolioStatus } from '../../api/contracts/provisional/portfolio'
import { statusLabels } from './status-labels'

export function StatusBadge({ status }: { status: PortfolioStatus }) {
  return <span className={`portfolio-status status-${status}`}>{statusLabels[status]}</span>
}
