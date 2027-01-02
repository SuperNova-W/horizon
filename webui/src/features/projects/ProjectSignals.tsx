import { Link, useLocation } from 'react-router-dom'
import type { Finding, RiskFlag } from '../../api/contracts/projects'
import { taskAnchor } from '../../api/links'
import { nameTasks } from './signal-text'

type Severity = RiskFlag['severity']

const severityOrder: Record<Severity, number> = { critical: 0, warning: 1, info: 2 }
const severityLabel: Record<Severity, string> = { critical: 'Critical', warning: 'Warning', info: 'Info' }

const flagTitles: Record<string, string> = {
  overdue_tasks: 'Tasks to confirm',
  no_sow: 'No statement of work',
  no_recent_merges: 'No recent merges',
  review_bottleneck: 'Slow first reviews',
  single_owner: 'Single owner',
  unresolved_identities: 'Unresolved identities',
}

const findingTitles: Record<Finding['type'], string> = {
  milestone_risk: 'Milestone at risk',
  uncovered_scope: 'Scope without work',
  unplanned_work: 'Unplanned work',
  evidence_gap: 'Evidence gap',
  other: 'Observation',
}

function humanize(key: string) {
  const text = key.replace(/[_-]+/g, ' ').trim()
  return text ? text.charAt(0).toUpperCase() + text.slice(1) : 'Flag'
}

function bySeverity<T extends { severity: Severity }>(items: T[]) {
  return items
    .map((item, index) => ({ item, index }))
    .sort((a, b) => severityOrder[a.item.severity] - severityOrder[b.item.severity] || a.index - b.index)
    .map(({ item }) => item)
}

function SeverityMark({ severity }: { severity: Severity }) {
  return (
    <span className="signal-mark" data-severity={severity}>
      <span className="sr-only">{severityLabel[severity]}: </span>
    </span>
  )
}

/** "1 critical · 2 warnings" for the panel header; empty when there is nothing. */
export function SeverityCounts({ items }: { items: { severity: Severity }[] }) {
  const counts = items.reduce<Record<Severity, number>>(
    (total, { severity }) => ({ ...total, [severity]: total[severity] + 1 }),
    { critical: 0, warning: 0, info: 0 },
  )
  const parts = (['critical', 'warning', 'info'] as const)
    .filter((severity) => counts[severity] > 0)
    .map((severity) => (
      <span key={severity} className="signal-count" data-severity={severity}>
        {counts[severity]} {severity === 'warning' && counts[severity] > 1 ? 'warnings' : severity}
      </span>
    ))
  return parts.length ? <div className="signal-counts">{parts}</div> : null
}

export function RiskFlagList({ flags }: { flags: RiskFlag[] }) {
  if (!flags.length) return <p className="signal-empty">No risk flags this run.</p>
  return (
    <ul className="signal-list">
      {bySeverity(flags).map((flag) => (
        <li key={flag.key} className="signal-item">
          <SeverityMark severity={flag.severity} />
          <div className="signal-body">
            <p className="signal-title">{flagTitles[flag.key] ?? humanize(flag.key)}</p>
            <p className="signal-text">{flag.message}</p>
          </div>
        </li>
      ))}
    </ul>
  )
}

function prLabel(pr: Finding['prRefs'][number], repositories: Set<string>) {
  return repositories.size > 1 ? `${pr.repository}#${pr.number}` : `PR #${pr.number}`
}

export function FindingList({
  findings,
  taskTitles = new Map(),
}: {
  findings: Finding[]
  taskTitles?: ReadonlyMap<string, string>
}) {
  const { search } = useLocation()
  if (!findings.length) return <p className="signal-empty">No findings this run.</p>
  return (
    <ul className="signal-list">
      {bySeverity(findings).map((finding) => {
        const repositories = new Set(finding.prRefs.map((pr) => pr.repository))
        const resolved = finding.reviewStatus !== 'open'
        return (
          <li key={finding.findingId} className="signal-item" data-resolved={resolved || undefined}>
            <SeverityMark severity={finding.severity} />
            <div className="signal-body">
              <p className="signal-title">
                {findingTitles[finding.type]}
                {resolved && (
                  <span className="signal-status">
                    {finding.reviewStatus === 'accepted' ? 'Accepted' : 'Dismissed'}
                  </span>
                )}
              </p>
              <p className="signal-text">{nameTasks(finding.summary, finding.taskKeys, taskTitles)}</p>
              {(finding.taskKeys.length > 0 || finding.prRefs.length > 0) && (
                <ul className="signal-refs" aria-label="Cited tasks and pull requests">
                  {finding.taskKeys.map((key) => {
                    const title = taskTitles.get(key)
                    return (
                      <li key={`task:${key}`} className="signal-ref-task">
                        {title ? (
                          <Link to={{ search, hash: taskAnchor(key) }} title={title}>{title}</Link>
                        ) : (
                          <span>SOW task</span>
                        )}
                      </li>
                    )
                  })}
                  {finding.prRefs.map((pr) => (
                    <li
                      key={`pr:${pr.repository}#${pr.number}`}
                      title={`Pull request ${pr.repository}#${pr.number}`}
                    >
                      {prLabel(pr, repositories)}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          </li>
        )
      })}
    </ul>
  )
}
