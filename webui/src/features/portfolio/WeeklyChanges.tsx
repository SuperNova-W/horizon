import { ArrowRight, ChevronDown, Info } from 'lucide-react'
import type { ReactNode } from 'react'
import { Link, type To } from 'react-router-dom'
import type {
  PortfolioChangeItem,
  PortfolioProject,
  PortfolioProjectChanges,
} from '../../api/contracts/provisional/portfolio'
import { StatusBadge } from './StatusBadge'

const ACTIVITY_LABELS: Record<string, string> = {
  'activity:prs_merged': 'Merged',
  'activity:prs_opened': 'Opened',
  'activity:median_time_to_first_review_hours': 'First review',
  'activity:median_time_to_merge_hours': 'Time to merge',
}
const DIRECTION_ORDER = { worsened: 0, neutral: 1, improved: 2 }

const percent = (share: number) => `${Math.round(share * 100)}%`
const hours = (value: number) =>
  value < 48 ? `${Math.round(value)}h` : `${Number((value / 24).toFixed(1))}d`
const activityValue = (item: PortfolioChangeItem, value: number | null) =>
  value === null ? '—' : item.key.endsWith('_hours') ? hours(value) : String(Math.round(value))

function shortDate(day: string) {
  return new Date(`${day}T00:00:00Z`).toLocaleDateString('en-US', {
    month: 'short',
    day: 'numeric',
    timeZone: 'UTC',
  })
}

/** Worst news first: a fall in health, then anything else that got worse. */
function urgency({ items }: PortfolioProjectChanges) {
  const health = items.find((item) => item.key === 'health_status' || item.key === 'health_score')
  const worse = items.some((item) => item.notable && item.direction === 'worsened')
  return (health?.notable ? DIRECTION_ORDER[health.direction] : 1) * 2 + (worse ? 0 : 1)
}

function FromTo({ from, to }: { from: ReactNode; to: ReactNode }) {
  return (
    <span className="change-from-to">
      <span className="change-before">{from}</span>
      <ArrowRight size={13} aria-hidden="true" />
      <span className="sr-only">to</span>
      <span>{to}</span>
    </span>
  )
}

function Cell({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="change-cell">
      <span className="change-cell-label">{label}</span>
      {children}
    </div>
  )
}

const unchanged = <span className="change-muted">No change</span>

function HealthCell({
  items,
  project,
}: {
  items: PortfolioChangeItem[]
  project?: PortfolioProject
}) {
  const status = items.find((item) => item.key === 'health_status')
  const score = items.find((item) => item.key === 'health_score')
  const now = project?.status ?? status?.currentStatus
  return (
    <Cell label="Health">
      {status?.previousStatus && now ? (
        <FromTo
          from={<StatusBadge status={status.previousStatus} />}
          to={<StatusBadge status={now} />}
        />
      ) : now ? (
        <StatusBadge status={now} />
      ) : (
        unchanged
      )}
      {score?.previous != null && score.current != null && score.previous !== score.current && (
        <small>
          Score {Math.round(score.previous)} to {Math.round(score.current)}
        </small>
      )}
    </Cell>
  )
}

function DeliveryCell({ items }: { items: PortfolioChangeItem[] }) {
  const share = items.find((item) => item.key === 'sow_completion')
  const confirmed = items.find((item) => item.key === 'tasks_completed')?.current ?? 0
  const reopened = items.find((item) => item.key === 'tasks_reopened')?.current ?? 0
  const other = items.find((item) => item.category === 'delivery' && item.notable)
  let content: ReactNode = (
    <span className="change-muted">{other ? other.message : 'No SOW tracked'}</span>
  )
  if (share?.previous != null && share.current != null) {
    const { previous, current } = share
    const counts = [
      confirmed > 0 && `${confirmed} newly confirmed`,
      reopened > 0 && `${reopened} no longer confirmed`,
    ].filter(Boolean)
    content = (
      <>
        <span className="change-figures">
          {previous === current ? (
            <>
              {percent(current)} {unchanged}
            </>
          ) : (
            <FromTo from={percent(previous)} to={<strong>{percent(current)}</strong>} />
          )}
        </span>
        <span className="change-meter" aria-hidden="true">
          <span style={{ width: percent(Math.min(previous, current)) }} />
          <span
            data-direction={current < previous ? 'worsened' : 'improved'}
            style={{ width: percent(Math.abs(current - previous)) }}
          />
        </span>
        {counts.length > 0 && <small>{counts.join(', ')}</small>}
      </>
    )
  }
  return <Cell label="SOW tasks confirmed">{content}</Cell>
}

function ActivityCell({ items }: { items: PortfolioChangeItem[] }) {
  const moved = items.filter((item) => item.notable && ACTIVITY_LABELS[item.key])
  return (
    <Cell label="Pull requests">
      {moved.length
        ? moved.map((item) => (
            <span key={item.key} className="change-figures">
              <span className="change-muted">{ACTIVITY_LABELS[item.key]}</span>
              <FromTo
                from={activityValue(item, item.previous)}
                to={<strong>{activityValue(item, item.current)}</strong>}
              />
            </span>
          ))
        : unchanged}
    </Cell>
  )
}

function RiskCell({ items }: { items: PortfolioChangeItem[] }) {
  const open = items.find((item) => item.key === 'open_risks')
  return (
    <Cell label="Open risks">
      {open?.previous != null && open.current != null && open.previous !== open.current ? (
        <FromTo from={open.previous} to={<strong>{open.current}</strong>} />
      ) : (
        <span className="change-figures">
          {open?.current ?? ''} {unchanged}
        </span>
      )}
    </Cell>
  )
}

function DetailList({ title, lines }: { title: string; lines: string[] }) {
  if (!lines.length) return null
  return (
    <div>
      <h4>{title}</h4>
      <ul>
        {lines.map((line) => (
          <li key={line}>{line}</li>
        ))}
      </ul>
    </div>
  )
}

function Details({ items }: { items: PortfolioChangeItem[] }) {
  const titles = (key: string) => items.find((item) => item.key === key)?.titles ?? []
  const messages = (category: string) =>
    items
      .filter((item) => item.category === category && item.key !== 'open_risks')
      .map((item) => item.message)
  return (
    <div className="change-details">
      <DetailList title="Newly confirmed tasks" lines={titles('tasks_completed')} />
      <DetailList title="No longer confirmed" lines={titles('tasks_reopened')} />
      <DetailList
        title="Planned date passed, not confirmed"
        lines={titles('tasks_newly_overdue')}
      />
      <DetailList title="Risks" lines={messages('risk')} />
      <DetailList title="Pull requests" lines={messages('activity')} />
    </div>
  )
}

export function WeeklyChanges({
  changes,
  projects,
  linkTo,
}: {
  changes: PortfolioProjectChanges[]
  projects: PortfolioProject[]
  linkTo: (project: PortfolioProject) => To
}) {
  const changed = changes
    .filter((project) => project.items.some((item) => item.notable))
    .sort((a, b) => urgency(a) - urgency(b) || a.project.localeCompare(b.project))
  const quiet = changes.filter((project) => !changed.includes(project))
  const baseline = changes.find((project) => project.baselineWeek)?.baselineWeek
  const rescored = changes.some((project) =>
    project.items.some((item) => item.key === 'health_rubric_changed'),
  )
  // Risks are not compared after the semester, so the column only appears when there is something in it.
  const risks = changes.some((project) => project.items.some((item) => item.key === 'open_risks'))
  return (
    <div className="change-table" data-risks={risks}>
      {rescored && (
        <p className="change-note">
          <Info size={15} aria-hidden="true" />
          <span>
            Scoring changed since{' '}
            {baseline ? `the week of ${shortDate(baseline)}` : 'the last snapshot'}. Some of these
            moves come from the new scoring, not from new work.
          </span>
        </p>
      )}
      {changed.length > 0 && (
        <div className="change-row change-header" aria-hidden="true">
          <span>Project</span>
          <span>Health</span>
          <span>SOW tasks confirmed</span>
          <span>Pull requests</span>
          {risks && <span>Open risks</span>}
          <span />
        </div>
      )}
      <ul className="change-list">
        {changed.map(({ projectId, project: name, items }) => {
          const project = projects.find((candidate) => candidate.id === projectId)
          return (
            <li key={projectId}>
              <details>
                <summary className="change-row">
                  <strong className="change-project">{name}</strong>
                  <HealthCell items={items} project={project} />
                  <DeliveryCell items={items} />
                  <ActivityCell items={items} />
                  {risks && <RiskCell items={items} />}
                  <ChevronDown className="change-chevron" size={16} aria-hidden="true" />
                </summary>
                <Details items={items} />
                {project && (
                  <Link className="change-link" to={linkTo(project)}>
                    Open {name}
                  </Link>
                )}
              </details>
            </li>
          )
        })}
      </ul>
      {quiet.length > 0 && (
        <p className="change-quiet">
          <strong>No notable change:</strong> {quiet.map((project) => project.project).join(', ')}
        </p>
      )}
    </div>
  )
}
