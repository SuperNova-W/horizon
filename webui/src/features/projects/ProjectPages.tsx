import { CountUp } from '../../components/ui/CountUp'
import {
  ArrowLeft,
  Activity,
  ChartNoAxesCombined,
  History,
  ListTodo,
  MessageSquareText,
  ShieldAlert,
  UsersRound,
} from 'lucide-react'
import { Link, useParams, useSearchParams } from 'react-router-dom'
import { projectOperations } from '../../api/contracts/projects'
import { usePublicProjectQuery } from '../../api/use-public-project-query'
import { Card } from '../../components/ui/Card'
import { lazy, Suspense } from 'react'
import { Freshness } from './ProjectPublication'
import { readSelection } from './project-selection'
import { usePublishedSemesters } from '../../api/contracts/provisional/hooks'
const TrendChart = lazy(() =>
  import('../../components/ui/TrendChart').then((module) => ({ default: module.TrendChart })),
)
import { QueryState } from '../../components/ui/QueryState'
import { EmptyState, ErrorState, LoadingState } from '../../components/ui/States'
import { ReadApiError } from '../../api/client'
import { percent, shortDate } from '../../format'
import { SowTimeline } from './SowTimeline'
import './projects.css'

const metricLabels = {
  prs_merged: 'PRs merged per week',
  median_time_to_first_review_hours: 'Median time to first review',
  median_open_pr_age_days: 'Median open PR age',
} as const

const ownershipLabels = {
  busFactor50: 'Bus factor (50% of ownership)',
  topOwnerShare: 'Top owner share',
  activeContributors: 'Active contributors',
  teamSizeEngineering: 'Engineering team size',
  unresolvedIdentityShare: 'Unresolved identity share',
} as const

const healthLabels: Record<string, string> = {
  delivery: 'Delivery', flow: 'Flow', quality: 'Quality', ownership: 'Ownership', risk: 'Risk',
}
const healthBandLabels: Record<string, string> = {
  on_track: 'On track', at_risk: 'At risk', off_track: 'Off track',
}
const healthStatusLabel = (status: string) =>
  status === 'insufficient_data' ? 'Insufficient data' : healthBandLabels[status] ?? status
const healthNumber = (value: number) =>
  new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 }).format(value)

function ProjectPublication({
  projectPk,
  selection,
}: {
  projectPk: string
  selection: ReturnType<typeof readSelection>
}) {
  const [search, setSearch] = useSearchParams()
  const semesters = usePublishedSemesters()
  // Resolve an omitted season before any project publication read. Keep this one season
  // selection for detail, timeline, history and the list backlink. Explicit URL seasons
  // remain available immediately while the semester registry is loading.
  const resolvedSeason = selection.season ?? semesters.data?.[0]?.season
  const requestSelection = { ...selection, ...(resolvedSeason ? { season: resolvedSeason } : {}) }
  const canLoadProject = Boolean(resolvedSeason)
  const project = usePublicProjectQuery(
    projectOperations.detail(projectPk, requestSelection),
    canLoadProject,
  )
  // Resolve current once through the detail endpoint before loading the matching timeline.
  const timeline = usePublicProjectQuery(
    projectOperations.timeline(projectPk, {
      ...requestSelection,
      run: project.data?.meta.runId ?? selection.run,
    }),
    Boolean(project.data),
  )
  const historyOffset = Math.max(0, Number.parseInt(search.get('historyOffset') ?? '0', 10) || 0)
  const backSearch = new URLSearchParams(search)
  if (resolvedSeason) backSearch.set('season', resolvedSeason)
  if (project.data) backSearch.set('run', project.data.meta.runId)
  backSearch.delete('historyOffset')
  const history = usePublicProjectQuery(
    projectOperations.history(projectPk, requestSelection.season, 50, historyOffset),
    Boolean(project.data),
  )

  const changeHistoryPage = (offset: number) => {
    const next = new URLSearchParams(search)
    if (offset) next.set('historyOffset', String(offset))
    else next.delete('historyOffset')
    setSearch(next)
  }

  return (
    <>
      <Link
        className="portal-back text-button"
        to={{ pathname: '/projects', search: backSearch.toString() }}
      >
        <ArrowLeft size={15} aria-hidden="true" /> Back to projects
      </Link>
      {!canLoadProject ? (
        !semesters.available ? (
          <EmptyState
            title="Data connection pending"
            description="This view will be available once Horizon's read API is connected."
          />
        ) : semesters.isPending ? (
          <LoadingState label="Loading semesters" />
        ) : semesters.error ? (
          <ErrorState
            description={semesters.error.message}
            onRetry={() => void semesters.refetch()}
          />
        ) : (
          <EmptyState
            title="No published semesters"
            description="No semester is available for project publications yet."
          />
        )
      ) : project.error instanceof ReadApiError && project.error.status === 404 ? (
        <EmptyState
          title="Project unavailable"
          description="No project was published for this selection."
        />
      ) : (
        <QueryState
          available
          data={project.data}
          pending={project.isPending}
          error={project.error}
          onRefresh={() => void project.refetch()}
          isEmpty={() => false}
        >
          {({ meta, data: { summary, detail } }) => (
            <>
              <header className="page-intro">
                <div>
                  <h1>{summary.friendlyName}</h1>
                  <Freshness meta={meta} />
                  <p>
                    {shortDate.format(new Date(summary.windowStart))} –{' '}
                    {shortDate.format(new Date(summary.windowEnd))}
                  </p>
                </div>
              </header>
              <div className="published-project-detail">
                <div className="project-main">
                  <Card title="Project progress" icon={ListTodo} tone="blue">
                    <dl className="project-totals">
                      {Object.entries({
                        Tasks: summary.tasksTotal,
                        Due: summary.tasksDue,
                        Done: summary.tasksDone,
                        Partial: summary.tasksPartial,
                        Overdue: summary.tasksOverdue,
                      }).map(([label, value]) => (
                        <div key={label}>
                          <dt>{label}</dt>
                          <dd><CountUp value={value} /></dd>
                        </div>
                      ))}
                      <div>
                        <dt>Complete</dt>
                        <dd>{percent.format(summary.percentComplete)}</dd>
                      </div>
                    </dl>
                  </Card>
                  <Card title="Project health" icon={Activity} tone="blue">
                    <p>
                      {detail.health.score === null
                        ? healthStatusLabel(detail.health.status)
                        : <><strong>{healthNumber(detail.health.score)}</strong> / 100 · {healthStatusLabel(detail.health.status)}</>}
                      {' · '}{percent.format(detail.health.coverage)} coverage
                      {' · week of '}{shortDate.format(new Date(detail.health.reportingWeek))}
                    </p>
                    <ul className="project-health-dimensions">
                      {detail.health.dimensions.map((dimension) => {
                        const bands = dimension.measures
                          .map((measure) => measure.band)
                          .filter((band): band is 'on_track' | 'at_risk' | 'off_track' => band !== null)
                        const worstBand = bands.includes('off_track') ? 'off_track'
                          : bands.includes('at_risk') ? 'at_risk'
                            : bands.length ? 'on_track' : null
                        return (
                          <li key={dimension.key}>
                            <strong>{healthLabels[dimension.key] ?? dimension.key}</strong>
                            {' · '}{dimension.score === null ? 'Insufficient data' : `${healthNumber(dimension.score)} / 100`}
                            {worstBand && <> · {healthBandLabels[worstBand]}</>}
                            {dimension.missingReason && <p>{dimension.missingReason}</p>}
                            <ul>
                              {dimension.measures.map((measure) => (
                                <li key={measure.key}>
                                  {measure.key.replaceAll('_', ' ')}: {' '}
                                  {measure.value === null ? 'Unavailable' : healthNumber(measure.value)}
                                  {measure.band && ` · ${healthBandLabels[measure.band]}`}
                                  {measure.direction === 'context' && ' · context'}
                                  {measure.direction === 'unavailable' && ' · unavailable'}
                                  {measure.skippedReason && ` · ${measure.skippedReason}`}
                                </li>
                              ))}
                            </ul>
                          </li>
                        )
                      })}
                    </ul>
                  </Card>
                  <Card title="Risk flags" icon={ShieldAlert} tone="amber">
                    {detail.riskFlags.length ? (
                      <ul>
                        {detail.riskFlags.map((risk) => (
                          <li key={risk.key}>
                            <strong>{risk.severity}</strong> · {risk.message}
                          </li>
                        ))}
                      </ul>
                    ) : (
                      <p>No published risk flags.</p>
                    )}
                  </Card>
                  <Card title="Weekly engineering activity" icon={ChartNoAxesCombined} tone="blue">
                    {Object.entries(metricLabels).map(([key, fallbackLabel]) => {
                      const points = detail.metrics.series[key]
                      if (!points) return <p key={key}>{fallbackLabel} is unavailable.</p>
                      const metricKey = key as keyof typeof metricLabels
                      return (
                        <Suspense
                          key={key}
                          fallback={<div className="chart-placeholder" aria-hidden="true" />}
                        >
                          <TrendChart
                            title={detail.metrics.labels[key] ?? fallbackLabel}
                            unit={detail.metrics.units[key] ? ` ${detail.metrics.units[key]}` : ''}
                            bars={metricKey === 'prs_merged'}
                            points={detail.metrics.weeks.map((week, index) => ({
                              id: `${key}:${week}`,
                              at: week,
                              value: points[index] ?? null,
                            }))}
                          />
                        </Suspense>
                      )
                    })}
                  </Card>
                  <Card title="Ownership" icon={UsersRound} tone="green">
                    <dl className="project-totals">
                      {Object.entries(ownershipLabels).map(([key, label]) => {
                        const value = detail.ownership[key as keyof typeof detail.ownership]
                        const display = value === null
                          ? '—'
                          : key === 'topOwnerShare' || key === 'unresolvedIdentityShare'
                            ? percent.format(value)
                            : String(value)
                        return (
                          <div key={key}>
                            <dt>{label}</dt>
                            <dd>{display}</dd>
                          </div>
                        )
                      })}
                    </dl>
                  </Card>
                  <Card title="Findings" icon={MessageSquareText} tone="amber">
                    {detail.findings.length ? (
                      <ul>
                        {detail.findings.map((finding) => (
                          <li key={finding.findingId}>
                            <strong>{finding.severity} · {finding.reviewStatus}</strong>
                            <p>{finding.summary}</p>
                            {finding.taskKeys.length > 0 && (
                              <p>Tasks: {finding.taskKeys.join(', ')}</p>
                            )}
                            {finding.prRefs.length > 0 && (
                              <p>
                                Pull requests: {finding.prRefs
                                  .map((pr) => `${pr.repository}#${pr.number}`)
                                  .join(', ')}
                              </p>
                            )}
                          </li>
                        ))}
                      </ul>
                    ) : (
                      <p>No published findings.</p>
                    )}
                  </Card>
                  <Card title="Publication history" icon={History} tone="green">
                    <QueryState
                      available
                      data={history.data}
                      pending={history.isPending}
                      error={history.error}
                      onRefresh={() => void history.refetch()}
                      isEmpty={(page) => page.data.length === 0}
                    >
                      {(page) => (
                        <>
                          <Suspense
                            fallback={<div className="chart-placeholder" aria-hidden="true" />}
                          >
                            <TrendChart
                              title="SOW completion by run"
                              maximum={100}
                              unit="%"
                              points={page.data.map((point) => ({
                                id: point.runId,
                                at: point.asOf,
                                value: point.percentComplete * 100,
                              }))}
                            />
                          </Suspense>
                          {page.page.total > page.page.limit && (
                            <nav aria-label="Project history pages">
                              <p>
                                Showing {page.page.offset + 1}–{Math.min(page.page.offset + page.data.length, page.page.total)} of {page.page.total} published runs
                              </p>
                              <button
                                className="button button-secondary"
                                type="button"
                                disabled={page.page.offset === 0}
                                onClick={() => changeHistoryPage(Math.max(0, page.page.offset - page.page.limit))}
                              >
                                Earlier runs
                              </button>
                              <button
                                className="button button-secondary"
                                type="button"
                                disabled={page.page.offset + page.data.length >= page.page.total}
                                onClick={() => changeHistoryPage(page.page.offset + page.page.limit)}
                              >
                                Later runs
                              </button>
                            </nav>
                          )}
                        </>
                      )}
                    </QueryState>
                  </Card>
                </div>
                <aside className="project-rail" aria-label="SOW timeline">
                  <QueryState
                    available
                    data={timeline.data}
                    pending={timeline.isPending}
                    error={timeline.error}
                    onRefresh={() => void timeline.refetch()}
                    isEmpty={() => false}
                  >
                    {({ data }) => <SowTimeline document={data} projectPk={projectPk} />}
                  </QueryState>
                </aside>
              </div>
            </>
          )}
        </QueryState>
      )}
    </>
  )
}

export function ProjectPage() {
  const { projectPk = '' } = useParams()
  const [search] = useSearchParams()
  return <ProjectPublication projectPk={projectPk} selection={readSelection(search)} />
}
