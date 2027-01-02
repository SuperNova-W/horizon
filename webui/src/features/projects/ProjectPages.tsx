import { CountUp } from '../../components/ui/CountUp'
import {
  ArrowLeft,
  Activity,
  ChartNoAxesCombined,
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
import { HealthTile } from './HealthTile'
import { hasProgressList } from './progress-list'
import { FindingList, RiskFlagList, SeverityCounts } from './ProjectSignals'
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

function ProjectPublication({
  projectPk,
  selection,
}: {
  projectPk: string
  selection: ReturnType<typeof readSelection>
}) {
  const semesters = usePublishedSemesters()
  // Resolve an omitted season before any project publication read. Keep this one season
  // selection for detail and timeline. Explicit URL seasons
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
  return (
    <>
      <Link className="portal-back text-button" to="/dashboard">
        <ArrowLeft size={15} aria-hidden="true" /> Back to dashboard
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
          {({ meta, data: { summary, detail } }) => {
            const progressList = hasProgressList(detail.health)
            return (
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
              <div className={progressList ? 'published-project-detail' : 'published-project-detail no-rail'}>
                <div className="project-main">
                  {progressList && (
                    <Card title="Project progress" icon={ListTodo} tone="blue">
                      <dl className="project-totals">
                        {Object.entries({
                          Tasks: summary.tasksTotal,
                          Due: summary.tasksDue,
                          Done: summary.tasksDone,
                          Partial: summary.tasksPartial,
                          Unconfirmed: summary.tasksOverdue,
                        }).map(([label, value]) => (
                          <div key={label}>
                            <dt>{label}</dt>
                            <dd><CountUp value={value} /></dd>
                          </div>
                        ))}
                        <div>
                          <dt>Confirmed</dt>
                          <dd>{percent.format(summary.percentComplete)}</dd>
                        </div>
                      </dl>
                    </Card>
                  )}
                  <Card title="Project health" icon={Activity} tone="blue">
                    <HealthTile health={detail.health} />
                  </Card>
                  <Card
                    title="Risk flags"
                    icon={ShieldAlert}
                    tone="amber"
                    className="signal-card"
                    action={<SeverityCounts items={detail.riskFlags} />}
                  >
                    <RiskFlagList flags={detail.riskFlags} />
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
                  {progressList && (
                    <Card
                      title="Findings"
                      description="Suggestions for leads to review"
                      icon={MessageSquareText}
                      tone="amber"
                      className="signal-card"
                      action={<SeverityCounts items={detail.findings} />}
                    >
                      <FindingList
                        findings={detail.findings}
                        taskTitles={
                          new Map(timeline.data?.data.tasks.map((task) => [task.taskKey, task.title]))
                        }
                      />
                    </Card>
                  )}
                </div>
                {progressList && (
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
                )}
              </div>
            </>
            )
          }}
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
