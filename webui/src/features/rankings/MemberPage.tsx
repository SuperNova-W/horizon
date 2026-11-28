import { useQueryClient } from '@tanstack/react-query'
import { memberPreviewKey, type MemberPreview } from '../../api/member-preview'
import { useHorizonReadClient } from '../../api/context'
import { Award, ArrowLeft, BookOpen, ChartNoAxesCombined, CircleGauge } from 'lucide-react'
import { Link, useParams, useSearchParams } from 'react-router-dom'
import {
  type MemberDocument,
  type MemberEvidence,
} from '../../api/contracts/member'
import { externalHttpUrl, taskAnchor } from '../../api/links'
import { usePublishedMember } from '../../api/contracts/provisional/hooks'
import { Card } from '../../components/ui/Card'
import { QueryState } from '../../components/ui/QueryState'
import { ScoreBar } from '../../components/ui/ScoreBar'
import { lazy, Suspense, type ReactNode } from 'react'
import { explainMissing } from '../../copy/missingReasons'
import { percent } from '../../format'
import { rankingStatus } from './display'
import { formatMetric } from './formatMetric'
import './rankings.css'

const TrendChart = lazy(() =>
  import('../../components/ui/TrendChart').then((module) => ({ default: module.TrendChart })),
)

function EvidenceLink({
  evidence,
  season,
  projectPk,
}: {
  evidence: MemberEvidence
  season: string
  projectPk: string
}) {
  const refs = Array.isArray(evidence.pr_refs) ? evidence.pr_refs : []
  const rawNumbers = [
    ...(Array.isArray(evidence.pr_numbers) ? evidence.pr_numbers : []),
    ...(Array.isArray(evidence.matched_pr_numbers) ? evidence.matched_pr_numbers : []),
  ]
  const numbers = new Set(rawNumbers.filter((value): value is number => typeof value === 'number' && Number.isInteger(value) && value > 0))
  const references: Array<{ key: string; number: number; label: string; href: string | null }> = []
  for (const item of refs) {
    if (!item || typeof item !== 'object' || Array.isArray(item)) continue
    const ref = item as Record<string, unknown>
    const { organization, repository, number, url } = ref
    if (typeof organization !== 'string' || typeof repository !== 'string' ||
        !/^[A-Za-z0-9_.-]{1,100}$/.test(organization) || !/^[A-Za-z0-9_.-]{1,100}$/.test(repository) ||
        typeof number !== 'number' || !Number.isInteger(number) || number < 1 || typeof url !== 'string') continue
    numbers.add(number)
    const safe = externalHttpUrl(url)
    let href: string | null = null
    if (safe) {
    try {
      const parsed = new URL(safe)
      if (!parsed.search && !parsed.hash && parsed.pathname === `/${organization}/${repository}/pulls/${number}`) href = safe
    } catch { /* malformed URLs remain plain published references */ }
    }
    const key = `${organization}/${repository}#${number}`
    if (!references.some((reference) => reference.key === key))
      references.push({ key, number, label: `${repository} #${number}`, href })
  }
  const tasks = Array.isArray(evidence.task_keys)
    ? evidence.task_keys.filter((value): value is string => typeof value === 'string' && /^[A-Za-z0-9_.:/-]{1,180}$/.test(value))
    : []
  if (!numbers.size && !tasks.length) return null
  return <ul className="member-evidence" aria-label="Published evidence">
    {[...numbers].filter((number) => !references.some((reference) => reference.number === number)).sort((a, b) => a - b).map((number) =>
      <li key={`pr-${number}`}>PR #{number}</li>)}
    {references.map(({ key, label, href }) =>
      <li key={`pr-ref-${key}`}>{href ? <a href={href} target="_blank" rel="noreferrer">{label}</a> : label}</li>)}
    {tasks.map((taskKey) => <li key={`task-${taskKey}`}>
      <Link to={{ pathname: `/projects/${encodeURIComponent(projectPk)}`, search: new URLSearchParams({ season }).toString(), hash: taskAnchor(taskKey) }}>
        {taskKey} <span className="member-evidence-context">(current project timeline)</span>
      </Link>
    </li>)}
  </ul>
}

function MemberProfile({
  document,
  season,
  loading = false,
  projectSwitcher,
}: {
  document: MemberDocument
  season: string
  loading?: boolean
  projectSwitcher?: ReactNode
}) {
  const { member, overall, explanation, buckets, history } = document
  const engineer = member.role === 'engineer'
  const ranked = overall.status === 'ranked'
  return (
    <div className="member-profile">
      <div className="page-intro">
        <div>
          <h1 className="member-transition-name">{member.name}</h1>
          <p>
            {member.roleTitle ?? (engineer ? 'Engineer' : 'Tech lead')} · {member.projectName}
          </p>
        </div>
      </div>
      <Card title="Overall ranking" icon={Award} tone="amber" className="member-overall">
        {overall.score !== null && (
          <div className="member-transition-score">
            <ScoreBar animate value={overall.score} maximum={100} label="Overall score" />
          </div>
        )}
        {overall.rankInGroup !== null && overall.rankedInGroup !== null && (
          <p>
            {overall.rankInGroup} of {overall.rankedInGroup} in {overall.comparisonGroupLabel}
          </p>
        )}
        {overall.score === null && <p>Overall score unavailable</p>}
        <p>Coverage {percent.format(overall.coverage)}</p>
        <span
          className="ranking-badge"
          data-status={overall.status}
          title={rankingStatus[overall.status].reason}
        >
          {rankingStatus[overall.status].label}
        </span>
          {!ranked && <p>{rankingStatus[overall.status].reason}</p>}
      </Card>
      {projectSwitcher}
      {loading && (
        <div className="member-pending" role="status">
          Leaderboard preview — loading published member evidence…
        </div>
      )}
      {explanation && (
        <Card
          icon={BookOpen}
          title={
            explanation.generated
              ? 'Generated explanation of the numbers below'
              : 'Summary (automatic)'
          }
        >
          <p>{explanation.summary}</p>
          {explanation.dataGaps.length > 0 && (
            <>
              <h3>Data gaps</h3>
              <ul>
                {explanation.dataGaps.map((gap) => (
                  <li key={gap}>{explainMissing(gap)}</li>
                ))}
              </ul>
            </>
          )}
        </Card>
      )}
      {buckets.map((bucket) => (
        <Card key={bucket.key} title={bucket.label} icon={CircleGauge}>
          <div className="ranking-publication">
            <span>Weight {percent.format(bucket.weight)}</span>
            {bucket.score === null ? <span>{bucket.label} score unavailable</span> :
              <ScoreBar label={`${bucket.label} score`} value={bucket.score} maximum={100} />}
            <span>Coverage {percent.format(bucket.metricCoverage)}</span>
          </div>
          {bucket.note && <p>{bucket.note}</p>}
          <dl className="member-metrics">
            {bucket.metrics.map((metric) => (
              <div key={metric.key}>
                <dt>{metric.label}</dt>
                <dd>
                  {metric.rawValue === null
                    ? 'Unavailable'
                    : formatMetric(metric.rawValue, metric.unit)}
                </dd>
                {metric.percentile !== null && <dd>Percentile {metric.percentile}</dd>}
                {metric.missingReason && <dd>{explainMissing(metric.missingReason)}</dd>}
                <dd>{metric.groupSize === null ? 'Comparison group unavailable' : `Comparison group size ${metric.groupSize}`}</dd>
                <dd>Metric share {percent.format(metric.share)}</dd>
                <dd><EvidenceLink evidence={metric.evidence} season={season} projectPk={member.projectPk} /></dd>
              </div>
            ))}
          </dl>
        </Card>
      ))}
      {!loading && (
        <Card title="Semester trend" icon={ChartNoAxesCombined} tone="green">
          <Suspense fallback={<div className="chart-placeholder" aria-hidden="true" />}>
            <TrendChart
              title="Score by run"
              maximum={100}
              points={history.map((point) => ({
                id: point.rankingRunId,
                at: point.asOf,
                value: point.overallScore,
              }))}
            />
            <TrendChart
              title="Rank by run"
              rank
              points={history.map((point) => ({
                id: point.rankingRunId,
                at: point.asOf,
                value: point.rankInGroup,
              }))}
            />
          </Suspense>
        </Card>
      )}
      <button type="button" className="button button-secondary" disabled>
        Flag for calibration
      </button>
    </div>
  )
}

export function MemberPage() {
  const queries = useQueryClient()
  const client = useHorizonReadClient()
  const { userPk = '' } = useParams()
  const [search, setSearch] = useSearchParams()
  const season = search.get('season') ?? ''
  const run = search.get('run') ?? 'current'
  const projectPk = search.get('projectPk')
  const details = usePublishedMember(userPk, { season, run })
  const publishedRun = details.data?.meta.runId ?? run
  const preview =
    details.available && details.isPending && !details.error && projectPk
      ? queries.getQueryData<MemberPreview>(
          memberPreviewKey(client.scope, userPk, projectPk, season, run),
        )
      : undefined
  const seeded = preview && preview.projectPk === projectPk ? preview : undefined
  const fallbackBack = `/rankings?${new URLSearchParams({ ...(season ? { season } : {}), run: publishedRun })}`
  const requestedBack = search.get('back')
  const rawBack = requestedBack === '/rankings' || requestedBack?.startsWith('/rankings?')
    ? requestedBack
    : fallbackBack
  const backParams = new URLSearchParams(rawBack?.split('?')[1] ?? '')
  if (season) backParams.set('season', season)
  backParams.set('run', publishedRun)
  const backTo = `/rankings?${backParams}`
  return (
    <>
      <Link className="portal-back text-button" to={backTo}>
        <ArrowLeft size={15} aria-hidden="true" /> Back to rankings
      </Link>
      {season ? (
        <>
        {seeded && details.isPending && (
          <Card title="Leaderboard preview">
            <p>This is a partial leaderboard row, not published member evidence or history.</p>
            <p>{seeded.name} · {seeded.projectName} · {rankingStatus[seeded.status].label}</p>
            <p>Overall score {seeded.overallScore ?? 'Unavailable'} · Coverage {percent.format(seeded.coverage)}</p>
          </Card>
        )}
        <QueryState
          available={details.available}
          data={details.data}
          error={details.error}
          pending={details.isPending}
          onRefresh={() => void details.refetch()}
          isEmpty={(response) => response.data.length === 0}
        >
          {(response) => {
            const documents = response.data
            const selected = projectPk
              ? documents.find((doc) => doc.member.projectPk === projectPk)
              : documents[0]
            if (!selected) return <p role="alert">That project is not available for this published member snapshot.</p>
            return (
              <MemberProfile
                document={selected}
                loading={false}
                season={season}
                projectSwitcher={
                  documents.length > 1 && (
                    <label className="select-label member-project">
                      Project
                      <select
                        value={selected.member.projectPk}
                        onChange={(event) => setSearch((current) => {
                          const next = new URLSearchParams(current)
                          next.set('season', season)
                          next.set('run', publishedRun)
                          next.set('projectPk', event.target.value)
                          return next
                        })}
                      >
                        {documents.map(({ member }) => (
                          <option key={member.projectPk} value={member.projectPk}>
                            {member.projectName}
                          </option>
                        ))}
                      </select>
                    </label>
                  )
                }
              />
            )
          }}
        </QueryState>
        </>
      ) : (
        <p>Select a semester on the rankings page to open a member’s results.</p>
      )}
    </>
  )
}
