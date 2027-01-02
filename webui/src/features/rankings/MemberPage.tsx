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
import { explainDataGap, explainMissing, noRepositoryNote } from '../../copy/missingReasons'
import { percent } from '../../format'
import { rankingStatus, wholeScore } from './display'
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
  const noRepository = buckets.some((bucket) =>
    bucket.metrics.some((metric) => metric.missingReason === 'no_project_repositories'),
  )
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
        <div className="member-hero">
          {overall.score !== null ? (
            <div className="member-transition-score member-hero-score">
              <ScoreBar animate value={wholeScore(overall.score)} maximum={100} label="Overall score" />
            </div>
          ) : (
            <p className="member-hero-missing">Overall score unavailable</p>
          )}
          <dl className="member-hero-facts">
            {overall.rankInGroup !== null && overall.rankedInGroup !== null && (
              <div>
                <dt>Rank</dt>
                <dd>
                  {overall.rankInGroup} of {overall.rankedInGroup} in {overall.comparisonGroupLabel}
                </dd>
              </div>
            )}
            <div>
              <dt>Data</dt>
              <dd>{percent.format(overall.coverage)} of the rubric has data</dd>
            </div>
          </dl>
          {ranked && noRepository && <p className="member-hero-note">{noRepositoryNote(member.projectName)}</p>}
          {!ranked && (
            <p className="member-hero-note">
              <span className="ranking-badge" data-status={overall.status}>
                {rankingStatus[overall.status].label}
              </span>{' '}
              <span>{rankingStatus[overall.status].reason}</span>
            </p>
          )}
        </div>
      </Card>
      {projectSwitcher}
      {loading && (
        <div className="member-pending" role="status">
          Leaderboard preview — loading published member evidence…
        </div>
      )}
      {explanation && (
        <Card icon={BookOpen} title="Summary">
          <p className="member-summary">{explanation.summary}</p>
          <p className="member-summary-source">
            {explanation.generated
              ? 'Written by AI from the numbers below. The numbers are the source of truth.'
              : 'Written automatically from the numbers below.'}
          </p>
          {explanation.dataGaps.length > 0 && (
            <>
              <h3>Missing data</h3>
              <ul className="member-gaps">
                {explanation.dataGaps.map((gap) => {
                  const { metric, reason } = explainDataGap(gap)
                  return (
                    <li key={gap}>
                      {metric && <strong>{metric}: </strong>}
                      {reason}
                    </li>
                  )
                })}
              </ul>
            </>
          )}
        </Card>
      )}
      <Card title="Score breakdown" icon={CircleGauge}>
        <div className="member-breakdown">
          {buckets.map((bucket) => (
            <section key={bucket.key} className="member-bucket" aria-label={bucket.label}>
              <header>
                <h3>{bucket.label}</h3>
                <span className="member-bucket-weight">
                  {bucket.weight === 0 ? 'Counts for nobody in this group' : `${percent.format(bucket.weight)} of score`}
                </span>
                {bucket.weight === 0 ? (
                  <span className="member-bucket-missing">No data yet</span>
                ) : bucket.score === null ? (
                  <span className="member-bucket-missing">{bucket.label} score unavailable</span>
                ) : (
                  <ScoreBar label={`${bucket.label} score`} value={wholeScore(bucket.score)} maximum={100} />
                )}
              </header>
              <table className="member-metric-table">
                <caption className="sr-only">{bucket.label} metrics</caption>
                <thead>
                  <tr>
                    <th scope="col">Metric</th>
                    <th scope="col">Value</th>
                    <th scope="col">Percentile</th>
                    <th scope="col">Evidence</th>
                  </tr>
                </thead>
                <tbody>
                  {bucket.metrics.map((metric) => (
                    <tr key={metric.key}>
                      <th scope="row">
                        {metric.label}
                        <small>{percent.format(metric.share)} of this part</small>
                      </th>
                      <td>
                        {metric.rawValue === null || metric.missingReason ? (
                          <span className="member-metric-missing">
                            {metric.missingReason ? explainMissing(metric.missingReason) : 'Unavailable'}
                          </span>
                        ) : (
                          formatMetric(metric.rawValue, metric.unit)
                        )}
                      </td>
                      <td>
                        {metric.percentile === null ? (
                          '—'
                        ) : (
                          <span title={metric.groupSize === null ? undefined : `Compared with ${metric.groupSize} members`}>
                            Percentile {wholeScore(metric.percentile)}
                          </span>
                        )}
                      </td>
                      <td>
                        <EvidenceLink evidence={metric.evidence} season={season} projectPk={member.projectPk} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          ))}
        </div>
      </Card>
      {!loading && history.length > 1 && (
        <Card title="Semester trend" icon={ChartNoAxesCombined} tone="green">
          <Suspense fallback={<div className="chart-placeholder" aria-hidden="true" />}>
            <TrendChart
              title="Score by run"
              maximum={100}
              points={history.map((point) => ({
                id: point.rankingRunId,
                at: point.asOf,
                value: point.overallScore === null ? null : wholeScore(point.overallScore),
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
