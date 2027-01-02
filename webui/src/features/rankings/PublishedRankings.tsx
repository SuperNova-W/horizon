import { flushSync } from 'react-dom'
import { ListOrdered } from 'lucide-react'
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, type PointerEvent } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { useQueryClient } from '@tanstack/react-query'
import { useHorizonReadClient } from '../../api/context'
import { memberPreviewKey } from '../../api/member-preview'
import { usePrefetchThrottle } from '../../api/prefetch'
import {
  usePublishedProjectChoices,
  usePublishedRankingRuns,
  usePublishedRankings,
  usePublishedSemesters,
} from '../../api/contracts/provisional/hooks'
import type { DraftT62Ranking } from '../../api/contracts/provisional/t62'
import { rankingPublication } from '../../api/contracts/provisional/t62'
import { loadMember, loadedMember } from '../../app/route-loaders'
import { Card } from '../../components/ui/Card'
import { DataTable, type TableColumn } from '../../components/ui/DataTable'
import { ErrorState, EmptyState, LoadingState } from '../../components/ui/States'
import { QueryState } from '../../components/ui/QueryState'
import { Pagination } from '../../components/ui/Pagination'
import { motionAllowed, moveFrom } from '../../components/ui/motion'
import { ScoreBar } from '../../components/ui/ScoreBar'
import { groupWeights, rankingRubric } from '../../rubric'
import { noRepositoryNote } from '../../copy/missingReasons'
import { percent } from '../../format'
import {
  bucketShortLabels,
  clubDate,
  clubDateTime,
  unrankedStatus,
  runLabels,
  scoreTone,
  wholeScore,
} from './display'
import './rankings.css'

const PAGE_SIZE = 50
const EMPTY_SEMESTERS: never[] = []

function groupedRows(rows: DraftT62Ranking[], engineers: boolean) {
  const groups = new Map<string, { label: string; rows: DraftT62Ranking[] }>()
  for (const row of rows) {
    const key = engineers ? row.comparisonGroup : ''
    const label = engineers
      ? row.comparisonGroupLabel ?? row.projectName
      : 'Tech leads'
    if (!groups.has(key)) groups.set(key, { label, rows: [] })
    groups.get(key)?.rows.push(row)
  }
  for (const group of groups.values()) {
    group.rows.sort((a, b) => {
      if (a.status === 'ranked' && b.status !== 'ranked') return -1
      if (a.status !== 'ranked' && b.status === 'ranked') return 1
      if (a.status === 'ranked' && b.status === 'ranked')
        return (a.rankInGroup ?? Number.MAX_SAFE_INTEGER) - (b.rankInGroup ?? Number.MAX_SAFE_INTEGER)
      return a.name.localeCompare(b.name)
    })
  }
  return groups
}

const hasNoRepository = (row: DraftT62Ranking) => row.statusReason === 'no_project_repositories'

function memberUrl(row: DraftT62Ranking, season: string, runId: string, returnTo: string) {
  return {
    pathname: `/rankings/members/${encodeURIComponent(row.userPk)}`,
    search: new URLSearchParams({ season, run: runId, projectPk: row.projectPk, back: returnTo }).toString(),
  }
}

function rankingsBackUrl(params: URLSearchParams, runId: string) {
  const canonical = new URLSearchParams(params)
  if (runId) canonical.set('run', runId)
  return `/rankings${canonical.size ? `?${canonical}` : ''}`
}

function bucketKeys(rows: readonly DraftT62Ranking[]) {
  const role = rows[0]?.role ?? 'engineer'
  const rubricKeys = Object.keys(rankingRubric[role])
  const unknownKeys = new Set(
    rows.flatMap((row) => Object.keys(row.bucketScores)).filter((key) => !(key in rankingRubric[role])),
  )
  return [...rubricKeys, ...[...unknownKeys].sort((a, b) => a.localeCompare(b))]
}

function selectTransition(row: HTMLElement | null) {
  row
    ?.querySelector<HTMLElement>('[data-transition-name]')
    ?.style.setProperty('view-transition-name', 'member-name')
  row
    ?.querySelector<HTMLElement>('[data-transition-score]')
    ?.style.setProperty('view-transition-name', 'member-score')
}

function columns(
  season: string,
  runId: string,
  returnTo: string,
  rowSet: readonly DraftT62Ranking[],
  prefetch: (row: DraftT62Ranking, run: string, event?: PointerEvent) => void,
  open: (row: DraftT62Ranking, run: string, element: HTMLElement | null) => void,
): TableColumn<DraftT62Ranking>[] {
  // Engineers are grouped by project, so project and role would repeat on every row.
  const mixedProjects = new Set(rowSet.map((row) => row.projectPk)).size > 1
  const weights = groupWeights(rowSet)
  const anyRanked = rowSet.some((row) => row.status === 'ranked')
  return [
    {
      id: 'rank',
      heading: 'Rank',
      render: (row) => (row.status === 'ranked' ? (row.rankInGroup ?? '—') : '—'),
    },
    {
      id: 'name',
      heading: 'Member',
      render: (row) => (
        <span className="ranking-member">
          <Link
            to={memberUrl(row, season, runId, returnTo)}
            onClick={(event) => {
              if (
                event.button !== 0 ||
                event.metaKey ||
                event.ctrlKey ||
                event.shiftKey ||
                event.altKey
              )
                return
              event.preventDefault()
              open(row, runId, event.currentTarget.closest('tr'))
            }}
            onPointerEnter={(event) => prefetch(row, runId, event)}
            onPointerDown={(event) => prefetch(row, runId, event)}
            onFocus={() => prefetch(row, runId)}
            data-transition-name
          >
            {row.name}
          </Link>
          {mixedProjects && (
            <small>
              {row.projectName}
              {hasNoRepository(row) && ' · No Gitea repository linked'}
            </small>
          )}
        </span>
      ),
    },
    {
      id: 'score',
      heading: 'Score',
      render: (row) => (
        <span className="ranking-score">
          {row.status === 'ranked' && row.overallScore !== null ? (
            <span data-transition-score>
              <ScoreBar
                value={wholeScore(row.overallScore)}
                maximum={100}
                label={`${row.name} overall score`}
              />
            </span>
          ) : (
            <span
              className="ranking-badge"
              data-status={row.status}
              title={unrankedStatus(row).reason}
            >
              {unrankedStatus(row).label}
            </span>
          )}
          <small title="Share of the rubric that has data for this member">
            {percent.format(row.coverage)} data
          </small>
        </span>
      ),
    },
    ...bucketKeys(rowSet).map((key): TableColumn<DraftT62Ranking> => {
      const role = rowSet[0]?.role ?? 'engineer'
      const rubric = rankingRubric[role][key]
      const label = rubric?.label ?? key.replaceAll('_', ' ')
      const noTeamData = anyRanked && rubric !== undefined && weights[key] === undefined
      return {
        id: `bucket-${key}`,
        heading: bucketShortLabels[key] ?? label,
        align: 'right',
        render: (row) => {
          const score = row.bucketScores[key] ?? null
          const wording = noTeamData
            ? `${label}: Counts for nobody in this group`
            : `${label}: ${score === null ? 'No data' : wholeScore(score)}${weights[key] ? ` · Weight ${weights[key]}%` : ''}`
          if (row.status !== 'ranked' || score === null)
            return (
              <span className="bucket-score" data-empty title={wording} aria-label={wording}>
                —
              </span>
            )
          return (
            <span className="bucket-score" data-tone={scoreTone(score)} title={wording} aria-label={wording}>
              {wholeScore(score)}
            </span>
          )
        },
      }
    }),
  ]
}

function bucketLegend(rows: readonly DraftT62Ranking[]) {
  const role = rows[0]?.role ?? 'engineer'
  return bucketKeys(rows)
    .map((key) => {
      const rubric = rankingRubric[role][key]
      return rubric ? `${bucketShortLabels[key] ?? rubric.label} = ${rubric.label} (${rubric.weight}%)` : null
    })
    .filter(Boolean)
    .join(' · ')
}

export function PublishedRankings() {
  const navigate = useNavigate()
  const throttle = usePrefetchThrottle()
  const queries = useQueryClient()
  const client = useHorizonReadClient()
  const tables = useRef<HTMLDivElement>(null)
  const previous = useRef(new Map<string, DOMRect>())
  const [search, setSearch] = useSearchParams()
  const semesters = usePublishedSemesters()
  const availableSeasons = semesters.data ?? EMPTY_SEMESTERS
  const urlSeason = search.get('season') ?? ''
  const season = availableSeasons.some((item) => item.season === urlSeason)
    ? urlSeason
    : (availableSeasons[0]?.season ?? '')
  const role = search.get('role') === 'tech_lead' ? 'tech_lead' : 'engineer'
  const projectPk = role === 'engineer' ? (search.get('projectPk') ?? '') : ''
  const run = search.get('run') ?? 'current'
  const offset = Math.max(0, Number.parseInt(search.get('offset') ?? '0', 10) || 0)
  const update = useCallback((changes: Record<string, string | null>, resetOffset = true) => {
    const next = new URLSearchParams(search)
    for (const [key, value] of Object.entries(changes)) {
      if (value) next.set(key, value)
      else next.delete(key)
    }
    if (resetOffset) next.delete('offset')
    previous.current.clear()
    const currentRows = tables.current?.querySelectorAll<HTMLElement>('[data-row-key]')
    if (motionAllowed() && currentRows && currentRows.length <= PAGE_SIZE) {
      for (const row of currentRows)
        previous.current.set(row.dataset.rowKey ?? '', row.getBoundingClientRect())
    }
    setSearch(next)
  }, [search, setSearch])

  const runs = usePublishedRankingRuns(season)
  const runOptions = runs.data ?? []
  const finalRun = runOptions.find((entry) => entry.isFinal)
  const labels = runLabels(runOptions)
  const selectedRun =
    run === 'current'
      ? runOptions.find((entry) => entry.isCurrent)
      : run === 'final'
        ? finalRun
        : runOptions.find((entry) => entry.runId === run)
  const resolvedRunId = selectedRun?.runId ?? ''
  const projectChoices = usePublishedProjectChoices(season, resolvedRunId, role === 'engineer')
  const rankings = usePublishedRankings({
    season,
    runId: resolvedRunId,
    runAlias: run,
    role,
    projectPk,
    limit: PAGE_SIZE,
    offset,
  })

  useEffect(() => {
    if (
      availableSeasons.length &&
      (!urlSeason || !availableSeasons.some((item) => item.season === urlSeason))
    ) {
      update({ season, run: 'current', projectPk: null })
    }
  }, [availableSeasons, season, update, urlSeason])
  useEffect(() => {
    if (runs.isSuccess && run !== 'current' && !selectedRun) {
      update({ run: 'current', projectPk: null })
    }
  }, [run, runs.isSuccess, selectedRun, update])
  useEffect(() => {
    if (
      role === 'engineer' &&
      projectPk &&
      projectChoices.isSuccess &&
      !projectChoices.data.some((project) => project.projectPk === projectPk)
    ) {
      update({ projectPk: null })
    }
  }, [projectChoices.data, projectChoices.isSuccess, projectPk, role, update])
  useLayoutEffect(() => {
    if (!rankings.data || !motionAllowed()) return
    const rows = tables.current?.querySelectorAll<HTMLElement>('[data-row-key]')
    if (!rows || rows.length > PAGE_SIZE) return
    for (const row of rows) {
      const prior = previous.current.get(row.dataset.rowKey ?? '')
      if (prior) {
        row.style.animation = 'none'
        moveFrom(row, prior)
      }
    }
    previous.current.clear()
  }, [rankings.data])

  const groups = useMemo(
    () => groupedRows(rankings.data?.data ?? [], role === 'engineer'),
    [rankings.data, role],
  )
  const errorMessage = (error: unknown) =>
    error instanceof Error ? error.message : 'Horizon could not load rankings. Please try again.'
  const publication = rankings.data ? rankingPublication(rankings.data.meta) : undefined

  function prefetch(row: DraftT62Ranking, selectedRunId: string, event?: PointerEvent) {
    if (!client.isAvailable()) return
    throttle(
      `member-route:${client.scope}:${row.userPk}:${row.projectPk}:${season}:${selectedRunId}`,
      () => void loadMember().catch(() => {}),
      event,
    )
  }

  function openMember(row: DraftT62Ranking, selectedRunId: string, element: HTMLElement | null) {
    if (client.isAvailable()) {
      queries.setQueryData(
        memberPreviewKey(client.scope, row.userPk, row.projectPk, season, selectedRunId),
        row,
      )
    }
    const returnTo = rankingsBackUrl(search, selectedRunId)
    const open = () => void navigate(memberUrl(row, season, selectedRunId, returnTo))
    const transition = () => {
      if (!motionAllowed() || !document.startViewTransition || !element?.isConnected) {
        open()
        return
      }
      selectTransition(element)
      document.startViewTransition(() => flushSync(open))
    }
    if (loadedMember() || !element) {
      transition()
    } else {
      void loadMember().then(
        () => {
          if (element.isConnected) transition()
        },
        () => {
          if (element.isConnected) open()
        },
      )
    }
  }

  return (
    <Card title="Rankings explorer" icon={ListOrdered}>
      <div className="filter-bar ranking-filters">
        <label className="select-label">
          Semester
          <select
            aria-label="Semester"
            value={season}
            disabled={!availableSeasons.length}
            onChange={(event) =>
              update({ season: event.target.value, run: 'current', projectPk: null })
            }
          >
            {availableSeasons.map((item) => (
              <option key={item.season} value={item.season}>
                {item.season.replace('-', ' ')}
              </option>
            ))}
          </select>
        </label>
        <label className="select-label">
          Role
          <select
            aria-label="Role"
            value={role}
            onChange={(event) => update({ role: event.target.value, projectPk: null })}
          >
            <option value="engineer">Engineer</option>
            <option value="tech_lead">Tech lead</option>
          </select>
        </label>
        {role === 'engineer' && (
          <label className="select-label">
            Project
            <select
              aria-label="Project"
              value={projectPk}
              disabled={projectChoices.isLoading || projectChoices.isError}
              onChange={(event) => update({ projectPk: event.target.value || null })}
            >
              <option value="">All projects</option>
              {projectPk && !projectChoices.data?.some((project) => project.projectPk === projectPk) && (
                <option value={projectPk}>
                  {projectChoices.isError ? 'Selected project' : 'Loading selected project…'}
                </option>
              )}
              {projectChoices.data?.map((project) => (
                <option key={project.projectPk} value={project.projectPk}>
                  {project.optionLabel}
                </option>
              ))}
            </select>
          </label>
        )}
        <label className="select-label">
          Published run
          <select
            aria-label="Published run"
            value={run}
            disabled={!runOptions.length}
            onChange={(event) => update({ run: event.target.value, projectPk: null })}
          >
            <option value="current">Current run</option>
            {finalRun && (
              <option value="final">Final · {labels.get(finalRun.runId) ?? clubDate(finalRun.asOf)}</option>
            )}
            {runOptions.map((entry) => (
              <option key={entry.runId} value={entry.runId}>
                {labels.get(entry.runId)}
                {entry.isFinal ? ' · Final run' : ''}
              </option>
            ))}
          </select>
        </label>
        <Link className="button button-secondary rankings-shortlist-entry" to="/rankings/shortlist">
          Build an event shortlist
        </Link>
      </div>
      {semesters.isLoading ? (
        <LoadingState label="Loading semesters" />
      ) : semesters.isError ? (
        <ErrorState description={errorMessage(semesters.error)} onRetry={() => void semesters.refetch()} />
      ) : !availableSeasons.length ? (
        <EmptyState title="No published semesters" description="No semester is currently published." />
      ) : runs.isLoading ? (
        <LoadingState label="Loading published runs" />
      ) : runs.isError ? (
        <ErrorState description={errorMessage(runs.error)} onRetry={() => void runs.refetch()} />
      ) : !runOptions.length ? (
        <EmptyState title="No published rankings" description="There are no published ranking runs for this semester." />
      ) : rankings.isLoading ? (
        <LoadingState label="Loading rankings" />
      ) : rankings.isError ? (
        <ErrorState description={errorMessage(rankings.error)} onRetry={() => void rankings.refetch()} />
      ) : rankings.data ? (
        <>
          {role === 'engineer' && projectChoices.isError && (
            <ErrorState
              description={`Could not load the complete project list. ${errorMessage(projectChoices.error)}`}
              onRetry={() => void projectChoices.refetch()}
            />
          )}
          <QueryState
            available={rankings.available}
            data={rankings.data}
            pending={rankings.isFetching}
            error={rankings.error}
            freshness={publication}
            onRefresh={() => void rankings.refetch()}
            isEmpty={() => false}
          >
            {({ data, meta, page }) => (
              <div ref={tables}>
                <p className="ranking-publication">
                  <span className="ranking-badge">{meta.isFinal ? 'Final' : 'Provisional'}</span>
                  <span>
                    Data as of <time dateTime={meta.asOf}>{clubDate(meta.asOf)}</time> · published{' '}
                    <time dateTime={meta.publishedAt}>{clubDateTime(meta.publishedAt)}</time>
                  </span>
                </p>
                {data.length > 0 && (
                  <p className="ranking-legend">
                    Scores run 0–100 within each comparison group. A part with nothing recorded for a
                    member scores 0. When a whole group has nothing recorded for a part, it shows — and
                    its weight moves to the other parts.
                    <br />
                    <span>{bucketLegend(data)}</span>
                  </p>
                )}
                {data.length === 0 && <p>No members match these filters.</p>}
                {[...groups].map(([key, group]) => (
                  <section key={key} className="ranking-group">
                    {key && (
                      <div className="ranking-group-head">
                        <h3>{group.label}</h3>
                        <small>
                          {group.rows.filter((row) => row.status === 'ranked').length} ranked of{' '}
                          {group.rows.length}
                        </small>
                      </div>
                    )}
                    {key && group.rows.every(hasNoRepository) && (
                      <p className="ranking-group-note">{noRepositoryNote(group.rows[0]!.projectName)}</p>
                    )}
                    <DataTable
                      caption={
                        group.label === 'Tech leads'
                          ? 'All tech leads rankings'
                          : `${group.label} rankings`
                      }
                      columns={columns(season, meta.runId, rankingsBackUrl(search, meta.runId), group.rows, prefetch, openMember)}
                      rows={group.rows}
                      motion
                      rowKey={(row) => JSON.stringify([row.userPk, row.projectPk, row.role])}
                      rowClassName={(row) => (row.status !== 'ranked' ? 'unranked-row' : 'ranking-row')}
                      onRowClick={(row) => {
                        const key = JSON.stringify([row.userPk, row.projectPk, row.role])
                        const element = [
                          ...(tables.current?.querySelectorAll<HTMLElement>('[data-row-key]') ?? []),
                        ].find((candidate) => candidate.dataset.rowKey === key)
                        openMember(row, meta.runId, element ?? null)
                      }}
                    />
                  </section>
                ))}
                {(page.total > page.limit || page.offset > 0) && (
                  <Pagination
                    hasPrevious={page.offset > 0}
                    hasNext={page.offset + page.limit < page.total}
                    label={`Showing ${page.total ? page.offset + 1 : 0}–${Math.min(page.offset + page.limit, page.total)} of ${page.total}`}
                    pending={rankings.isFetching}
                    onPrevious={() => update({ offset: String(Math.max(0, page.offset - page.limit)) }, false)}
                    onNext={() => update({ offset: String(page.offset + page.limit) }, false)}
                  />
                )}
              </div>
            )}
          </QueryState>
        </>
      ) : null}
    </Card>
  )
}
