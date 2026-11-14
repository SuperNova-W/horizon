import { useCallback, useEffect, useMemo } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { UsersRound } from 'lucide-react'
import {
  usePublishedProjectChoices,
  usePublishedRankingRuns,
  usePublishedRankings,
  usePublishedSemesters,
} from '../../api/contracts/provisional/hooks'
import type { DraftT62Semester, RankingRow } from '../../api/contracts/provisional/t62'
import { Card } from '../../components/ui/Card'
import { EmptyState, ErrorState, LoadingState, StaleState } from '../../components/ui/States'
import { Pagination } from '../../components/ui/Pagination'
import { DataTable, type TableColumn } from '../../components/ui/DataTable'
import { ScoreBar } from '../../components/ui/ScoreBar'
import { RUBRIC_V1 } from './rubric'

const PAGE_SIZE = 50
const NO_SEASONS: DraftT62Semester[] = []
const statusCopy: Record<RankingRow['status'], string> = {
  ranked: 'Ranked',
  insufficient_data: 'Not ranked: there is not enough evidence to calculate a score.',
  group_too_small: 'Not ranked: this comparison group is too small to rank fairly.',
}
const bucketLabels = Object.fromEntries(RUBRIC_V1.map((bucket) => [bucket.key, bucket.label]))
const rubricOrder = new Map<string, number>(RUBRIC_V1.map((bucket, index) => [bucket.key, index]))
function orderedBucketKeys(rows: readonly RankingRow[]) {
  const keys = new Set(rows.flatMap((row) => Object.keys(row.bucketScores)))
  return [...keys].sort((a, b) => {
    const ai = rubricOrder.get(a)
    const bi = rubricOrder.get(b)
    if (ai !== undefined && bi !== undefined) return ai - bi
    if (ai !== undefined) return -1
    if (bi !== undefined) return 1
    return a.localeCompare(b)
  })
}
const dateLabel = (date: string) => {
  const parsed = new Date(date)
  return Number.isFinite(parsed.getTime())
    ? parsed.toLocaleDateString(undefined, { year: 'numeric', month: 'short', day: 'numeric' })
    : date
}

export function RankingsPage() {
  const [search, setSearch] = useSearchParams()
  const season = search.get('season') ?? ''
  const role = search.get('role') === 'tech_lead' ? 'tech_lead' : 'engineer'
  const run = search.get('run') || 'current'
  const projectPk = search.get('projectPk') ?? ''
  const offset = Math.max(0, Number.parseInt(search.get('offset') ?? '0', 10) || 0)
  const update = useCallback(
    (patch: Record<string, string | null>, resetPage = true) => {
      const next = new URLSearchParams(search)
      for (const [key, value] of Object.entries(patch)) {
        if (value) next.set(key, value)
        else next.delete(key)
      }
      if (resetPage) next.delete('offset')
      setSearch(next)
    },
    [search, setSearch],
  )

  const semesters = usePublishedSemesters()
  const availableSeasons = semesters.data ?? NO_SEASONS
  const effectiveSeason = availableSeasons.some((item) => item.season === season)
    ? season
    : (availableSeasons[0]?.season ?? '')
  const runs = usePublishedRankingRuns(effectiveSeason)
  const runOptions = runs.data ?? []
  const selectedRun =
    run === 'final'
      ? runOptions.find((item) => item.isFinal)
      : run === 'current'
        ? runOptions.find((item) => item.isCurrent)
        : runOptions.find((item) => item.runId === run)
  const resolvedRunId = selectedRun?.runId ?? ''
  const rankings = usePublishedRankings({
    season: effectiveSeason,
    runId: resolvedRunId,
    role,
    projectPk: role === 'engineer' ? projectPk : '',
    limit: PAGE_SIZE,
    offset,
  })
  const projectChoices = usePublishedProjectChoices(
    effectiveSeason,
    resolvedRunId,
    role === 'engineer',
  )
  const groups = useMemo(() => {
    const map = new Map<string, { label: string; rows: RankingRow[] }>()
    for (const row of rankings.data?.data ?? []) {
      const key = role === 'engineer' ? row.comparisonGroup : 'club-tech-leads'
      if (!map.has(key))
        map.set(key, {
          label:
            role === 'engineer' ? row.comparisonGroupLabel || row.projectName : 'All tech leads',
          rows: [],
        })
      map.get(key)!.rows.push(row)
    }
    return [...map.entries()].map(([key, group]) => ({
      key,
      ...group,
      rows: [...group.rows].sort((a, b) => {
        if (a.status === 'ranked' && b.status !== 'ranked') return -1
        if (a.status !== 'ranked' && b.status === 'ranked') return 1
        return 0
      }),
    }))
  }, [rankings.data, role])

  // Normalize omitted or invalid seasons to the API's newest available semester.
  useEffect(() => {
    if (
      availableSeasons.length &&
      (!search.has('season') || !availableSeasons.some((item) => item.season === season))
    ) {
      const next = new URLSearchParams(search)
      next.set('season', effectiveSeason)
      setSearch(next)
    }
  }, [availableSeasons, effectiveSeason, search, season, setSearch])
  useEffect(() => {
    if (runs.isSuccess && run !== 'current' && run !== 'final' && !selectedRun) {
      update({ run: 'current', projectPk: null })
    }
    if (runs.isSuccess && run === 'final' && !selectedRun) {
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
  const hasFinal = runOptions.some((option) => option.isFinal)
  const errorMessage = (error: unknown) =>
    error instanceof Error ? error.message : 'Horizon could not load rankings. Please try again.'

  return (
    <>
      <div className="page-intro">
        <div>
          <p className="eyebrow">PEOPLE & CONTRIBUTIONS</p>
          <h1>Member Rankings</h1>
          <p>Compare published results within the right project or club wide group.</p>
        </div>
        <span className="page-icon">
          <UsersRound aria-hidden="true" />
        </span>
      </div>
      <Card
        title="Rankings explorer"
        description="Scores and coverage come from the published ranking run."
      >
        <div className="read-controls rankings-controls">
          <label>
            Semester
            <select
              aria-label="Semester"
              value={effectiveSeason}
              onChange={(event) =>
                update({ season: event.target.value, run: 'current', projectPk: null })
              }
              disabled={!availableSeasons.length}
            >
              {availableSeasons.map((item) => (
                <option key={item.season} value={item.season}>
                  {item.season.replace('-', ' ')}
                </option>
              ))}
            </select>
          </label>
          <label>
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
            <label>
              Project
              <select
                aria-label="Project"
                value={projectPk}
                disabled={projectChoices.isLoading || projectChoices.isError}
                onChange={(event) => update({ projectPk: event.target.value || null })}
              >
                <option value="">All projects</option>
                {projectPk &&
                  !projectChoices.data?.some((project) => project.projectPk === projectPk) && (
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
          <label>
            Published run
            <select
              aria-label="Published run"
              value={run}
              onChange={(event) => update({ run: event.target.value, projectPk: null })}
              disabled={!runOptions.length}
            >
              <option value="current">Current run</option>
              {hasFinal && <option value="final">Final run</option>}
              {runOptions.map((item) => (
                <option key={item.runId} value={item.runId}>
                  {dateLabel(item.asOf)}
                  {item.isCurrent ? ' · Current publication' : ''}
                  {item.isFinal ? ' · Final' : ''}
                </option>
              ))}
            </select>
          </label>
        </div>
        {role === 'engineer' && projectChoices.isError && (
          <ErrorState
            description={`Could not load the complete project list. ${errorMessage(projectChoices.error)}`}
            onRetry={() => void projectChoices.refetch()}
          />
        )}
        {semesters.isLoading ? (
          <LoadingState label="Loading semesters" />
        ) : semesters.isError ? (
          <ErrorState
            description={errorMessage(semesters.error)}
            onRetry={() => void semesters.refetch()}
          />
        ) : !availableSeasons.length ? (
          <EmptyState
            title="No published semesters"
            description="The API has not published a semester with rankings yet."
          />
        ) : runs.isLoading ? (
          <LoadingState label="Loading published runs" />
        ) : runs.isError ? (
          <ErrorState description={errorMessage(runs.error)} onRetry={() => void runs.refetch()} />
        ) : !runOptions.length ? (
          <EmptyState
            title="No published rankings"
            description="There are no published ranking runs for this semester."
          />
        ) : rankings.isLoading ? (
          <LoadingState label="Loading rankings" />
        ) : rankings.isError ? (
          <ErrorState
            description={errorMessage(rankings.error)}
            onRetry={() => void rankings.refetch()}
          />
        ) : rankings.data ? (
          <>
            <div className="ranking-publication">
              <span className="pill pill-neutral">
                {rankings.data.meta.isFinal ? 'Final' : 'Provisional'}
              </span>
              <span>Rubric v1</span>
              <span>
                Data as of {dateLabel(rankings.data.meta.asOf)} · published{' '}
                {new Date(rankings.data.meta.publishedAt).toLocaleString()}
              </span>
            </div>
            {rankings.data.meta.stale && <StaleState updatedAt={rankings.data.meta.publishedAt} />}
            {rankings.data.data.length === 0 ? (
              <EmptyState
                title="No rankings in this view"
                description="No members match these filters for the selected published run."
              />
            ) : (
              groups.map((group) => (
                <section className="ranking-group" key={group.key} aria-label={group.label}>
                  <h3>{group.label}</h3>
                  <DataTable<RankingRow>
                    caption={`${group.label} rankings`}
                    rows={group.rows}
                    rowKey={(row) => JSON.stringify([row.userPk, row.projectPk])}
                    rowClassName={(row) => (row.status === 'ranked' ? '' : 'ranking-unranked')}
                    columns={[
                      { id: 'rank', heading: 'Rank', render: (row) => row.rankInGroup ?? '—' },
                      {
                        id: 'name',
                        heading: 'Name',
                        render: (row) => (
                          <Link
                            className="read-link"
                            to={`/rankings/members/${encodeURIComponent(row.userPk)}?${new URLSearchParams({ season: effectiveSeason, run: rankings.data!.meta.runId })}`}
                          >
                            {row.name}
                          </Link>
                        ),
                      },
                      { id: 'project', heading: 'Project', render: (row) => row.projectName },
                      {
                        id: 'role',
                        heading: 'Role',
                        render: (row) => (row.role === 'tech_lead' ? 'Tech lead' : 'Engineer'),
                      },
                      {
                        id: 'overall',
                        heading: 'Overall score',
                        render: (row) =>
                          row.status === 'ranked' ? (
                            <ScoreBar
                              value={row.overallScore}
                              maximum={100}
                              label="Overall score"
                            />
                          ) : (
                            <span title={statusCopy[row.status]}>Not ranked</span>
                          ),
                      },
                      {
                        id: 'coverage',
                        heading: 'Coverage',
                        render: (row) => `${(row.coverage * 100).toFixed(0)}%`,
                      },
                      {
                        id: 'status',
                        heading: 'Status',
                        render: (row) => (
                          <span
                            className="pill pill-neutral"
                            title={row.status === 'ranked' ? undefined : statusCopy[row.status]}
                          >
                            {row.status === 'ranked'
                              ? 'Ranked'
                              : row.status === 'insufficient_data'
                                ? 'Insufficient data'
                                : 'Group too small'}
                          </span>
                        ),
                      },
                      ...orderedBucketKeys(group.rows).map((key): TableColumn<RankingRow> => ({
                        id: `bucket-${key}`,
                        heading: bucketLabels[key] ?? key,
                        render: (row) => {
                          const score = row.bucketScores[key] ?? null
                          return (
                            <span
                              title={`${bucketLabels[key] ?? key}: ${score === null ? 'not available' : `${score} / 100`}`}
                            >
                              <ScoreBar
                                value={score}
                                maximum={100}
                                label={bucketLabels[key] ?? key}
                              />
                            </span>
                          )
                        },
                      })),
                    ]}
                  />
                </section>
              ))
            )}
            <Pagination
              hasPrevious={offset > 0}
              hasNext={offset + rankings.data.page.limit < rankings.data.page.total}
              label={`Showing ${rankings.data.page.total ? offset + 1 : 0}–${Math.min(offset + rankings.data.page.limit, rankings.data.page.total)} of ${rankings.data.page.total}`}
              pending={rankings.isFetching}
              onPrevious={() => update({ offset: String(Math.max(0, offset - PAGE_SIZE)) }, false)}
              onNext={() => update({ offset: String(offset + PAGE_SIZE) }, false)}
            />
          </>
        ) : null}
      </Card>
    </>
  )
}
