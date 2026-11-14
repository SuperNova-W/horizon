import { useCallback, useEffect, useMemo } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { UsersRound } from 'lucide-react'
import { useHorizonReadClient } from '../../api/context'
import { horizonQueryKeys } from '../../api/use-horizon-query'
import {
  rankingsOperation,
  runsOperation,
  semestersOperation,
  type RankingRow,
} from '../../api/contracts/t64'
import { Card } from '../../components/ui/Card'
import { EmptyState, ErrorState, LoadingState, StaleState } from '../../components/ui/States'
import { Pagination } from '../../components/ui/Pagination'
import { ScoreBar } from '../../components/ui/ScoreBar'
import { RUBRIC_V1 } from './rubric'

const PAGE_SIZE = 50
const NO_SEASONS: never[] = []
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
  const client = useHorizonReadClient()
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

  const semesters = useQuery({
    queryKey: horizonQueryKeys.read(client.scope, 't64-semesters', {}),
    queryFn: ({ signal }) => client.get(semestersOperation(), signal),
    enabled: client.isAvailable(),
  })
  const availableSeasons = semesters.data ?? NO_SEASONS
  const effectiveSeason = availableSeasons.some((item) => item.season === season)
    ? season
    : (availableSeasons[0]?.season ?? '')
  const runs = useQuery({
    queryKey: horizonQueryKeys.read(client.scope, 't64-runs', { season: effectiveSeason }),
    queryFn: ({ signal }) => client.get(runsOperation(effectiveSeason), signal),
    enabled: client.isAvailable() && availableSeasons.length > 0,
  })
  const rankingFilters = {
    season: effectiveSeason,
    role,
    projectPk: role === 'engineer' ? projectPk : '',
    limit: PAGE_SIZE,
    offset,
  }
  const selectedRun =
    run === 'final'
      ? runs.data?.find((item) => item.isFinal)
      : run === 'current'
        ? runs.data?.find((item) => item.isCurrent)
        : runs.data?.find((item) => item.runId === run)
  const resolvedRunId = selectedRun?.runId ?? ''
  const rankings = useQuery({
    queryKey: horizonQueryKeys.read(client.scope, 't64-rankings', {
      season: effectiveSeason,
      runId: resolvedRunId,
      role,
      projectPk: role === 'engineer' ? projectPk : '',
      limit: String(PAGE_SIZE),
      offset: String(offset),
    }),
    staleTime: 0,
    queryFn: ({ signal }) =>
      client.get(rankingsOperation({ ...rankingFilters, run: resolvedRunId }), signal),
    enabled: client.isAvailable() && Boolean(resolvedRunId),
  })
  const projectChoices = useQuery({
    queryKey: horizonQueryKeys.read(client.scope, 't64-project-choices', {
      season: effectiveSeason,
      runId: resolvedRunId,
    }),
    enabled: client.isAvailable() && role === 'engineer' && Boolean(resolvedRunId),
    staleTime: 0,
    retry: false,
    queryFn: async ({ signal }) => {
      const first = await client.get(
        rankingsOperation({
          season: effectiveSeason,
          run: resolvedRunId,
          role: 'engineer',
          projectPk: '',
          limit: 200,
          offset: 0,
        }),
        signal,
      )
      const rows = [...first.data]
      for (
        let pageOffset = first.page.limit;
        pageOffset < first.page.total;
        pageOffset += first.page.limit
      ) {
        const page = await client.get(
          rankingsOperation({
            season: effectiveSeason,
            run: first.meta.runId,
            role: 'engineer',
            projectPk: '',
            limit: first.page.limit,
            offset: pageOffset,
          }),
          signal,
        )
        if (page.meta.runId !== first.meta.runId)
          throw new Error('The published run changed while loading project choices. Please retry.')
        rows.push(...page.data)
      }
      const byProject = new Map<
        string,
        { projectPk: string; projectName: string; contexts: Set<string> }
      >()
      for (const row of rows) {
        const project = byProject.get(row.projectPk) ?? {
          projectPk: row.projectPk,
          projectName: row.projectName,
          contexts: new Set<string>(),
        }
        if (row.comparisonGroupLabel) project.contexts.add(row.comparisonGroupLabel)
        byProject.set(row.projectPk, project)
      }
      const projects = [...byProject.values()]
      const nameCounts = new Map<string, number>()
      for (const project of projects)
        nameCounts.set(project.projectName, (nameCounts.get(project.projectName) ?? 0) + 1)
      const contextCounts = new Map<string, number>()
      for (const project of projects) {
        const context = [...project.contexts].sort().join(', ')
        const key = JSON.stringify([project.projectName, context])
        contextCounts.set(key, (contextCounts.get(key) ?? 0) + 1)
      }
      return projects
        .map((project) => ({
          ...project,
          optionLabel: (() => {
            if (nameCounts.get(project.projectName) === 1) return project.projectName
            const context = [...project.contexts].sort().join(', ')
            const contextKey = JSON.stringify([project.projectName, context])
            const disambiguator =
              context && contextCounts.get(contextKey) === 1 ? context : project.projectPk
            return `${project.projectName} · ${disambiguator}`
          })(),
        }))
        .sort(
          (a, b) =>
            a.projectName.localeCompare(b.projectName) || a.projectPk.localeCompare(b.projectPk),
        )
    },
  })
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
  const runOptions = runs.data ?? []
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
                  <div
                    className="table-region"
                    role="region"
                    aria-label={`${group.label} rankings`}
                    tabIndex={0}
                  >
                    <table>
                      <thead>
                        <tr>
                          <th>Rank</th>
                          <th>Name</th>
                          <th>Project</th>
                          <th>Role</th>
                          <th>Overall score</th>
                          <th>Coverage</th>
                          <th>Status</th>
                          {orderedBucketKeys(group.rows).map((key) => (
                            <th key={key}>{bucketLabels[key] ?? key}</th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {group.rows.map((row) => (
                          <tr
                            key={JSON.stringify([row.userPk, row.projectPk])}
                            className={row.status === 'ranked' ? '' : 'ranking-unranked'}
                          >
                            <td>{row.rankInGroup ?? '—'}</td>
                            <td>
                              <Link
                                className="read-link"
                                to={`/rankings/members/${encodeURIComponent(row.userPk)}?${new URLSearchParams({ season: effectiveSeason, run: rankings.data!.meta.runId })}`}
                              >
                                {row.name}
                              </Link>
                            </td>
                            <td>{row.projectName}</td>
                            <td>{row.role === 'tech_lead' ? 'Tech lead' : 'Engineer'}</td>
                            <td>
                              {row.status === 'ranked' ? (
                                <ScoreBar
                                  value={row.overallScore}
                                  maximum={100}
                                  label="Overall score"
                                />
                              ) : (
                                <span title={statusCopy[row.status]}>Not ranked</span>
                              )}
                            </td>
                            <td>{(row.coverage * 100).toFixed(0)}%</td>
                            <td>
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
                            </td>
                            {orderedBucketKeys(group.rows).map((key) => {
                              const score = row.bucketScores[key] ?? null
                              return (
                                <td
                                  key={key}
                                  title={`${bucketLabels[key] ?? key}: ${score === null ? 'not available' : `${score} / 100`}`}
                                >
                                  <ScoreBar
                                    value={score}
                                    maximum={100}
                                    label={bucketLabels[key] ?? key}
                                  />
                                </td>
                              )
                            })}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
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
