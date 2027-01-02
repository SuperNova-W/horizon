import { useCallback, useEffect, useMemo, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { ClipboardList, Download, ListChecks, X } from 'lucide-react'
import type { TableColumn } from '../../components/ui/DataTable'
import { DataTable } from '../../components/ui/DataTable'
import { Card } from '../../components/ui/Card'
import { EmptyState, ErrorState, LoadingState } from '../../components/ui/States'
import { Pagination } from '../../components/ui/Pagination'
import {
  usePublishedRankingRuns,
  usePublishedSemesters,
  usePublishedShortlistCandidates,
  usePublishedShortlistProjectChoices,
} from '../../api/contracts/provisional/hooks'
import type { DraftT62Ranking } from '../../api/contracts/provisional/t62'
import { rankingRubric } from '../../rubric'
import { percent, shortDate } from '../../format'
import { ScoreBar } from '../../components/ui/ScoreBar'
import { downloadShortlistCsv, serializeShortlistCsv, shortlistFilename } from './shortlist-csv'
import './rankings.css'

const PAGE_SIZE = 50
const EMPTY_SEASONS: never[] = []
const EMPTY_ROWS: DraftT62Ranking[] = []
type SelectedContext = {
  row: DraftT62Ranking
  season: string
  runId: string
  asOf: string
}

function selectedValuesMatch(values: Iterable<SelectedContext>, season: string, runId: string) {
  for (const entry of values) if (entry.season !== season || entry.runId !== runId) return false
  return true
}

function stableCompare(a: string, b: string) {
  return a < b ? -1 : a > b ? 1 : 0
}

function parseMinimum(value: string | null, maximum: number, integer = false) {
  if (value === null || value === '') return { value: 0, valid: true }
  const parsed = Number(value)
  const decimal = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(value)
  const valid = decimal && Number.isFinite(parsed) && parsed >= 0 && parsed <= maximum && (!integer || Number.isSafeInteger(parsed))
  return { value: valid ? parsed : 0, valid }
}

function bucketKeys(rows: readonly DraftT62Ranking[]) {
  const role = rows[0]?.role ?? 'engineer'
  const known = Object.keys(rankingRubric[role])
  const unknown = new Set(rows.flatMap((row) => Object.keys(row.bucketScores)).filter((key) => !(key in rankingRubric[role])))
  return [...known, ...[...unknown].sort(stableCompare)]
}

function getColumns(
  rows: readonly DraftT62Ranking[],
  selected: ReadonlyMap<string, SelectedContext>,
  onToggle: (row: DraftT62Ranking) => void,
  season: string,
  runId: string,
): TableColumn<DraftT62Ranking>[] {
  const columns: TableColumn<DraftT62Ranking>[] = [
    {
      id: 'select',
      heading: 'Select',
      render: (row) => (
        <input
          type="checkbox"
          aria-label={`Select ${row.name}, ${row.role.replace('_', ' ')}, ${row.projectName}`}
          checked={selected.get(row.userPk)?.row.projectPk === row.projectPk && selected.get(row.userPk)?.row.role === row.role}
          onChange={() => onToggle(row)}
          onClick={(event) => event.stopPropagation()}
        />
      ),
    },
    { id: 'rank', heading: 'Rank', render: (row) => row.rankInGroup ?? '—' },
    {
      id: 'name', heading: 'Name', render: (row) => (
        <Link to={`/rankings/members/${encodeURIComponent(row.userPk)}?${new URLSearchParams({ projectPk: row.projectPk, season, run: runId })}`}>
          {row.name}
        </Link>
      ),
    },
    { id: 'role', heading: 'Role', render: (row) => row.role === 'tech_lead' ? 'Tech lead' : 'Engineer' },
    { id: 'project', heading: 'Project', render: (row) => row.projectName },
    {
      id: 'score', heading: 'Score', align: 'right', render: (row) => (
        <span className="ranking-score" data-transition-score>
          {row.overallScore === null ? '—' : <><ScoreBar value={row.overallScore} maximum={100} label={`${row.name} score`} /><span>{row.overallScore.toFixed(2)}</span></>}
        </span>
      ),
    },
    { id: 'coverage', heading: 'Coverage', align: 'right', render: (row) => percent.format(row.coverage) },
    { id: 'tenure', heading: 'Tenure', align: 'right', render: (row) => row.tenureSemesters },
  ]
  for (const key of bucketKeys(rows)) {
    columns.push({
      id: `bucket-${key}`,
      heading: rankingRubric[rows[0]?.role ?? 'engineer'][key]?.label ?? key.replaceAll('_', ' '),
      align: 'right',
      render: (row) => row.bucketScores[key] === null || row.bucketScores[key] === undefined ? '—' : row.bucketScores[key]!.toFixed(1),
    })
  }
  return columns
}

export function ShortlistPage() {
  const [search, setSearch] = useSearchParams()
  const [selected, setSelected] = useState<Map<string, SelectedContext>>(() => new Map())
  const [replacementNotice, setReplacementNotice] = useState('')
  const [pinned, setPinned] = useState<{ season: string; selector: string; runId: string } | null>(null)
  const semesters = usePublishedSemesters()
  const seasons = semesters.data ?? EMPTY_SEASONS
  const urlSeason = search.get('season') ?? ''
  const season = seasons.some((entry) => entry.season === urlSeason) ? urlSeason : (seasons[0]?.season ?? '')
  const roleValue = search.get('role') ?? ''
  const role = roleValue === 'engineer' || roleValue === 'tech_lead' ? roleValue : ''
  const projectPk = search.get('projectPk') ?? ''
  const minScoreText = search.get('minScore') ?? ''
  const minCoverageText = search.get('minCoverage') ?? ''
  const minTenureText = search.get('minTenure') ?? ''
  const parsedMinScore = parseMinimum(search.get('minScore'), 100)
  const parsedMinCoverage = parseMinimum(search.get('minCoverage'), 1)
  const parsedMinTenure = parseMinimum(search.get('minTenure'), Number.MAX_SAFE_INTEGER, true)
  const minScore = parsedMinScore.value
  const minCoverage = parsedMinCoverage.value
  const minTenure = parsedMinTenure.value
  const filtersValid = parsedMinScore.valid && parsedMinCoverage.valid && parsedMinTenure.valid
  const invalidMinimums = [
    !parsedMinScore.valid ? 'Minimum score must be a finite number from 0 to 100.' : '',
    !parsedMinCoverage.valid ? 'Minimum coverage must be a finite number from 0 to 1.' : '',
    !parsedMinTenure.valid ? 'Minimum tenure must be a nonnegative whole number.' : '',
  ].filter(Boolean)
  const selector = search.get('run') ?? 'current'
  const offsetValue = Number(search.get('offset') ?? 0)
  const offset = Number.isSafeInteger(offsetValue) && offsetValue >= 0 ? offsetValue : 0
  const runs = usePublishedRankingRuns(season)
  const runOptions = runs.data ?? []
  const finalRun = runOptions.find((entry) => entry.isFinal)
  const selectedRun = selector === 'current'
    ? runOptions.find((entry) => entry.isCurrent)
    : selector === 'final'
      ? finalRun
      : runOptions.find((entry) => entry.runId === selector)
  const resolvedRunId = pinned?.season === season && pinned.selector === selector
    ? pinned.runId
    : (selectedRun?.runId ?? '')
  const projectChoices = usePublishedShortlistProjectChoices(season, resolvedRunId)
  const candidates = usePublishedShortlistCandidates({
    season,
    runId: resolvedRunId,
    role,
    minScore,
    minCoverage,
    projectPk,
    minTenure,
    valid: filtersValid,
    limit: PAGE_SIZE,
    offset,
  })

  const update = useCallback((changes: Record<string, string | null>, resetOffset = true) => {
    const next = new URLSearchParams(search)
    for (const [key, value] of Object.entries(changes)) {
      if (value === null || value === '') next.delete(key)
      else next.set(key, value)
    }
    if (resetOffset && !('offset' in changes)) next.delete('offset')
    setSearch(next)
  }, [search, setSearch])

  useEffect(() => {
    if (seasons.length && !urlSeason) {
      update({ season }, false)
    } else if (seasons.length && !seasons.some((entry) => entry.season === urlSeason)) {
      update({ season, run: 'current', projectPk: null })
      setPinned(null)
    }
  }, [seasons, season, update, urlSeason])
  useEffect(() => {
    if ((!pinned || pinned.season !== season || pinned.selector !== selector) && selectedRun && season)
      setPinned({ season, selector, runId: selectedRun.runId })
  }, [pinned, season, selectedRun, selector])
  useEffect(() => {
    if (projectPk && projectChoices.isSuccess && !projectChoices.data.some((project) => project.projectPk === projectPk))
      update({ projectPk: null })
  }, [projectChoices.data, projectChoices.isSuccess, projectPk, update])

  const identity = `${season}\u0000${resolvedRunId}`
  useEffect(() => {
    setReplacementNotice('')
    setSelected((previous) => {
      const keep = [...previous.values()].filter((entry) => `${entry.season}\u0000${entry.runId}` === identity)
      return keep.length === previous.size ? previous : new Map(keep.map((entry) => [entry.row.userPk, entry]))
    })
  }, [identity])

  const page = candidates.data
  const coherent = Boolean(page && page.meta.runId === resolvedRunId)
  const ready = Boolean(season && resolvedRunId && coherent && filtersValid)
  const exportReady = ready && selectedValuesMatch(selected.values(), season, resolvedRunId)
  const rows = ready ? page!.data : EMPTY_ROWS
  const selectedValues = [...selected.values()].sort((a, b) =>
    stableCompare(a.row.comparisonGroup, b.row.comparisonGroup) ||
    (a.row.rankInGroup ?? Number.MAX_SAFE_INTEGER) - (b.row.rankInGroup ?? Number.MAX_SAFE_INTEGER) ||
    stableCompare(a.row.name, b.row.name) || stableCompare(a.row.userPk, b.row.userPk) ||
    stableCompare(a.row.projectPk, b.row.projectPk) || stableCompare(a.row.role, b.row.role),
  )
  const asOf = selectedValues[0]?.asOf ?? (ready ? page!.meta.asOf : '')

  const toggle = useCallback((row: DraftT62Ranking) => {
    const next = new Map(selected)
    const existing = next.get(row.userPk)
    if (existing?.row.projectPk === row.projectPk && existing.row.role === row.role) {
      next.delete(row.userPk)
      setReplacementNotice('')
    } else {
      if (existing)
        setReplacementNotice(`Replaced ${existing.row.role === 'tech_lead' ? 'tech lead' : 'engineer'} · ${existing.row.projectName} with ${row.role === 'tech_lead' ? 'tech lead' : 'engineer'} · ${row.projectName} for ${row.name}.`)
      next.set(row.userPk, { row, season, runId: page!.meta.runId, asOf: page!.meta.asOf })
    }
    setSelected(next)
  }, [page, season, selected])
  const remove = (userPk: string) => {
    setReplacementNotice('')
    setSelected((previous) => {
    const next = new Map(previous)
    next.delete(userPk)
    return next
    })
  }
  const refreshCurrent = async () => {
    const result = await runs.refetch()
    const current = selector === 'current'
      ? result.data?.find((entry) => entry.isCurrent)
      : selector === 'final'
        ? result.data?.find((entry) => entry.isFinal)
        : result.data?.find((entry) => entry.runId === selector)
    if (current) setPinned({ season, selector, runId: current.runId })
  }

  const columns = useMemo(() => getColumns(rows, selected, toggle, season, resolvedRunId), [rows, selected, toggle, season, resolvedRunId])
  const error = (value: unknown) => value instanceof Error ? value.message : 'Horizon could not load shortlist candidates.'
  const publicationDate = (value: string) => {
    const date = new Date(value)
    return Number.isFinite(date.getTime()) ? shortDate.format(date) : value
  }
  const exportCsv = () => {
    if (!selectedValues.length || !asOf || !exportReady) return
    downloadShortlistCsv(
      serializeShortlistCsv(selectedValues.map((entry) => entry.row), asOf),
      shortlistFilename(season, asOf),
    )
  }

  return (
    <Card title="Event shortlist" icon={ClipboardList}>
      <p className="shortlist-intro">Choose published ranking contexts for your event. One context can be selected for each person.</p>
      <div className="filter-bar ranking-filters shortlist-filters">
        <label className="select-label">Semester
          <select aria-label="Semester" value={season} disabled={!seasons.length} onChange={(event) => { setPinned(null); setSelected(new Map()); setReplacementNotice(''); update({ season: event.target.value, run: 'current', projectPk: null }) }}>
            {seasons.map((entry) => <option key={entry.season} value={entry.season}>{entry.season.replace('-', ' ')}</option>)}
          </select>
        </label>
        <label className="select-label">Published run
          <select aria-label="Published run" value={selector} disabled={!runOptions.length} onChange={(event) => { setPinned(null); update({ run: event.target.value, projectPk: null }) }}>
            <option value="current">Current run</option>
            {finalRun && <option value="final">Final · {publicationDate(finalRun.asOf)}</option>}
            {runOptions.map((entry) => <option key={entry.runId} value={entry.runId}>{publicationDate(entry.asOf)}{entry.isFinal ? ' · Final run' : ''}</option>)}
          </select>
        </label>
        <button className="button button-secondary" type="button" onClick={() => void refreshCurrent()} disabled={!season || runs.isFetching}>
          {runs.isFetching ? 'Refreshing…' : 'Refresh publication'}
        </button>
        <label className="select-label">Role
          <select aria-label="Role" value={role} onChange={(event) => update({ role: event.target.value })}>
            <option value="">All roles</option><option value="engineer">Engineer</option><option value="tech_lead">Tech lead</option>
          </select>
        </label>
        <label className="select-label">Project
          <select aria-label="Project" value={projectPk} disabled={!resolvedRunId || projectChoices.isLoading || projectChoices.isError} onChange={(event) => update({ projectPk: event.target.value })}>
            <option value="">All projects</option>
            {projectChoices.data?.map((project) => <option key={project.projectPk} value={project.projectPk}>{project.optionLabel}</option>)}
          </select>
        </label>
        <label className="select-label">Minimum score
          <input aria-label="Minimum score" aria-invalid={!parsedMinScore.valid} aria-describedby={!parsedMinScore.valid ? 'shortlist-minimum-error' : undefined} type="number" min="0" max="100" step="any" value={minScoreText} onChange={(event) => update({ minScore: event.target.value })} />
        </label>
        <label className="select-label">Minimum coverage
          <input aria-label="Minimum coverage" aria-invalid={!parsedMinCoverage.valid} aria-describedby={!parsedMinCoverage.valid ? 'shortlist-minimum-error' : undefined} type="number" min="0" max="1" step="0.01" value={minCoverageText} onChange={(event) => update({ minCoverage: event.target.value })} />
        </label>
        <label className="select-label">Minimum tenure (semesters)
          <input aria-label="Minimum tenure" aria-invalid={!parsedMinTenure.valid} aria-describedby={!parsedMinTenure.valid ? 'shortlist-minimum-error' : undefined} type="number" min="0" step="1" value={minTenureText} onChange={(event) => update({ minTenure: event.target.value })} />
        </label>
      </div>
      {invalidMinimums.length > 0 && <p id="shortlist-minimum-error" className="shortlist-validation" role="alert" aria-live="assertive">{invalidMinimums.join(' ')}</p>}
      <div className="shortlist-actions">
        <span>{selected.size} selected</span>
        <button className="button button-primary" type="button" onClick={exportCsv} disabled={!selected.size || !asOf || !exportReady}>
          <Download size={16} aria-hidden="true" /> Export CSV
        </button>
      </div>
      {semesters.isLoading ? <LoadingState label="Loading semesters" />
        : semesters.isError ? <ErrorState description={error(semesters.error)} onRetry={() => void semesters.refetch()} />
          : !seasons.length ? <EmptyState title="No published semesters" description="No semester is currently published." />
            : runs.isLoading ? <LoadingState label="Loading published runs" />
              : runs.isError ? <ErrorState description={error(runs.error)} onRetry={() => void runs.refetch()} />
                : !runOptions.length ? <EmptyState title="No published rankings" description="There are no published ranking runs for this semester." />
                  : runs.isSuccess && selector !== 'current' && !selectedRun ? <EmptyState title="Published run unavailable" description="The selected published run is not available for this semester. Choose a listed run to continue." />
                    : !resolvedRunId ? <LoadingState label="Resolving published run" />
                    : candidates.isLoading ? <LoadingState label="Loading shortlist candidates" />
                      : candidates.isError ? <ErrorState description={error(candidates.error)} onRetry={() => void candidates.refetch()} />
                        : page ? <>
                          <p className="ranking-publication">
                            <span className="ranking-badge">{page.meta.isFinal ? 'Final' : 'Provisional'}</span>
                            <span>Published {publicationDate(page.meta.asOf)}</span>
                            {page.meta.stale && <span role="status">This publication may be out of date.</span>}
                          </p>
                          {projectChoices.isError && <ErrorState description={`Could not load the complete project list. ${error(projectChoices.error)}`} onRetry={() => void projectChoices.refetch()} />}
                          {!ready ? <LoadingState label="Verifying publication snapshot" /> : <>
                            {rows.length === 0 && <p>No ranked members match these filters.</p>}
                            {rows.length > 0 && <DataTable
                              caption="Shortlist candidates"
                              columns={columns}
                              rows={rows}
                              rowKey={(row) => JSON.stringify([row.userPk, row.projectPk, row.role])}
                              rowClassName={() => 'ranking-row'}
                            />}
                            {(page.page.total > page.page.limit || page.page.offset > 0) && <Pagination
                              hasPrevious={page.page.offset > 0}
                              hasNext={page.page.offset + page.page.limit < page.page.total}
                              label={`Showing ${page.page.total ? page.page.offset + 1 : 0}–${Math.min(page.page.offset + page.page.limit, page.page.total)} of ${page.page.total}`}
                              pending={candidates.isFetching}
                              onPrevious={() => update({ offset: String(Math.max(0, page.page.offset - page.page.limit)) }, false)}
                              onNext={() => update({ offset: String(page.page.offset + page.page.limit) }, false)}
                            />}
                          </>}
                        </> : null}
      <section className="shortlist-selection" aria-labelledby="shortlist-selection-title">
        <div className="shortlist-selection-heading">
          <h2 id="shortlist-selection-title"><ListChecks size={18} aria-hidden="true" /> Selected contexts</h2>
          <span>{selected.size}</span>
        </div>
        {selected.size === 0 ? <p>No people selected.</p> : <ul>
          {selectedValues.map(({ row, asOf: selectedAsOf }) => <li key={row.userPk}>
            <span><strong>{row.name}</strong> · {row.role === 'tech_lead' ? 'Tech lead' : 'Engineer'} · {row.projectName} · {row.overallScore === null ? '—' : row.overallScore.toFixed(2)} · {publicationDate(selectedAsOf)}</span>
            <button className="text-button" type="button" aria-label={`Remove ${row.name} from shortlist`} onClick={() => remove(row.userPk)}><X size={15} aria-hidden="true" /> Remove</button>
          </li>)}
        </ul>}
      </section>
      {replacementNotice && <p className="shortlist-replacement" role="status">{replacementNotice}</p>}
      <p className="shortlist-policy">Filters change candidate browsing and keep your selected contexts. Choosing another project or role for the same person replaces the earlier context. {filtersValid ? '' : 'CSV export is paused until minimum filters are valid; selected contexts are retained.'}</p>
    </Card>
  )
}
