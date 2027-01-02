import { ChevronRight } from 'lucide-react'
import { percent, shortDate } from '../../format'
import { hasProgressList } from './progress-list'

type Band = 'on_track' | 'at_risk' | 'off_track'

type Measure = {
  key: string
  direction: 'higher' | 'lower' | 'context' | 'unavailable'
  value: number | null
  band: Band | null
  score: number | null
  skippedReason: string | null
}

type Dimension = {
  key: string
  weight: number
  score: number | null
  missingReason: string | null
  measures: Measure[]
}

export type ProjectHealthData = {
  rubricVersion: string
  reportingWeek: string
  score: number | null
  status: Band | 'insufficient_data'
  coverage: number
  dimensions: Dimension[]
}

const DIMENSION_LABELS: Record<string, string> = {
  delivery: 'Delivery',
  flow: 'Flow',
  quality: 'Quality',
  ownership: 'Ownership',
  risk: 'Risk',
}
const DIMENSION_HINTS: Record<string, string> = {
  delivery: 'SOW tasks backed by evidence',
  flow: 'How fast work moves through review',
  quality: 'Review and build signals',
  ownership: 'How knowledge is spread across the team',
  risk: 'Change in risk flags and open evidence gaps',
}
// Calm, actionable wording; the API keeps its on_track / at_risk / off_track values.
const STATUS_LABELS: Record<string, string> = {
  on_track: 'On track',
  at_risk: 'Watch',
  off_track: 'Needs attention',
  insufficient_data: 'Not enough data yet',
}

type Format = 'share' | 'hours' | 'days' | 'count' | 'ratio'
const MEASURES: Record<string, { label: string; format: Format; unit?: string }> = {
  supported_share: { label: 'Tasks with supporting evidence', format: 'share' },
  // The pipeline stores this as a share of due tasks (gaps / due), not a count.
  evidence_gap_past_due: { label: 'Tasks past a stated deadline without evidence', format: 'share' },
  median_open_pr_age_days: { label: 'Median open PR age', format: 'days' },
  median_time_to_first_review_hours: {
    label: 'Time to first review (last 4 weeks)',
    format: 'hours',
  },
  prs_merged: { label: 'PRs merged per week (last 4 weeks)', format: 'ratio' },
  open_prs_per_active_contributor: { label: 'Open PRs per active contributor', format: 'ratio' },
  merged_prs_approved_share: {
    label: 'Merged PRs with an approval (last 4 weeks)',
    format: 'share',
  },
  changes_requested_share: { label: 'PRs with changes requested', format: 'share' },
  build_success_rate: { label: 'Build success rate', format: 'share' },
  incident_count: { label: 'Incidents', format: 'count' },
  top_owner_share: { label: 'Code owned by the top contributor', format: 'share' },
  former_member_line_share: { label: 'Code owned by former members', format: 'share' },
  active_engineer_share: { label: 'Engineers active (last 2 weeks)', format: 'share' },
  risk_delta: { label: 'New risk flags', format: 'count' },
}

const oneDecimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 })
const twoDecimals = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 })
const wholePercent = new Intl.NumberFormat(undefined, {
  style: 'percent',
  maximumFractionDigits: 0,
})

function humanize(key: string) {
  const text = key.replaceAll('_', ' ')
  return text.charAt(0).toUpperCase() + text.slice(1)
}

const REASONS: Record<string, string> = {
  no_stated_deadlines: 'The SOW states no deadlines',
  outside_teaching_weeks: 'Not scored outside teaching weeks',
  too_few_open_prs: 'Too few open PRs to judge',
  too_few_reviews: 'Too few reviews to judge',
  too_few_merged_prs: 'Too few merged PRs to judge',
  small_team: 'Team too small to judge',
  no_progress_list: 'This project is not tracked against a SOW',
}

/** Reasons arrive as snake_case keys or as full sentences. */
function reasonText(reason: string) {
  if (REASONS[reason]) return REASONS[reason]
  return /^[a-z0-9_]+$/.test(reason) ? humanize(reason) : reason
}

function weightPercent(weight: number) {
  return Math.round(weight <= 1 ? weight * 100 : weight)
}

function formatMeasure(measure: Measure) {
  if (measure.value === null) return 'No data'
  const spec = MEASURES[measure.key]
  const value = measure.value
  switch (spec?.format) {
    case 'share':
      return wholePercent.format(value)
    case 'hours':
      return value >= 48 ? `${oneDecimal.format(value / 24)} days` : `${oneDecimal.format(value)} h`
    case 'days':
      return `${oneDecimal.format(value)} ${value === 1 ? 'day' : 'days'}`
    case 'count': {
      const n = Math.round(value)
      if (!spec.unit) return String(n)
      return `${n} ${n === 1 ? spec.unit.replace(/s$/, '') : spec.unit}`
    }
    case 'ratio':
      return twoDecimals.format(value)
    default:
      return twoDecimals.format(value)
  }
}

function worstBand(measures: Measure[]): Band | null {
  const bands = measures.map((m) => m.band).filter((b): b is Band => b !== null)
  if (bands.includes('off_track')) return 'off_track'
  if (bands.includes('at_risk')) return 'at_risk'
  return bands.length ? 'on_track' : null
}

function tone(status: string | null) {
  return status === 'on_track'
    ? 'good'
    : status === 'at_risk'
      ? 'watch'
      : status === 'off_track'
        ? 'bad'
        : 'none'
}

function ScoreRing({ score, status }: { score: number | null; status: string }) {
  const radius = 34
  const circumference = 2 * Math.PI * radius
  const filled = score === null ? 0 : (Math.max(0, Math.min(100, score)) / 100) * circumference
  return (
    <div className={`health-ring tone-${tone(status)}`}>
      <svg viewBox="0 0 80 80" aria-hidden="true">
        <circle className="health-ring-track" cx="40" cy="40" r={radius} />
        <circle
          className="health-ring-fill"
          cx="40"
          cy="40"
          r={radius}
          strokeDasharray={`${filled} ${circumference}`}
          transform="rotate(-90 40 40)"
        />
      </svg>
      <span className="health-ring-value">
        {score === null ? '—' : Math.round(score)}
        <small>/ 100</small>
      </span>
    </div>
  )
}

/** Say why a project has no score when the reason is a missing input, not thin data. */
function healthLabel(health: ProjectHealthData) {
  if (health.score === null) {
    const reasons = new Set(health.dimensions.map((dimension) => dimension.missingReason))
    if (reasons.has('no_repository')) return 'No Gitea repository linked'
    if (reasons.has('no_sow')) return 'No SOW yet'
    if (!hasProgressList(health)) return 'No progress list'
  }
  return STATUS_LABELS[health.status] ?? health.status
}

export function HealthTile({ health }: { health: ProjectHealthData }) {
  return (
    <div className="health-tile">
      <div className="health-summary">
        <ScoreRing score={health.score} status={health.status} />
        <div className="health-summary-text">
          <span className={`health-pill tone-${tone(health.status)}`}>{healthLabel(health)}</span>
          <p className="health-week">Week of {shortDate.format(new Date(health.reportingWeek))}</p>
          <div className="health-coverage" title="Share of the health rubric that has data">
            <span>Rubric coverage</span>
            <strong>{percent.format(health.coverage)}</strong>
            <span className="health-coverage-track" aria-hidden="true">
              <span style={{ width: `${Math.round(health.coverage * 100)}%` }} />
            </span>
          </div>
          {health.status === 'insufficient_data' && hasProgressList(health) && (
            <p className="health-hint">A score appears when at least 60% of the rubric has data.</p>
          )}
        </div>
      </div>

      <ul className="health-dimensions" aria-label="Health by dimension">
        {health.dimensions.map((dimension) => {
          const band = worstBand(dimension.measures)
          const needsAttention = band === 'at_risk' || band === 'off_track'
          return (
            <li key={dimension.key}>
              <details open={needsAttention}>
                <summary>
                  <ChevronRight className="health-chevron" size={15} aria-hidden="true" />
                  <span className="health-dimension-name">
                    {DIMENSION_LABELS[dimension.key] ?? humanize(dimension.key)}
                    <small>{weightPercent(dimension.weight)}% weight</small>
                  </span>
                  <span className="health-bar" aria-hidden="true">
                    <span
                      className={`tone-${tone(band)}`}
                      style={{ width: `${dimension.score ?? 0}%` }}
                    />
                  </span>
                  <span className="health-dimension-score">
                    {dimension.score === null ? '—' : Math.round(dimension.score)}
                  </span>
                  <span
                    className={`health-dot tone-${tone(band)}`}
                    title={band ? STATUS_LABELS[band] : 'No band'}
                  />
                </summary>
                <div className="health-measures">
                  {DIMENSION_HINTS[dimension.key] && (
                    <p className="health-hint">{DIMENSION_HINTS[dimension.key]}</p>
                  )}
                  {dimension.missingReason && (
                    <p className="health-hint">Not scored: {reasonText(dimension.missingReason)}</p>
                  )}
                  <dl>
                    {dimension.measures.map((measure) => {
                      const muted =
                        measure.direction === 'context' ||
                        measure.direction === 'unavailable' ||
                        measure.value === null
                      return (
                        <div key={measure.key} className={muted ? 'is-muted' : undefined}>
                          <dt>
                            {MEASURES[measure.key]?.label ?? humanize(measure.key)}
                            {measure.skippedReason && (
                              <small>{reasonText(measure.skippedReason)}</small>
                            )}
                          </dt>
                          <dd>
                            <span>{formatMeasure(measure)}</span>
                            {measure.band ? (
                              <span className={`health-tag tone-${tone(measure.band)}`}>
                                {STATUS_LABELS[measure.band]}
                              </span>
                            ) : (
                              <span className="health-tag tone-none">
                                {measure.direction === 'context' ? 'Context' : 'Not scored'}
                              </span>
                            )}
                          </dd>
                        </div>
                      )
                    })}
                  </dl>
                </div>
              </details>
            </li>
          )
        })}
      </ul>
    </div>
  )
}
