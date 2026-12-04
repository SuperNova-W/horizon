import { array, boolean, date, number, object, oneOf, string } from './parse'

const path = '/api/v1/projects'

function requiredNullable<T>(parse: (value: unknown) => T) {
  return (value: unknown): T | null => {
    if (value === undefined) throw new Error('Invalid API response')
    if (value === null) return null
    try {
      return parse(value)
    } catch {
      throw new Error('Invalid API response')
    }
  }
}
export type ProjectSelection = { season?: string; run: string }

function ratio(value: unknown) {
  const parsed = number(value)
  if (parsed < 0 || parsed > 1) throw new Error('Invalid API response')
  return parsed
}

function count(value: unknown) {
  const parsed = number(value)
  if (!Number.isInteger(parsed) || parsed < 0) throw new Error('Invalid API response')
  return parsed
}

function positiveCount(value: unknown) {
  const parsed = count(value)
  if (parsed < 1) throw new Error('Invalid API response')
  return parsed
}

function query(parameters: Record<string, string | number | undefined>) {
  const values = Object.fromEntries(
    Object.entries(parameters).filter(
      (entry): entry is [string, string | number] => entry[1] !== undefined,
    ),
  )
  return new URLSearchParams(
    Object.fromEntries(Object.entries(values).map(([key, value]) => [key, String(value)])),
  ).toString()
}

function parseMeta(value: unknown) {
  const meta = object(value)
  return {
    runId: string(meta.runId),
    asOf: date(meta.asOf),
    publishedAt: date(meta.publishedAt),
    isFinal: boolean(meta.isFinal),
    stale: boolean(meta.stale),
  }
}

function publication<T>(parse: (value: unknown) => T) {
  return (value: unknown) => {
    const envelope = object(value)
    const meta = parseMeta(envelope.meta)
    const data = parse(envelope.data)
    const publicationData = object(data)
    const detail = 'detail' in publicationData ? object(publicationData.detail) : publicationData
    if (
      ('runId' in detail && detail.runId !== meta.runId) ||
      ('asOf' in detail && Date.parse(string(detail.asOf)) !== Date.parse(meta.asOf))
    )
      throw new Error('Invalid API response')
    return { meta, data }
  }
}

function parseRiskCounts(value: unknown) {
  const counts = object(value)
  return {
    info: count(counts.info),
    warning: count(counts.warning),
    critical: count(counts.critical),
  }
}

function parseSummary(value: unknown) {
  const summary = object(value)
  return {
    projectPk: string(summary.projectPk),
    friendlyName: string(summary.friendlyName),
    windowStart: date(summary.windowStart),
    windowEnd: date(summary.windowEnd),
    hasSow: boolean(summary.hasSow),
    tasksTotal: count(summary.tasksTotal),
    tasksDue: count(summary.tasksDue),
    tasksDone: count(summary.tasksDone),
    tasksPartial: count(summary.tasksPartial),
    tasksOverdue: count(summary.tasksOverdue),
    percentComplete: ratio(summary.percentComplete),
    riskCounts: parseRiskCounts(summary.riskCounts),
  }
}

export type ProjectSummary = ReturnType<typeof parseSummary>
export type ProjectMeta = ReturnType<typeof parseMeta>
export type RiskFlag = ReturnType<typeof parseRisk>
export type Finding = ReturnType<typeof parseFinding>

function parseMetricSeries(value: unknown) {
  const metrics = object(value)
  const weeks = array(metrics.weeks, date)
  const series = Object.fromEntries(
    Object.entries(object(metrics.series)).map(([key, values]) => {
      const points = array(values, requiredNullable(number))
      if (points.length !== weeks.length) throw new Error('Invalid API response')
      return [key, points]
    }),
  ) as Record<string, (number | null)[]>
  const labels = Object.fromEntries(
    Object.entries(object(metrics.labels)).map(([key, label]) => [key, string(label)]),
  )
  const units = Object.fromEntries(
    Object.entries(object(metrics.units)).map(([key, unit]) => [key, string(unit)]),
  )
  if (
    Object.keys(series).length !== Object.keys(labels).length ||
    Object.keys(series).length !== Object.keys(units).length ||
    Object.keys(series).some((key) => !(key in labels) || !(key in units))
  )
    throw new Error('Invalid API response')
  return { weeks, series, labels, units }
}

function parseOwnership(value: unknown) {
  const ownership = object(value)
  return {
    busFactor50: requiredNullable(count)(ownership.busFactor50),
    topOwnerShare: requiredNullable(ratio)(ownership.topOwnerShare),
    activeContributors: requiredNullable(count)(ownership.activeContributors),
    teamSizeEngineering: count(ownership.teamSizeEngineering),
    unresolvedIdentityShare: requiredNullable(ratio)(ownership.unresolvedIdentityShare),
  }
}

function parseHealthMeasure(value: unknown) {
  const measure = object(value)
  return {
    key: string(measure.key),
    direction: oneOf(measure.direction, ['higher', 'lower', 'context', 'unavailable']),
    value: requiredNullable(number)(measure.value),
    band: requiredNullable((item) => oneOf(item, ['on_track', 'at_risk', 'off_track']))(
      measure.band,
    ),
    score: requiredNullable(number)(measure.score),
    skippedReason: requiredNullable(string)(measure.skippedReason),
  }
}

function parseHealthDimension(value: unknown) {
  const dimension = object(value)
  return {
    key: string(dimension.key),
    weight: number(dimension.weight),
    score: requiredNullable(number)(dimension.score),
    missingReason: requiredNullable(string)(dimension.missingReason),
    measures: array(dimension.measures, parseHealthMeasure),
  }
}

function parseHealth(value: unknown) {
  const health = object(value)
  return {
    rubricVersion: string(health.rubricVersion),
    reportingWeek: date(health.reportingWeek),
    score: requiredNullable(number)(health.score),
    status: oneOf(health.status, ['on_track', 'at_risk', 'off_track', 'insufficient_data']),
    coverage: ratio(health.coverage),
    dimensions: array(health.dimensions, parseHealthDimension),
  }
}

function parseRisk(value: unknown) {
  const risk = object(value)
  return {
    key: string(risk.key),
    severity: oneOf(risk.severity, ['info', 'warning', 'critical']),
    message: string(risk.message),
    evidence: object(risk.evidence),
  }
}

function parseFinding(value: unknown) {
  const finding = object(value)
  return {
    findingId: string(finding.findingId),
    type: oneOf(finding.type, [
      'milestone_risk',
      'uncovered_scope',
      'unplanned_work',
      'evidence_gap',
      'other',
    ]),
    severity: oneOf(finding.severity, ['info', 'warning', 'critical']),
    summary: string(finding.summary),
    taskKeys: array(finding.taskKeys, string),
    prRefs: array(finding.prRefs, (value) => {
      const pr = object(value)
      return { repository: string(pr.repository), number: positiveCount(pr.number) }
    }),
    reviewStatus: oneOf(finding.reviewStatus, ['open', 'accepted', 'dismissed']),
  }
}

function parseDetail(value: unknown) {
  const result = object(value)
  const detail = object(result.detail)
  return {
    summary: parseSummary(result.summary),
    detail: {
      runId: string(detail.runId),
      asOf: date(detail.asOf),
      projectPk: string(detail.projectPk),
      friendlyName: string(detail.friendlyName),
      metrics: parseMetricSeries(detail.metrics),
      ownership: parseOwnership(detail.ownership),
      health: parseHealth(detail.health),
      riskFlags: array(detail.riskFlags, parseRisk),
      findings: array(detail.findings, parseFinding),
    },
  }
}

function parseAppliedOverride(value: unknown) {
  const override = object(value)
  return {
    completion: requiredNullable((item) => oneOf(item, ['done', 'partial', 'not_done']))(
      override.completion,
    ),
    reason: requiredNullable(string)(override.reason),
    setBy: requiredNullable(string)(override.setBy),
    setAt: requiredNullable(date)(override.setAt),
  }
}

function parsePendingOverride(value: unknown) {
  const override = object(value)
  return {
    completion: requiredNullable((item) => oneOf(item, ['done', 'partial', 'not_done']))(
      override.completion,
    ),
    ownerPks: requiredNullable((item) => array(item, string))(override.ownerPks),
    reason: requiredNullable(string)(override.reason),
    setAt: date(override.setAt),
  }
}

function parseTask(value: unknown) {
  const task = object(value)
  return {
    taskId: string(task.taskId),
    taskKey: string(task.taskKey),
    title: string(task.title),
    description: requiredNullable(string)(task.description),
    acceptanceCriteria: string(task.acceptanceCriteria),
    milestone: requiredNullable(string)(task.milestone),
    dueDate: requiredNullable(date)(task.dueDate),
    dueDateSource: oneOf(task.dueDateSource, ['stated', 'inferred', 'recommended', 'none']),
    sourceRef: requiredNullable(string)(task.sourceRef),
    timelineStatus: oneOf(task.timelineStatus, ['done', 'in_progress', 'not_started', 'overdue']),
    completion: requiredNullable((item) => oneOf(item, ['done', 'partial', 'not_done']))(
      task.completion,
    ),
    evidenceState: oneOf(task.evidenceState, ['supported', 'uncertain', 'none']),
    completedAt: requiredNullable(date)(task.completedAt),
    owners: array(task.owners, (value) => {
      const owner = object(value)
      return { userPk: string(owner.userPk), name: string(owner.name) }
    }),
    matchedPrs: array(task.matchedPrs, (value) => {
      const pr = object(value)
      return {
        repository: string(pr.repository),
        number: positiveCount(pr.number),
        title: string(pr.title),
        url: string(pr.url),
        merged: boolean(pr.merged),
        mergedAt: requiredNullable(date)(pr.mergedAt),
        confidence: oneOf(pr.confidence, ['high', 'medium', 'low']),
        reason: string(pr.reason),
      }
    }),
    override: requiredNullable(parseAppliedOverride)(task.override),
    pendingOverride: requiredNullable(parsePendingOverride)(task.pendingOverride),
  }
}

export type SowTask = ReturnType<typeof parseTask>

function parseSow(value: unknown) {
  const sow = object(value)
  return {
    sowId: string(sow.sowId),
    fileName: string(sow.fileName),
    uploadedAt: date(sow.uploadedAt),
  }
}

function parseTimeline(value: unknown) {
  const document = object(value)
  const progress = object(document.progress)
  const tasks = array(document.tasks, parseTask)
  const taskIds = tasks.map((task) => task.taskId)
  if (taskIds.length !== new Set(taskIds).size) throw new Error('Invalid API response')
  return {
    runId: string(document.runId),
    asOf: date(document.asOf),
    projectPk: string(document.projectPk),
    sow: requiredNullable(parseSow)(document.sow),
    progress: {
      total: count(progress.total),
      done: count(progress.done),
      partial: count(progress.partial),
      notStarted: count(progress.notStarted),
      overdue: count(progress.overdue),
      percentComplete: ratio(progress.percentComplete),
    },
    tasks,
  }
}

export type SowTimelineDocument = ReturnType<typeof parseTimeline>

function parseHistory(value: unknown) {
  const point = object(value)
  return {
    runId: string(point.runId),
    asOf: date(point.asOf),
    percentComplete: ratio(point.percentComplete),
    tasksOverdue: count(point.tasksOverdue),
    riskCounts: parseRiskCounts(point.riskCounts),
  }
}

function paginated<T>(parse: (value: unknown) => T) {
  return (value: unknown) => {
    const envelope = object(value)
    const page = object(envelope.page)
    return {
      meta: parseMeta(envelope.meta),
      data: array(envelope.data, parse),
      page: { limit: count(page.limit), offset: count(page.offset), total: count(page.total) },
    }
  }
}

export const projectOperations = {
  list: (selection: ProjectSelection, limit = 50, offset = 0) => ({
    path: `${path}?${query({ ...selection, limit, offset })}`,
    parse: paginated(parseSummary),
  }),
  detail: (projectPk: string, selection: ProjectSelection) => ({
    path: `${path}/${encodeURIComponent(projectPk)}?${query(selection)}`,
    parse: publication(parseDetail),
  }),
  timeline: (projectPk: string, selection: ProjectSelection) => ({
    path: `${path}/${encodeURIComponent(projectPk)}/sow-timeline?${query(selection)}`,
    parse: publication(parseTimeline),
  }),
  history: (projectPk: string, season: string | undefined, limit = 50, offset = 0) => ({
    path: `${path}/${encodeURIComponent(projectPk)}/history?${query({ season, limit, offset })}`,
    parse: paginated(parseHistory),
  }),
}
