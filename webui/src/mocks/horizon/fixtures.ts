import { ReadApiError, type HorizonReadClient } from '../../api/client'
import type { ProjectMeta, ProjectSummary, SowTask } from '../../api/contracts/projects'
type RankingRun = {
  runId: string
  asOf: string
  isFinal: boolean
  rubricVersion: string
  stale: boolean
}
type RankingRow = {
  userPk: string; name: string; projectPk: string; projectName: string
  role: 'engineer' | 'tech_lead'; comparisonGroup: string; comparisonGroupLabel: string | null
  status: 'ranked' | 'insufficient_data' | 'group_too_small'; overallScore: number | null
  coverage: number; rankInGroup: number | null; rankedInGroup: number
  buckets: { key: string; label: string | null; score: number | null; weight: number }[]
}
import type { MemberDocument } from '../../api/contracts/member'

import type { PortfolioProject, PortfolioSnapshot } from '../../api/contracts/provisional/portfolio'

const latencyMs = 280
const hour = 60 * 60 * 1000
const clock = new Date()
const year = clock.getUTCFullYear()
const currentSeason = `${clock.getUTCMonth() < 6 ? 'SPRING' : 'FALL'}-${year}`
const otherSeason = `${currentSeason.startsWith('FALL') ? 'SPRING' : 'FALL'}-${year}`

function fixtureFor(season: string) {
  const current = season === currentSeason
  const date = (days: number) =>
    new Date(clock.getTime() + (days - (current ? 0 : 210)) * 24 * hour).toISOString().slice(0, 10)
  const runs = Array.from({ length: 6 }, (_, index): RankingRun => ({
    runId: `8734931c-8aab-47be-9918-4e7dea80${current ? '0' : '1'}00${index}`,
    asOf: `${date(-7 * index - 1)}T12:00:00Z`,
    isFinal: index === (current ? 2 : 0),
    rubricVersion: 'v1',
    stale: !current || index > 1,
  }))
  const projects = [
    { projectPk: 'beacon', friendlyName: 'Project Beacon', hasSow: true },
    { projectPk: 'atlas', friendlyName: 'Project Atlas', hasSow: false },
    { projectPk: 'meridian', friendlyName: 'Project Meridian', hasSow: true },
    { projectPk: 'orchard', friendlyName: 'Project Orchard', hasSow: false },
    { projectPk: 'signal', friendlyName: 'Project Signal', hasSow: false },
    { projectPk: 'trellis', friendlyName: 'Project Trellis', hasSow: false },
  ]
  const ranks = [
    [0, 'member-a', 'Avery Example', 'engineer', 'ranked', 1, 92, 0.94],
    [0, 'member-b', 'Morgan Example', 'engineer', 'ranked', 2, 82, 0.87],
    [0, 'member-c', 'Jordan Example', 'engineer', 'group_too_small', null, null, 0.7],
    [1, 'member-a', 'Avery Example', 'engineer', 'insufficient_data', null, null, 0.3],
    [1, 'member-d', 'Casey Example', 'engineer', 'ranked', 1, 78, 0.78],
    [2, 'member-e', 'Riley Example', 'engineer', 'ranked', 1, 87, 0.9],
    [2, 'member-f', 'Quinn Example', 'engineer', 'ranked', 2, 75, 0.79],
    [0, 'lead-a', 'Cameron Example', 'tech_lead', 'ranked', 1, 90, 0.95],
    [2, 'lead-b', 'Skyler Example', 'tech_lead', 'ranked', 2, 84, 0.86],
  ] as const
  function rows(run: RankingRun): RankingRow[] {
    return ranks.map(([index, userPk, name, role, status, rankInGroup, score, coverage]) => {
      const project = projects[index]!
      const engineer = role === 'engineer'
      const overallScore = score === null ? null : score - runs.indexOf(run) * 2
      return {
        userPk,
        name,
        projectPk: project.projectPk,
        projectName: project.friendlyName,
        role,
        comparisonGroup: engineer ? project.projectPk : 'club',
        comparisonGroupLabel: engineer ? project.friendlyName : 'App Dev',
        overallScore,
        coverage,
        status,
        rankInGroup,
        rankedInGroup: 2,
        buckets: (engineer
          ? [
              'code_ownership',
              'delivery',
              'consistency',
              'review_collaboration',
              'peer_ratings',
              'club_engagement',
            ]
          : [
              'team_delivery',
              'review_unblocking',
              'leadership_ratings',
              'team_consistency',
              'own_code',
              'club_engagement',
            ]
        ).map((key, index) => ({
          key,
          label: null,
          weight: [0.3, 0.2, 0.15, 0.15, 0.1, 0.1][index]!,
          score: overallScore === null ? null : overallScore - index,
        })),
      }
    })
  }
  function summary(project: (typeof projects)[number], run: RankingRun): ProjectSummary {
    const done = project.hasSow ? Math.max(0, 5 - runs.indexOf(run)) : 0
    return {
      ...project,
      windowStart: date(-85),
      windowEnd: date(27),
      tasksTotal: project.hasSow ? 12 : 0,
      tasksDue: project.hasSow ? 7 : 0,
      tasksDone: done,
      tasksPartial: project.hasSow ? 2 : 0,
      tasksOverdue: project.hasSow ? 2 : 0,
      percentComplete: done / 12,
      riskCounts: project.hasSow ? { info: 0, warning: 2, critical: 0 } : { info: 0, warning: 0, critical: 0 },
    }
  }
  const pr = {
    number: 16,
    url: 'https://git.example.com/demo/beacon/pulls/16',
    repository: 'beacon',
    title: 'Add release documentation',
    merged: true,
    mergedAt: date(-27) + 'T12:00:00Z',
    confidence: 'high' as const,
    reason: 'Includes the published release guide.',
  }
  const taskSpecs = [
    ['Kickoff and acceptance criteria', -32, 'done'],
    ['Publish the release guide', -27, 'done'],
    ['Configure preview builds', -22, 'done'],
    ['Verify account settings', -16, 'done'],
    ['Complete navigation QA', -12, 'done'],
    ['Review keyboard interactions', -8, 'overdue'],
    ['Finish stakeholder handoff', -3, 'overdue'],
    ['Test mobile sign-in', 2, 'in_progress'],
    ['Document the support workflow', 6, 'in_progress'],
    ['Confirm launch checklist', 12, 'not_started'],
    ['Collect pilot feedback', 20, 'not_started'],
    ['Archive pilot notes', null, 'not_started'],
  ] as const satisfies ReadonlyArray<readonly [string, number | null, SowTask['timelineStatus']]>
  const timelineTasks = taskSpecs.map(([title, due, timelineStatus], index) => ({
    taskId: `sow-task-${index + 1}`,
    taskKey: `SOW-${index + 1}`,
    title,
    dueDate: due === null ? null : date(due),
    timelineStatus,
    owners: index === 11 ? [] : [{ userPk: index % 2 ? 'member-a' : 'member-b', name: index % 2 ? 'Avery Example' : 'Morgan Example' }],
    milestone: null,
    dueDateSource: due === null ? 'none' : 'stated',
    completion: timelineStatus === 'done' ? 'done' : timelineStatus === 'in_progress' ? 'partial' : 'not_done',
    evidenceState: timelineStatus === 'done' ? 'supported' : 'none',
    completedAt: timelineStatus === 'done' ? date(-22) + 'T12:00:00Z' : null,
    description: title + ' and record the result in the project notes.',
    acceptanceCriteria: 'The project lead reviews the published result.',
    sourceRef: `Section ${index + 1}`,
    matchedPrs: index === 1 ? [pr] : [],
    override:
      index === 1
        ? { completion: 'done', reason: 'Verified by the project lead.', setBy: 'member-a', setAt: date(-22) + 'T12:00:00Z' }
        : null,
    pendingOverride:
      index === 6
        ? { completion: 'partial', ownerPks: null, reason: 'Handoff review has started.', setAt: date(0) + 'T12:00:00Z' }
        : null,
  }))
  function member(row: RankingRow, run: RankingRun): MemberDocument {
    const scored = row.status === 'ranked'
    return {
      rankingRunId: run.runId,
      asOf: run.asOf,
      rubricVersion: run.rubricVersion,
      member: { userPk: row.userPk, name: row.name, role: row.role, roleTitle: null, projectPk: row.projectPk, projectName: row.projectName },
      overall: {
        score: row.overallScore,
        rankInGroup: row.rankInGroup,
        rankedInGroup: row.rankedInGroup,
        comparisonGroup: row.comparisonGroup,
        comparisonGroupLabel: row.comparisonGroupLabel!,
        coverage: row.coverage,
        status: row.status,
      },
      explanation: {
        generated: scored,
        summary: scored
          ? 'The published evidence shows steady delivery and consistent code ownership.'
          : 'The available evidence covers part of the rubric.',
        model: scored ? 'fixture' : 'automatic',
        dataGaps: ['no_review_requests'],
      },
      buckets: [
        {
          key: 'delivery',
          label: 'Delivery against the SOW',
          weight: 0.2,
          score: scored ? 86 : null,
          metricCoverage: scored ? 0.8 : 0.25,
          note: 'Based on verified task matches.',
          metrics: [
            {
              key: 'on_time_rate', direction: 'higher_is_better', share: 0.5, groupSize: scored ? 2 : 0,
              label: 'On-time completion',
              rawValue: scored ? 0.75 : null,
              unit: 'ratio',
              percentile: scored ? 84 : null,
              missingReason: scored ? null : 'no_sow',
              evidence: scored ? { pr_refs: [{ organization: 'demo', repository: 'beacon', number: pr.number, url: pr.url }], task_keys: ['SOW-2'] } : {},
            },
          ],
        },
        {
          key: 'review_collaboration',
          label: 'Review and collaboration',
          weight: 0.15,
          score: null,
          metricCoverage: 0,
          note: null,
          metrics: [
            {
              key: 'review_turnaround_hours', direction: 'lower_is_better', share: 0.5, groupSize: null,
              label: 'Review turnaround',
              unit: 'hours',
              rawValue: null,
              percentile: null,
              missingReason: 'no_review_requests',
              evidence: {},
            },
          ],
        },
      ],
      history: [...runs].reverse().map((run) => {
        const published = rows(run).find(
          (item) => item.userPk === row.userPk && item.projectPk === row.projectPk,
        )!
        return {
          rankingRunId: run.runId,
          asOf: run.asOf,
          status: published.status,
          overallScore: published.overallScore,
          rankInGroup: published.rankInGroup,
        }
      }),
    }
  }
  const portfolio = [
    [
      'northstar',
      'Northstar Studio',
      'watch',
      'Two handoff tasks are awaiting review.',
      4,
      6,
      1.5,
      9,
      2,
      11,
    ],
    [
      'northstar',
      'Northstar Studio',
      'insufficient',
      'Initial reporting is still being collected.',
      null,
      2,
      null,
      3,
      1,
      4,
    ],
    [
      'fieldwork',
      'Fieldwork Labs',
      'clear',
      'Release milestones are on schedule.',
      5,
      3,
      0.8,
      4,
      1,
      7,
    ],
    [
      'fieldwork',
      'Fieldwork Labs',
      'risk',
      'The integration review is overdue.',
      3,
      8,
      3.2,
      14,
      4,
      15,
    ],
    [
      'common-ground',
      'Common Ground',
      'clear',
      'The pilot is ready for its next review.',
      5,
      2,
      1,
      2,
      0,
      5,
    ],
    [
      'common-ground',
      'Common Ground',
      'watch',
      'The team is working through a review backlog.',
      4,
      5,
      2.4,
      7,
      3,
      9,
    ],
  ] as const satisfies ReadonlyArray<
    readonly [
      string,
      string,
      PortfolioProject['status'],
      string,
      number | null,
      number,
      number | null,
      number,
      number,
      number,
    ]
  >
  function portfolioSnapshot(run: RankingRun): PortfolioSnapshot {
    const age = runs.indexOf(run)
    return {
      snapshotId: run.runId,
      snapshots: runs.map((entry) => ({
        id: entry.runId,
        label: new Intl.DateTimeFormat(undefined, {
          dateStyle: 'medium',
          timeZone: 'UTC',
        }).format(new Date(entry.asOf)),
      })),
      publication: {
        state: run.stale ? 'stale' : 'current',
        publishedAt: run.asOf,
        sourceAsOf: run.asOf,
        publicationId: run.runId,
        runId: run.runId,
      },
      projects: portfolio.map(
        (
          [
            companyId,
            company,
            status,
            summary,
            activityDays,
            openPrs,
            reviewLatencyDays,
            oldestPrDays,
            branchesAhead,
            openIssues,
          ],
          index,
        ) => ({
          id: projects[index]!.projectPk,
          name: projects[index]!.friendlyName,
          companyId,
          company,
          semester: season,
          status: age > 0 && index === 0 ? 'risk' : status,
          summary,
          concerns: status === 'watch' || status === 'risk' ? [summary] : [],
          activityDays,
          openPrs: openPrs + age,
          reviewLatencyDays,
          oldestPrDays: oldestPrDays + age,
          branchesAhead,
          openIssues: openIssues + age,
        }),
      ),
      changes:
        age === 0
          ? [
              'Project Beacon closed three pull requests and moved from At Risk to Watch.',
              'Project Meridian completed its release review.',
              'Project Signal cleared its oldest open pull request.',
            ]
          : [
              'Project Orchard flagged an overdue integration review.',
              'Project Atlas began collecting weekly activity.',
            ],
    }
  }
  return (url: URL) => {
    const selection = url.searchParams.get('run') || url.searchParams.get('snapshot') || 'current'
    const run = ['current', 'latest'].includes(selection)
      ? runs[0]
      : runs.find((entry) => (selection === 'final' ? entry.isFinal : entry.runId === selection))
    if (!run) return undefined
    if (url.pathname === '/mock/portfolio') return portfolioSnapshot(run)
    const meta: ProjectMeta = {
      runId: run.runId,
      asOf: run.asOf,
      publishedAt: run.asOf,
      isFinal: false,
      stale: run.stale,
    }
    if (url.pathname === '/api/v1/rankings/runs')
      return { data: runs.map((entry, index) => ({
        runId: entry.runId, asOf: entry.asOf, isFinal: entry.isFinal, isCurrent: index === 0,
      })) }
    if (url.pathname === '/api/v1/rankings') {
      const role = url.searchParams.get('role') ?? 'engineer'
      const project = role === 'engineer' ? url.searchParams.get('projectPk') : null
      const matches = rows(run).filter(
        (item) => item.role === role && (!project || project === item.projectPk),
      )
      const limit = Number(url.searchParams.get('limit') ?? 50)
      const offset = Number(url.searchParams.get('offset') ?? 0)
      return {
        meta: { runId: run.runId, asOf: run.asOf, publishedAt: run.asOf, isFinal: run.isFinal, stale: run.stale },
        page: { limit, offset, total: matches.length },
        data: matches.slice(offset, offset + limit).map((row) => ({
          userPk: row.userPk, name: row.name, projectPk: row.projectPk, projectName: row.projectName,
          role: row.role, comparisonGroup: row.comparisonGroup,
          comparisonGroupLabel: row.comparisonGroupLabel, status: row.status,
          overallScore: row.overallScore, coverage: row.coverage, rankInGroup: row.rankInGroup,
          rankedInGroup: row.rankedInGroup, tenureSemesters: 1,
          bucketScores: Object.fromEntries(row.buckets.map((bucket) => [bucket.key, bucket.score])),
        })),
      }
    }
    if (url.pathname.startsWith('/api/v1/rankings/members/')) {
      const key = decodeURIComponent(url.pathname.split('/').at(-1)!)
      const data = rows(run)
        .filter((row) => row.userPk === key)
        .map((row) => member(row, run))
      return data.length ? { meta: { runId: run.runId, asOf: run.asOf, publishedAt: run.asOf, isFinal: run.isFinal, stale: run.stale }, data } : undefined
    }
    if (url.pathname === '/api/v1/projects') {
      const rows = projects.map((project) => summary(project, run))
      const limit = Number(url.searchParams.get('limit') ?? 50)
      const offset = Number(url.searchParams.get('offset') ?? 0)
      return { meta, page: { limit, offset, total: rows.length }, data: rows.slice(offset, offset + limit) }
    }
    const match = /^\/api\/v1\/projects\/([^/]+)(?:\/(history|sow-timeline))?$/.exec(url.pathname)
    const project = projects.find((item) => item.projectPk === match?.[1])
    if (!project) return undefined
    const projectSummary = summary(project, run)
    if (match?.[2] === 'history') {
      const rows = [...runs].reverse().map((publication) => ({
        runId: publication.runId,
        asOf: publication.asOf,
        percentComplete: summary(project, publication).percentComplete,
        tasksOverdue: summary(project, publication).tasksOverdue,
        riskCounts: summary(project, publication).riskCounts,
      }))
      const limit = Number(url.searchParams.get('limit') ?? 50)
      const offset = Number(url.searchParams.get('offset') ?? 0)
      return { meta, page: { limit, offset, total: rows.length }, data: rows.slice(offset, offset + limit) }
    }
    if (match?.[2] === 'sow-timeline') {
      const asOf = run.asOf
      return {
        meta,
        data: {
          runId: run.runId,
          asOf,
          projectPk: project.projectPk,
          sow: project.hasSow
            ? { sowId: `sow-${project.projectPk}`, fileName: `${project.friendlyName} delivery plan.pdf`, uploadedAt: asOf }
            : null,
          progress: {
            percentComplete: projectSummary.percentComplete,
            done: projectSummary.tasksDone,
            total: projectSummary.tasksTotal,
            partial: projectSummary.tasksPartial,
            notStarted: Math.max(0, projectSummary.tasksTotal - projectSummary.tasksDone - projectSummary.tasksPartial),
            overdue: projectSummary.tasksOverdue,
          },
          tasks: project.hasSow ? timelineTasks : [],
        },
      }
    }
    return {
      meta,
      data: {
        summary: projectSummary,
        detail: {
          runId: run.runId,
          asOf: run.asOf,
          projectPk: project.projectPk,
          friendlyName: project.friendlyName,
          metrics: {
            weeks: Array.from({ length: 12 }, (_, index) => date((index - 11) * 7)),
            series: {
              prs_merged: Array.from({ length: 12 }, (_, index) => [2, 4, 3, 5, 4, 6][index % 6]!),
              median_time_to_first_review_hours: Array.from({ length: 12 }, (_, index) => 21 - index),
              median_open_pr_age_days: Array.from({ length: 12 }, (_, index) => index === 7 ? null : 30 - index),
            },
            labels: {
              prs_merged: 'Merged pull requests',
              median_time_to_first_review_hours: 'Median time to first review',
              median_open_pr_age_days: 'Median open pull request age',
            },
            units: {
              prs_merged: 'pull requests',
              median_time_to_first_review_hours: 'hours',
              median_open_pr_age_days: 'days',
            },
          },
          ownership: {
            busFactor50: 2,
            topOwnerShare: 0.6,
            activeContributors: 3,
            teamSizeEngineering: 5,
            unresolvedIdentityShare: null,
          },
          health: {
            rubricVersion: 'project-health-v1',
            reportingWeek: date(0),
            score: project.hasSow ? 78 : null,
            status: project.hasSow ? 'on_track' : 'insufficient_data',
            coverage: project.hasSow ? 0.8 : 0,
            dimensions: [],
          },
          riskFlags: project.hasSow
            ? [
                {
                  key: 'overdue_tasks',
                  severity: 'critical',
                  message: 'Review 3 overdue tasks among 6 tasks due before today.',
                  evidence: {},
                },
                {
                  key: 'review_bottleneck',
                  severity: 'warning',
                  message:
                    'Review the first-response queue because the latest complete weeks measured 52 and 61 hours median against a 48-hour threshold.',
                  evidence: {},
                },
                {
                  key: 'unresolved_identities',
                  severity: 'info',
                  message: 'Review unresolved contributor identities because 18% of eligible activity is unresolved.',
                  evidence: {},
                },
              ]
            : [
                {
                  key: 'no_sow',
                  severity: 'warning',
                  message: 'Upload a statement of work for this project, which has been active for 21 days.',
                  evidence: {},
                },
              ],
          findings: project.hasSow
            ? [
                {
                  findingId: `${project.projectPk}-finding-1`,
                  type: 'milestone_risk',
                  severity: 'warning',
                  summary: 'Review keyboard interactions (SOW-6) passed its target date with no matching PR found, and SOW-7 depends on it.',
                  taskKeys: ['SOW-6', 'SOW-7'],
                  prRefs: [],
                  reviewStatus: 'open',
                },
                {
                  findingId: `${project.projectPk}-finding-2`,
                  type: 'evidence_gap',
                  severity: 'info',
                  summary: 'Test mobile sign-in (SOW-8) has backend support in a merged PR but no frontend work linked yet.',
                  taskKeys: ['SOW-8'],
                  prRefs: [{ repository: 'demo/beacon', number: 14 }],
                  reviewStatus: 'open',
                },
                {
                  findingId: `${project.projectPk}-finding-3`,
                  type: 'unplanned_work',
                  severity: 'info',
                  summary: 'CI and deployment work is not in the SOW; it supports delivery but is unplanned scope.',
                  taskKeys: [],
                  prRefs: [3, 9, 11].map((number) => ({ repository: 'demo/beacon', number })),
                  reviewStatus: 'accepted',
                },
              ]
            : [],
        },
      },
    }
  }
}

const seasons = new Map([currentSeason, otherSeason].map((season) => [season, fixtureFor(season)]))

export const mockSource: HorizonReadClient = {
  accessMode: 'demo',
  scope: 'fictional-fixture:horizon-v1',
  isAvailable: () => true,
  async get(operation, signal) {
    await new Promise<void>((resolve, reject) => {
      signal?.throwIfAborted()
      const cancel = () => {
        clearTimeout(timer)
        reject(signal?.reason)
      }
      const timer = setTimeout(() => {
        signal?.removeEventListener('abort', cancel)
        resolve()
      }, latencyMs)
      signal?.addEventListener('abort', cancel, { once: true })
    })
    const url = new URL(operation.path, 'https://horizon.invalid')
    const value =
      url.pathname === '/api/v1/semesters'
        ? { data: [...seasons.keys()].map((season) => ({
            season, seasonType: season.split('-')[0], seasonYear: Number(season.split('-')[1]),
            domains: ['rankings', 'projects'],
          })) }
        : seasons.get(
            url.searchParams.get('season') ??
              (url.pathname.startsWith('/api/v1/projects') || url.pathname === '/mock/portfolio' ? currentSeason : ''),
          )?.(url)
    if (value === undefined)
      throw new ReadApiError('http', 'No demo publication matches this selection.', 404)
    return operation.parse(value)
  },
}
