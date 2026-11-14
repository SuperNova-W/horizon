import { describe, expect, it } from 'vitest'
import { parseRankings, parseRuns, parseSemesters, rankingsOperation } from './t64'

const response = {
  data: [
    {
      userPk: 'person-1',
      name: 'Example',
      projectPk: 'project-a',
      projectName: 'Alpha',
      role: 'engineer',
      comparisonGroup: 'project:project-a:engineer',
      comparisonGroupLabel: 'Alpha engineers',
      status: 'ranked',
      overallScore: null,
      coverage: 0.5,
      rankInGroup: null,
      rankedInGroup: 0,
      tenureSemesters: 1,
      bucketScores: { delivery: null },
    },
  ],
  meta: {
    runId: 'run-1',
    asOf: '2026-11-06T00:00:00Z',
    publishedAt: '2026-11-07T00:00:00Z',
    isFinal: false,
    stale: false,
  },
  page: { limit: 50, offset: 0, total: 1 },
}

describe('T6.4 published contract adapter', () => {
  it('parses the T6.2 envelope and preserves null overall and bucket scores', () => {
    expect(parseRankings(response).data[0]).toMatchObject({
      overallScore: null,
      bucketScores: { delivery: null },
      rankInGroup: null,
    })
  })
  it('rejects invalid coverage, scores, pagination and season envelopes', () => {
    expect(() =>
      parseRankings({ ...response, data: [{ ...response.data[0], coverage: 1.1 }] }),
    ).toThrow()
    expect(() =>
      parseRankings({
        ...response,
        data: [{ ...response.data[0], bucketScores: { delivery: -1 } }],
      }),
    ).toThrow()
    expect(() =>
      parseRankings({ ...response, page: { limit: 500, offset: 0, total: 1 } }),
    ).toThrow()
    expect(() =>
      parseSemesters({
        data: [{ season: 'FALL-2025', seasonType: 'FALL', seasonYear: 2026, domains: [] }],
      }),
    ).toThrow()
  })
  it('accepts published run options and omits non-engineer project filters', () => {
    expect(
      parseRuns({
        data: [{ runId: 'run-1', asOf: '2026-11-06T00:00:00Z', isFinal: false, isCurrent: true }],
      }),
    ).toHaveLength(1)
    expect(
      rankingsOperation({
        season: 'FALL-2026',
        run: 'current',
        role: 'tech_lead',
        projectPk: 'ignored',
        limit: 50,
        offset: 0,
      }).path,
    ).not.toContain('projectPk')
  })
})
