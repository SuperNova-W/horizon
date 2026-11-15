/// <reference types="node" />
import { readFileSync } from 'node:fs'
import { describe, it, expect } from 'vitest'
import {
  parseRankings,
  parsePublishedMemberResponse,
  parseRuns,
  parseSemesters,
  rankingPublication,
  rankingsOperation,
  shortlistCandidatesOperation,
  publishedMemberOperation,
} from './t62'
import { canUseReadContracts, horizonReadContracts } from '../registry'

describe('T6.2 HTTP alignment without enabling live reads', () => {
  it('keeps the public client contract aligned with generated backend OpenAPI', () => {
    const schema = JSON.parse(readFileSync('../server/openapi.json', 'utf8'))
    // Horizon is open to everyone: no identity endpoint and no security schemes.
    expect(schema.components.schemas.Me).toBeUndefined()
    expect(schema.components.securitySchemes).toBeUndefined()
    expect(schema.paths['/api/v1/semesters']).toBeDefined()
    expect(schema.paths['/api/v1/rankings/runs']).toBeDefined()
    expect(schema.paths['/api/v1/rankings/shortlist-candidates']).toBeDefined()
    expect(schema.paths['/api/v1/rankings/members/{userPk}']).toBeDefined()
    expect(Object.keys(schema.components.schemas.RankingResponse.properties)).toEqual(
      expect.arrayContaining(['data', 'meta', 'page']),
    )
    expect(Object.keys(schema.components.schemas.Metadata.properties)).toEqual(
      expect.arrayContaining(['runId', 'asOf', 'publishedAt', 'isFinal', 'stale']),
    )
    expect(
      schema.paths['/api/v1/rankings'].get.parameters.map((item: { name: string }) => item.name),
    ).toEqual(
      expect.arrayContaining(['season', 'run', 'role', 'projectPk', 'status', 'limit', 'offset']),
    )
  })
  it('uses publication time instead of cache age', () => {
    const run = {
      runId: 'test-run',
      asOf: '2026-10-31T12:00:00Z',
      publishedAt: '2026-10-31T12:00:00Z',
      isFinal: false,
      stale: false,
    }
    expect(rankingPublication(run, Date.parse('2026-11-08T12:00:00Z')).state).toBe('current')
    expect(rankingPublication(run, Date.parse('2026-11-08T12:00:01Z')).state).toBe('stale')
    expect(rankingPublication({ ...run, stale: true }, Date.parse(run.publishedAt)).state).toBe(
      'stale',
    )
  })
})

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
  it('preserves null ranked group counts for unranked members', () => {
    const unranked = {
      ...response,
      data: [{ ...response.data[0], status: 'insufficient_data', overallScore: null, rankInGroup: null, rankedInGroup: null }],
    }
    expect(parseRankings(unranked).data[0]?.rankedInGroup).toBeNull()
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

describe('approved published rankings capability', () => {
  it('enables only the published offset builders while leaving cursor contracts absent', () => {
    expect(canUseReadContracts(horizonReadContracts)).toBe(true)
    expect(horizonReadContracts.publishedRankings).toBeDefined()
    expect(horizonReadContracts.rankings).toBeUndefined()
    const operation = horizonReadContracts.publishedRankings!.rankings({
      season: 'FALL-2026',
      run: 'run-1',
      role: 'engineer',
      projectPk: '',
      limit: 50,
      offset: 0,
    })
    expect(operation.path).toContain('/api/v1/rankings?')
    expect(operation.path).toContain('offset=0')
    expect(operation.path).not.toContain('cursor=')
    expect(horizonReadContracts.publishedRankings!.member('member / one', { season: 'FALL-2026', run: 'run-1' }).path)
      .toContain('/api/v1/rankings/members/member%20%2F%20one?')
  })

  it('parses run selectors separately from published metadata and preserves null metrics', () => {
    expect(
      parseRuns({
        data: [{ runId: 'run-1', asOf: '2026-11-06T00:00:00Z', isFinal: false, isCurrent: true }],
      }),
    ).toEqual([{ runId: 'run-1', asOf: '2026-11-06T00:00:00Z', isFinal: false, isCurrent: true }])
    expect(
      parseRankings({
        data: [
          {
            userPk: 'person',
            name: 'Person',
            projectPk: 'project',
            projectName: 'Project',
            role: 'engineer',
            comparisonGroup: 'group',
            comparisonGroupLabel: 'Group',
            status: 'insufficient_data',
            overallScore: null,
            coverage: 0,
            rankInGroup: null,
            rankedInGroup: 0,
            tenureSemesters: 0,
            bucketScores: { delivery: null },
          },
        ],
        meta: {
          runId: 'run-1',
          asOf: '2026-11-06T00:00:00Z',
          publishedAt: '2026-11-06T00:00:00Z',
          isFinal: false,
          stale: false,
        },
        page: { limit: 50, offset: 0, total: 1 },
      }).data[0]?.bucketScores,
    ).toEqual({ delivery: null })
    expect(
      rankingsOperation({
        season: 'FALL-2026',
        run: 'run-1',
        role: 'engineer',
        projectPk: 'project',
        limit: 50,
        offset: 0,
      }).path,
    ).toContain('projectPk=project')
  })

  it('builds a shortlist request through the same ranking-row parser and published registry', () => {
    const operation = horizonReadContracts.publishedRankings!.shortlistCandidates({
      season: 'FALL-2026',
      run: 'run-1',
      role: '',
      minScore: 72.5,
      minCoverage: 0.65,
      projectPk: 'project / one',
      minTenure: 2,
      limit: 50,
      offset: 50,
    })
    const url = new URL(operation.path, 'https://horizon.test')
    expect(url.pathname).toBe('/api/v1/rankings/shortlist-candidates')
    expect(Object.fromEntries(url.searchParams)).toEqual({
      season: 'FALL-2026', run: 'run-1', minScore: '72.5', minCoverage: '0.65',
      minTenure: '2', limit: '50', offset: '50', projectPk: 'project / one',
    })
    expect(horizonReadContracts.publishedRankings?.shortlistCandidates).toBeDefined()
    expect(shortlistCandidatesOperation({
      season: 'FALL-2026', run: 'run-1', role: 'engineer', minScore: 0,
      minCoverage: 0, projectPk: '', minTenure: 0, limit: 50, offset: 0,
    }).path).toContain('role=engineer')
  })
})

describe('published member document contract', () => {
  const document = {
    rankingRunId: 'ranking-uuid', asOf: '2026-11-06T00:00:00Z', rubricVersion: 'v1',
    member: { userPk: 'person', name: 'Person', role: 'engineer', roleTitle: null, projectPk: 'project-a', projectName: 'Alpha' },
    overall: { status: 'insufficient_data', score: null, coverage: 0.4, rankInGroup: null, rankedInGroup: null, comparisonGroup: 'project-a', comparisonGroupLabel: 'Alpha engineers' },
    buckets: [{ key: 'delivery', label: 'Delivery', weight: 0.2, score: 0, metricCoverage: 0, note: null, metrics: [
      { key: 'work', label: 'Work', unit: 'files', direction: 'higher_is_better', share: 1, rawValue: null, percentile: 0, groupSize: 0, missingReason: null, evidence: {} },
    ] }],
    explanation: null,
    history: [{ rankingRunId: 'older-ranking-uuid', asOf: '2026-10-30T00:00:00Z', status: 'group_too_small', overallScore: null, rankInGroup: null }],
  }
  const envelope = { data: [document], meta: { runId: 'ranking-uuid', asOf: document.asOf, publishedAt: document.asOf, isFinal: false, stale: false } }

  it('parses the exact multi-project member envelope while preserving valid zero and null values', () => {
    expect(parsePublishedMemberResponse(envelope)).toMatchObject({
      data: [{ rankingRunId: 'ranking-uuid', overall: { status: 'insufficient_data', score: null, rankInGroup: null, rankedInGroup: null },
        buckets: [{ score: 0, metrics: [{ percentile: 0, groupSize: 0, rawValue: null, evidence: {} }] }],
        history: [{ rankingRunId: 'older-ranking-uuid', overallScore: null, rankInGroup: null }] }],
      meta: { runId: 'ranking-uuid' },
    })
    expect(publishedMemberOperation('person', { season: 'FALL-2026', run: 'ranking-uuid' }).path).toContain('run=ranking-uuid')
  })

  it('rejects malformed nullable facts, ratios, unsafe enum values and missing response metadata', () => {
    expect(() => parsePublishedMemberResponse({ ...envelope, data: [{ ...document, overall: { ...document.overall, coverage: 1.1 } }] })).toThrow()
    expect(() => parsePublishedMemberResponse({ ...envelope, data: [{ ...document, overall: { ...document.overall, status: 'unranked' } }] })).toThrow()
    expect(() => parsePublishedMemberResponse({ ...envelope, data: [{ ...document, explanation: undefined }] })).toThrow()
    expect(() => parsePublishedMemberResponse({ ...envelope, meta: undefined })).toThrow()
  })

  it('rejects omitted nullable publisher fields while preserving explicit nulls', () => {
    const omit = (value: object, key: string) => Object.fromEntries(Object.entries(value).filter(([name]) => name !== key))
    const bucket = document.buckets[0]!
    const metric = bucket.metrics[0]!
    const history = document.history[0]!
    const invalidDocuments = [
      { ...document, overall: omit(document.overall, 'score') },
      { ...document, overall: omit(document.overall, 'rankInGroup') },
      { ...document, overall: omit(document.overall, 'rankedInGroup') },
      { ...document, buckets: [omit(bucket, 'score') as typeof bucket] },
      { ...document, buckets: [{ ...bucket, metrics: [omit(metric, 'groupSize') as typeof metric] }] },
      { ...document, history: [omit(history, 'overallScore')] },
      { ...document, history: [omit(history, 'rankInGroup')] },
    ]
    for (const invalidDocument of invalidDocuments)
      expect(() => parsePublishedMemberResponse({ ...envelope, data: [invalidDocument] })).toThrow()
  })
})
