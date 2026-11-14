/// <reference types="node" />
import { readFileSync } from 'node:fs'
import { describe, it, expect } from 'vitest'
import { rankingPublication } from './t62'

describe('T6.2 HTTP alignment without enabling live reads', () => {
  it('keeps the public client contract aligned with generated backend OpenAPI', () => {
    const schema = JSON.parse(readFileSync('../server/openapi.json', 'utf8'))
    // Horizon is open to everyone: no identity endpoint and no security schemes.
    expect(schema.components.schemas.Me).toBeUndefined()
    expect(schema.components.securitySchemes).toBeUndefined()
    expect(schema.paths['/api/v1/semesters']).toBeDefined()
    expect(schema.paths['/api/v1/rankings/runs']).toBeDefined()
    expect(schema.paths['/api/v1/rankings/members/{userPk}']).toBeDefined()
    expect(Object.keys(schema.components.schemas.RankingResponse.properties)).toEqual(
      expect.arrayContaining([
        'data',
        'meta',
        'page',
      ]),
    )
    expect(Object.keys(schema.components.schemas.Metadata.properties)).toEqual(
      expect.arrayContaining(['runId', 'asOf', 'publishedAt', 'isFinal', 'stale']),
    )
    expect(schema.paths['/api/v1/rankings'].get.parameters.map((item: { name: string }) => item.name)).toEqual(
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
    expect(rankingPublication({ ...run, stale: true }, Date.parse(run.publishedAt)).state).toBe('stale')
  })
})
