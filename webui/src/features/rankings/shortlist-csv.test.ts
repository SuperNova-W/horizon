import { describe, expect, it } from 'vitest'
import type { DraftT62Ranking } from '../../api/contracts/provisional/t62'
import { serializeShortlistCsv, shortlistFilename } from './shortlist-csv'

const row = (values: Partial<DraftT62Ranking> = {}): DraftT62Ranking => ({
  userPk: 'person-1',
  name: 'Zoë "Z"\n=SUM(1,1)',
  projectPk: 'project-1',
  projectName: 'R&D, North',
  role: 'engineer',
  comparisonGroup: 'project:project-1:engineer',
  comparisonGroupLabel: 'Project engineers',
  status: 'ranked',
  overallScore: 91.25,
  coverage: 0.9,
  rankInGroup: 1,
  rankedInGroup: 3,
  tenureSemesters: 2,
  bucketScores: { delivery: null },
  ...values,
})

describe('shortlist CSV export', () => {
  it('writes exactly six RFC4180 columns with deterministic order and CRLF', () => {
    const content = serializeShortlistCsv(
      [row({ userPk: 'b', name: 'B', rankInGroup: 2 }), row({ userPk: 'a', name: 'A', rankInGroup: 1 })],
      '2026-11-08T13:00:00Z',
    )
    expect(content).toBe(
      'name,role,project,score,rank in group,run date\r\n' +
        'A,engineer,"R&D, North",91.25,1,2026-11-08T13:00:00Z\r\n' +
        'B,engineer,"R&D, North",91.25,2,2026-11-08T13:00:00Z\r\n',
    )
    expect(content.startsWith('\uFEFF')).toBe(false)
    expect(content.match(/\r\n/g)).toHaveLength(3)
  })

  it('preserves Unicode and quoted embedded newlines while neutralizing formula and whitespace prefixes', () => {
    const content = serializeShortlistCsv(
      [row({ name: 'Zoë "Z"\r\n=SUM(1,1)', projectName: '\t@cmd' })],
      '2026-11-08T13:00:00Z',
    )
    expect(content).toContain('"Zoë ""Z""\r\n=SUM(1,1)"')
    expect(content).toContain(",'\t@cmd,")
  })

  it.each(['=2+2', '  +SUM(A1)', '\t-2+3', '\r@cmd'])('guards a formula prefix in %j', (name) => {
    const content = serializeShortlistCsv([row({ name })], '2026-11-08T13:00:00Z')
    expect(content).toContain(`'${name}`)
  })

  it('leaves numeric published values intact and leaves missing values blank', () => {
    const content = serializeShortlistCsv([row({ overallScore: null, rankInGroup: null })], '2026-11-08T13:00:00Z')
    expect(content).toContain(',,2026-11-08T13:00:00Z')
  })

  it('uses the publication season and UTC asOf day for its deterministic filename', () => {
    expect(shortlistFilename('FALL-2026', '2026-11-08T13:00:00-05:00')).toBe(
      'horizon-shortlist-fall-2026-2026-11-08.csv',
    )
  })
})
