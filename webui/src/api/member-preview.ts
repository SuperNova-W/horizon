import type { RankingRow } from './contracts/rankings'

export const memberPreviewKey = (
  scope: string,
  userPk: string,
  projectPk: string,
  season: string,
  run: string,
) => ['horizon', scope, 'member-preview', { userPk, projectPk, season, run }] as const

export type MemberPreview = Pick<
  RankingRow,
  | 'userPk'
  | 'name'
  | 'projectPk'
  | 'projectName'
  | 'role'
  | 'overallScore'
  | 'rankInGroup'
  | 'rankedInGroup'
  | 'comparisonGroupLabel'
  | 'status'
  | 'coverage'
  | 'buckets'
>
