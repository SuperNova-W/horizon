import type { DraftT62Ranking } from './contracts/provisional/t62'

export const memberPreviewKey = (
  scope: string,
  userPk: string,
  projectPk: string,
  season: string,
  run: string,
) => ['horizon', scope, 'member-preview', { userPk, projectPk, season, run }] as const

export type MemberPreview = DraftT62Ranking
