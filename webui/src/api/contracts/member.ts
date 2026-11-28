/** Compatibility aliases for the single published T6.2 member contract. */
export { publishedMemberOperation as memberOperation, parsePublishedMemberResponse } from './provisional/t62'
export type {
  PublishedMemberDocument as MemberDocument,
  PublishedMemberResponse as MemberResponse,
} from './provisional/t62'

export type MemberEvidence = Record<string, unknown>
