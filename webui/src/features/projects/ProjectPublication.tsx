import type { ProjectMeta } from '../../api/contracts/projects'
import { clubDate } from '../rankings/display'

export function Freshness({ meta }: { meta: ProjectMeta }) {
  return (
    <p>
      {meta.stale && 'Stale · '}
      Published <time dateTime={meta.publishedAt}>{clubDate(meta.publishedAt)}</time>
      {' · Data as of '}
      <time dateTime={meta.asOf}>{clubDate(meta.asOf)}</time>
    </p>
  )
}
