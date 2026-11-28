import { UsersRound } from 'lucide-react'
import { PublishedRankings } from './PublishedRankings'

export function RankingsPage() {
  return (
    <>
      <div className="page-intro">
        <div>
          <p className="eyebrow">PEOPLE & CONTRIBUTIONS</p>
          <h1>Member Rankings</h1>
          <p>Compare published contributions by semester, role, and project.</p>
        </div>
        <span className="page-icon">
          <UsersRound aria-hidden="true" />
        </span>
      </div>
      <PublishedRankings />
    </>
  )
}
