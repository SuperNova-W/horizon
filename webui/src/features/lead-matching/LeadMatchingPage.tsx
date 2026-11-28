import { useEffect, useMemo, useRef, useState } from 'react'
import { useHorizonReadClient } from '../../api/context'
import { extractLeadRequirements, matchLeads } from '../../api/contracts/lead-matching'
import './lead-matching.css'

const split = (value: string) => [...new Set(value.split(/[\n,]/).map((item) => item.trim()).filter(Boolean))]

export function LeadMatchingPage() {
  const client = useHorizonReadClient()
  const [sow, setSow] = useState('')
  const [skillsText, setSkillsText] = useState('')
  const [domainsText, setDomainsText] = useState('')
  const [season, setSeason] = useState('')
  const [notice, setNotice] = useState('')
  const [candidateData, setCandidateData] = useState<import('../../api/contracts/lead-matching').LeadMatchResponse | null>(null)
  const [candidateLoading, setCandidateLoading] = useState(false)
  const [candidateError, setCandidateError] = useState(false)
  const [matchRequested, setMatchRequested] = useState(false)
  const [retryKey, setRetryKey] = useState(0)
  const latestRequest = useRef(0)
  const latestExtraction = useRef(0)
  const inputRevision = useRef(0)
  const skills = useMemo(() => split(skillsText), [skillsText])
  const domains = useMemo(() => split(domainsText), [domainsText])
  const inputLimitError = skills.length > 50 || domains.length > 50 || skills.some((item) => item.length > 120) || domains.some((item) => item.length > 120)
  const fixtureMode = import.meta.env.VITE_HORIZON_FIXTURE_MODE === 'true'
  useEffect(() => {
    const requestId = ++latestRequest.current
    if (inputLimitError) {
      setCandidateData(null)
      setCandidateLoading(false)
      setCandidateError(false)
      return
    }
    if (skills.length === 0 && domains.length === 0 && !matchRequested) {
      setCandidateData(null)
      setCandidateLoading(false)
      setCandidateError(false)
      return
    }
    const controller = new AbortController()
    setCandidateData(null)
    setCandidateLoading(true)
    setCandidateError(false)
    client.get(matchLeads(skills, domains, season || undefined), controller.signal)
      .then((response) => { if (latestRequest.current === requestId) setCandidateData(response) })
      .catch(() => { if (latestRequest.current === requestId && !controller.signal.aborted) setCandidateError(true) })
      .finally(() => { if (latestRequest.current === requestId) setCandidateLoading(false) })
    return () => controller.abort()
  }, [client, skills, domains, season, matchRequested, retryKey, inputLimitError])

  async function extract() {
    const requestId = ++latestExtraction.current
    const revision = inputRevision.current
    setNotice('')
    try {
      const extracted = await client.get(extractLeadRequirements(sow))
      if (latestExtraction.current !== requestId) return
      if (inputRevision.current !== revision) {
        setNotice('Your edits were kept while extraction was running. Run extraction again to update them.')
        return
      }
      setSkillsText(extracted.skills.join('\n'))
      setDomainsText(extracted.domains.join('\n'))
      setMatchRequested(true)
    } catch {
      if (latestExtraction.current === requestId) setNotice('Extraction is unavailable. You can enter skills and domains manually.')
    }
  }

  return <div className="lead-matching-page">
    <header><p className="eyebrow">Project planning</p><h1>Tech lead matching</h1>
      <p>Compare requested language skills with published file evidence. Missing file evidence does not establish lack of ability.</p></header>
    {fixtureMode && <p role="note">Local interface fixture: publication rows and identities are synthetic and do not represent a live publication.</p>}
    <section aria-labelledby="sow-heading"><h2 id="sow-heading">Statement of Work</h2>
      <label htmlFor="lead-sow">Paste SOW text</label>
      <textarea id="lead-sow" maxLength={50000} value={sow} onChange={(event) => { inputRevision.current += 1; setSow(event.target.value) }} rows={7} />
      <button type="button" disabled={!sow.trim()} onClick={extract}>Extract editable requirements</button>
    </section>
    <section aria-labelledby="requirements-heading"><h2 id="requirements-heading">Requirements</h2>
      <div className="lead-fields"><label>Skills, one per line<textarea value={skillsText} onChange={(event) => { inputRevision.current += 1; setSkillsText(event.target.value) }} rows={5} /></label>
      <label>Domains, one per line<textarea value={domainsText} onChange={(event) => { inputRevision.current += 1; setDomainsText(event.target.value) }} rows={5} /></label></div>
      <label>Season (optional)<input value={season} placeholder="FALL-2026" onChange={(event) => setSeason(event.target.value)} /></label>
      <button type="button" onClick={() => { setMatchRequested(true); setRetryKey((value) => value + 1) }}>Find candidates</button>
    </section>
    {notice && <p role="status">{notice}</p>}
    {inputLimitError && <p role="alert">Use no more than 50 skills and 50 domains; each item must be 120 characters or fewer. No candidate request was sent.</p>}
    {candidateLoading && <p role="status">Comparing published evidence…</p>}
    {candidateError && <div role="alert"><p>Candidate data is unavailable.</p><button type="button" onClick={() => setRetryKey((value) => value + 1)}>Try again</button></div>}
    {candidateData && <section aria-labelledby="candidate-heading"><h2 id="candidate-heading">Candidates</h2>
      {!candidateData.data.length ? <p>No published candidates match this season.</p> : <ol>{candidateData.data.map((candidate) => {
        const evidence = candidate.evidenceContext
        const fileEvidence = evidence.fileTypeEvidence
        return <li key={String(candidate.userPk)} className="lead-candidate">
          <h3>{candidate.name}</h3><p>File evidence fit: {candidate.fit == null ? 'Unavailable' : `${candidate.fit}%`}</p>
          <p>Matched: {candidate.matchedSkills.join(', ') || 'None observed'}</p>
          <p>No observed file match: {candidate.noObservedSkills.join(', ') || 'None'}</p>
          <p>Unverified: {[...candidate.unverifiedSkills, ...domains].join(', ') || 'None'} (domains have no numeric effect)</p>
          <p>Qualification contexts: {candidate.eligibilityContexts.map((context) => `${context.eligibility === 'tech_lead' ? 'Eligible as tech lead' : 'Eligible as rank 1 engineer'} · ${context.role} · ${context.projectName} · ${context.season} · run ${context.runId} · group ${context.comparisonGroupLabel} · rank ${context.rankInGroup ?? 'unranked'} of ${context.rankedInGroup ?? 'unknown'} · published ${context.publishedAt}`).join('; ') || 'None'}</p>
          {candidate.latestMissingScoreContext && <p>Newer published score has no numeric value ({candidate.latestMissingScoreContext.status}): {candidate.latestMissingScoreContext.season} · {candidate.latestMissingScoreContext.role} · {candidate.latestMissingScoreContext.projectName} · run {candidate.latestMissingScoreContext.runId} · group {candidate.latestMissingScoreContext.comparisonGroupLabel} · rank {candidate.latestMissingScoreContext.rankInGroup ?? 'unranked'} of {candidate.latestMissingScoreContext.rankedInGroup ?? 'unknown'} · published {candidate.latestMissingScoreContext.publishedAt}</p>}
          <p>Evidence: {fileEvidence.status} · {fileEvidence.totalEligibleSourceLines ?? 'count unavailable'} eligible source lines{fileEvidence.missingReason ? ` · ${fileEvidence.missingReason}` : ''}</p>
          {Object.keys(fileEvidence.extensionCounts).length > 0 && <p>File lines by extension: {Object.entries(fileEvidence.extensionCounts).map(([extension, count]) => `${extension}: ${count}`).join(' · ')}</p>}
          <p>Evidence context: {evidence.season} · {evidence.role} · {evidence.projectName} · run {evidence.runId} · as of {evidence.asOf} · published {evidence.publishedAt}</p>
          {candidate.scoreContext ? <p>Latest published ranking score (separate from fit): {candidate.scoreContext.score ?? 'unavailable'} · {candidate.scoreContext.season} · {candidate.scoreContext.role} · {candidate.scoreContext.projectName} · group {candidate.scoreContext.comparisonGroupLabel} · rank {candidate.scoreContext.rankInGroup ?? 'unranked'} of {candidate.scoreContext.rankedInGroup ?? 'unknown'} · as of {candidate.scoreContext.asOf} · published {candidate.scoreContext.publishedAt}</p> : <p>Latest published ranking score is unavailable.</p>}
        </li>
      })}</ol>}</section>}
  </div>
}
