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
  const skills = useMemo(() => split(skillsText).slice(0, 50), [skillsText])
  const domains = useMemo(() => split(domainsText).slice(0, 50), [domainsText])
  useEffect(() => {
    const requestId = ++latestRequest.current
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
  }, [client, skills, domains, season, matchRequested, retryKey])

  async function extract() {
    const requestId = ++latestExtraction.current
    setNotice('')
    try {
      const extracted = await client.get(extractLeadRequirements(sow))
      if (latestExtraction.current !== requestId) return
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
    <section aria-labelledby="sow-heading"><h2 id="sow-heading">Statement of Work</h2>
      <label htmlFor="lead-sow">Paste SOW text</label>
      <textarea id="lead-sow" maxLength={50000} value={sow} onChange={(event) => setSow(event.target.value)} rows={7} />
      <button type="button" disabled={!sow.trim()} onClick={extract}>Extract editable requirements</button>
    </section>
    <section aria-labelledby="requirements-heading"><h2 id="requirements-heading">Requirements</h2>
      <div className="lead-fields"><label>Skills, one per line<textarea value={skillsText} onChange={(event) => setSkillsText(event.target.value)} rows={5} /></label>
      <label>Domains, one per line<textarea value={domainsText} onChange={(event) => setDomainsText(event.target.value)} rows={5} /></label></div>
      <label>Season (optional)<input value={season} placeholder="FALL-2026" onChange={(event) => setSeason(event.target.value)} /></label>
      <button type="button" onClick={() => { setMatchRequested(true); setRetryKey((value) => value + 1) }}>Find candidates</button>
    </section>
    {notice && <p role="status">{notice}</p>}
    {candidateLoading && <p role="status">Comparing published evidence…</p>}
    {candidateError && <div role="alert"><p>Candidate data is unavailable.</p><button type="button" onClick={() => setRetryKey((value) => value + 1)}>Try again</button></div>}
    {candidateData && <section aria-labelledby="candidate-heading"><h2 id="candidate-heading">Candidates</h2>
      {!candidateData.data.length ? <p>No published candidates match this season.</p> : <ol>{candidateData.data.map((candidate) => {
        const evidence = candidate.evidenceContext as Record<string, unknown> | undefined
        const fileEvidence = evidence?.fileTypeEvidence as Record<string, unknown> | undefined
        return <li key={String(candidate.userPk)} className="lead-candidate">
          <h3>{String(candidate.name)}</h3><p>File evidence fit: {candidate.fit == null ? 'Unavailable' : `${candidate.fit}%`}</p>
          <p>Matched: {Array.isArray(candidate.matchedSkills) ? candidate.matchedSkills.join(', ') || 'None observed' : 'None observed'}</p>
          <p>No observed file match: {Array.isArray(candidate.noObservedSkills) ? candidate.noObservedSkills.join(', ') || 'None' : 'None'}</p>
          <p>Unverified: {[...(Array.isArray(candidate.unverifiedSkills) ? candidate.unverifiedSkills.map(String) : []), ...domains].join(', ') || 'None'} (domains have no numeric effect)</p>
          <p>Evidence: {String(fileEvidence?.status ?? 'unavailable')} · {String(fileEvidence?.totalEligibleSourceLines ?? 'count unavailable')} eligible source lines{fileEvidence?.missingReason ? ` · ${String(fileEvidence.missingReason)}` : ''}</p>
          {Boolean(fileEvidence?.extensionCounts) && typeof fileEvidence?.extensionCounts === 'object' && <p>File lines by extension: {Object.entries(fileEvidence.extensionCounts as Record<string, unknown>).map(([extension, count]) => `${extension}: ${String(count)}`).join(' · ') || 'No observed lines'}</p>}
          {evidence && <p>Evidence context: {String(evidence.season)} · {String(evidence.role)} · {String(evidence.projectName)} · as of {String(evidence.asOf)}</p>}
          {candidate.scoreContext ? <p>Latest published ranking score (separate from fit): {String((candidate.scoreContext as Record<string, unknown>).score)} · {String((candidate.scoreContext as Record<string, unknown>).season)} · {String((candidate.scoreContext as Record<string, unknown>).role)} · {String((candidate.scoreContext as Record<string, unknown>).projectName)} · as of {String((candidate.scoreContext as Record<string, unknown>).asOf)}</p> : <p>Latest published ranking score is unavailable.</p>}
        </li>
      })}</ol>}</section>}
  </div>
}
