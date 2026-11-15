import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { describe, expect, it, vi } from 'vitest'
import { ReadClientContext } from '../../api/context'
import { createHorizonReadClient } from '../../api/client'
import { LeadMatchingPage } from './LeadMatchingPage'
import type { ReactNode } from 'react'

describe('LeadMatchingPage', () => {
  it('uses editable extracted skills to request and rerank candidates', async () => {
    const candidateBodies: Array<{ skills: string[]; domains: string[] }> = []
    const fetcher = vi.fn<typeof fetch>(async (input, init) => {
      const url = new URL(String(input))
      if (url.pathname === '/api/v1/lead-matching')
        return Response.json({ skills: ['Python'], domains: ['healthcare'] })
      const body = JSON.parse(String(init?.body)) as { skills: string[]; domains: string[] }
      candidateBodies.push(body)
      const context = { season: 'FALL-2026', runId: 'run-a', asOf: '2026-11-01T00:00:00Z', publishedAt: '2026-11-02T00:00:00Z',
        projectPk: 'project-a', projectName: 'Project A', role: 'tech_lead', status: 'ranked', comparisonGroup: 'club:tech_lead',
        comparisonGroupLabel: 'Tech leads', eligibility: 'tech_lead', score: 80, rankInGroup: 1, rankedInGroup: 2,
        fileTypeEvidence: { schemaVersion: 'language-extensions-v1', status: 'available', missingReason: null,
          extensionCounts: { '.py': 1 }, totalEligibleSourceLines: 1 } }
      const newerMissing = { ...context, season: 'SPRING-2027', runId: 'run-b', asOf: '2027-04-01T00:00:00Z',
        publishedAt: '2027-04-02T00:00:00Z', projectPk: 'project-b', projectName: 'Newer Project', role: 'engineer',
        status: 'insufficient_data', comparisonGroup: 'project:project-b:engineer', comparisonGroupLabel: 'Newer engineers',
        eligibility: null, score: null, rankInGroup: null, rankedInGroup: 1,
        fileTypeEvidence: { schemaVersion: 'language-extensions-v1', status: 'available', missingReason: null,
          extensionCounts: { '.java': 2 }, totalEligibleSourceLines: 2 } }
      return Response.json({
        currentPublication: null,
        skills: body.skills,
        domains: body.domains,
        data: [{ userPk: 'person-a', name: 'Ada', fit: body.skills[0] === 'Java' ? 100 : 0,
          matchedSkills: body.skills[0] === 'Java' ? ['java'] : [], noObservedSkills: body.skills[0] === 'Java' ? [] : ['python'],
          unverifiedSkills: [], domainsUnverified: true, canonicalSkills: [body.skills[0]],
          eligibilityContexts: [context], scoreContext: context, latestMissingScoreContext: newerMissing, evidenceContext: newerMissing,
          domains: body.domains, domainEvidence: 'unverified' }],
      })
    })
    const client = createHorizonReadClient({ origin: window.location.origin, enabled: () => true, fetcher })
    renderPage(<LeadMatchingPage />, client)
    fireEvent.change(screen.getByLabelText('Paste SOW text'), { target: { value: 'Use Python.' } })
    fireEvent.click(screen.getByRole('button', { name: 'Extract editable requirements' }))
    await screen.findByText('File evidence fit: 0%')
    expect(screen.getByText(/Qualification contexts: Eligible as tech lead.*Project A/)).toBeInTheDocument()
    expect(screen.getByText(/Newer published score has no numeric value \(insufficient_data\): SPRING-2027.*Newer Project/)).toBeInTheDocument()
    expect(screen.getByText(/Evidence context: SPRING-2027.*Newer Project.*run run-b.*published/)).toBeInTheDocument()
    const skills = screen.getByLabelText('Skills, one per line')
    fireEvent.change(skills, { target: { value: 'Java' } })
    await waitFor(() => expect(screen.getByText('File evidence fit: 100%')).toBeInTheDocument())
    expect(candidateBodies.map((body) => body.skills)).toEqual([['Python'], ['Java']])
  })

  it('keeps manual edits made while extraction is still pending', async () => {
    let resolveExtraction: ((response: Response) => void) | undefined
    const fetcher = vi.fn<typeof fetch>(async (input) => {
      const url = new URL(String(input))
      if (url.pathname === '/api/v1/lead-matching')
        return await new Promise<Response>((resolve) => { resolveExtraction = resolve })
      const context = { season: 'FALL-2026', runId: 'run-a', asOf: '2026-11-01T00:00:00Z', publishedAt: '2026-11-02T00:00:00Z',
        projectPk: 'project-a', projectName: 'Project A', role: 'engineer', status: 'ranked', comparisonGroup: 'project:project-a:engineer',
        comparisonGroupLabel: 'Project A engineers', eligibility: 'engineer', score: 80, rankInGroup: 1, rankedInGroup: 2,
        fileTypeEvidence: { schemaVersion: 'language-extensions-v1', status: 'unavailable', missingReason: 'legacy_snapshot', extensionCounts: {}, totalEligibleSourceLines: null } }
      return Response.json({ currentPublication: null, skills: ['Java'], domains: [], data: [{ userPk: 'person-a', name: 'Ada',
        fit: null, matchedSkills: [], noObservedSkills: [], unverifiedSkills: ['java'], domainsUnverified: true,
        canonicalSkills: ['java'], eligibilityContexts: [context], scoreContext: context, latestMissingScoreContext: null,
        evidenceContext: context, domains: [], domainEvidence: 'unverified' }] })
    })
    const client = createHorizonReadClient({ origin: window.location.origin, enabled: () => true, fetcher })
    renderPage(<LeadMatchingPage />, client)
    fireEvent.change(screen.getByLabelText('Paste SOW text'), { target: { value: 'Use Python.' } })
    fireEvent.click(screen.getByRole('button', { name: 'Extract editable requirements' }))
    fireEvent.change(screen.getByLabelText('Skills, one per line'), { target: { value: 'SQL' } })
    fireEvent.change(screen.getByLabelText('Domains, one per line'), { target: { value: 'agriculture' } })
    fireEvent.change(screen.getByLabelText('Paste SOW text'), { target: { value: 'Use SQL.' } })
    resolveExtraction?.(Response.json({ skills: ['Python'], domains: ['healthcare'] }))
    await screen.findByText('Your edits were kept while extraction was running. Run extraction again to update them.')
    expect(screen.getByLabelText('Skills, one per line')).toHaveValue('SQL')
    expect(screen.getByLabelText('Domains, one per line')).toHaveValue('agriculture')
  })

  it('does not silently truncate requirements beyond the matching bounds', async () => {
    const fetcher = vi.fn<typeof fetch>()
    const client = createHorizonReadClient({ origin: window.location.origin, enabled: () => true, fetcher })
    renderPage(<LeadMatchingPage />, client)
    const overLimit = Array.from({ length: 51 }, (_, index) => `skill-${index}`).join('\n')
    fireEvent.change(screen.getByLabelText('Skills, one per line'), { target: { value: overLimit } })
    expect(await screen.findByRole('alert')).toHaveTextContent('No candidate request was sent')
    expect(fetcher).not.toHaveBeenCalled()
  })
})

function renderPage(element: ReactNode, client: ReturnType<typeof createHorizonReadClient>) {
  render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
    <ReadClientContext.Provider value={client}>{element}</ReadClientContext.Provider>
  </QueryClientProvider>)
}
