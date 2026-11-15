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
        projectPk: 'project-a', projectName: 'Project A', role: 'tech_lead', comparisonGroup: 'club:tech_lead',
        comparisonGroupLabel: 'Tech leads', eligibility: 'tech_lead', score: 80, rankInGroup: 1, rankedInGroup: 2,
        fileTypeEvidence: { schemaVersion: 'language-extensions-v1', status: 'available', missingReason: null,
          extensionCounts: { '.py': 1 }, totalEligibleSourceLines: 1 } }
      return Response.json({
        currentPublication: null,
        skills: body.skills,
        domains: body.domains,
        data: [{ userPk: 'person-a', name: 'Ada', fit: body.skills[0] === 'Python' ? 100 : 0,
          matchedSkills: body.skills[0] === 'Python' ? ['python'] : [], noObservedSkills: body.skills[0] === 'Python' ? [] : ['java'],
          unverifiedSkills: [], domainsUnverified: true, canonicalSkills: [body.skills[0]],
          eligibilityContexts: [context], scoreContext: context, latestMissingScoreContext: null, evidenceContext: context,
          domains: body.domains, domainEvidence: 'unverified' }],
      })
    })
    const client = createHorizonReadClient({ origin: window.location.origin, enabled: () => true, fetcher })
    renderPage(<LeadMatchingPage />, client)
    fireEvent.change(screen.getByLabelText('Paste SOW text'), { target: { value: 'Use Python.' } })
    fireEvent.click(screen.getByRole('button', { name: 'Extract editable requirements' }))
    await screen.findByText('File evidence fit: 100%')
    const skills = screen.getByLabelText('Skills, one per line')
    fireEvent.change(skills, { target: { value: 'Java' } })
    await waitFor(() => expect(screen.getByText('File evidence fit: 0%')).toBeInTheDocument())
    expect(candidateBodies.map((body) => body.skills)).toEqual([['Python'], ['Java']])
  })
})

function renderPage(element: ReactNode, client: ReturnType<typeof createHorizonReadClient>) {
  render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
    <ReadClientContext.Provider value={client}>{element}</ReadClientContext.Provider>
  </QueryClientProvider>)
}
