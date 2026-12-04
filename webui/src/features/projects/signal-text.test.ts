import { describe, expect, it } from 'vitest'
import { nameTasks } from './signal-text'

describe('nameTasks', () => {
  const titles = new Map([
    ['SOW-6', 'Review keyboard interactions'],
    ['SOW-7', 'Finish stakeholder handoff'],
    ['SOW-1', 'Kickoff'],
  ])

  it('drops a key that follows the task name and names a bare key', () => {
    expect(nameTasks('Review keyboard interactions (SOW-6) is late, and SOW-7 depends on it.', ['SOW-6', 'SOW-7'], titles))
      .toBe('Review keyboard interactions is late, and “Finish stakeholder handoff” depends on it.')
  })

  it('leaves unknown keys and look-alike keys alone', () => {
    expect(nameTasks('SOW-12 and SOW-1 differ; T-9 is unknown.', ['SOW-1', 'T-9'], titles))
      .toBe('SOW-12 and “Kickoff” differ; T-9 is unknown.')
  })
})
