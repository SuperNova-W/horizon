export interface Snapshot {
  id: string
  label: string
}
export interface DatedSnapshot extends Snapshot {
  /** Calendar day as YYYY-MM-DD. */
  day: string
}

const MONTHS = 'jan feb mar apr may jun jul aug sep oct nov dec'.split(' ')

export function dayKey(year: number, month: number, day: number) {
  return `${year}-${String(month + 1).padStart(2, '0')}-${String(day).padStart(2, '0')}`
}

/** Reads the day out of labels such as "Published Nov 08, 2026"; null when any label has none. */
export function datedSnapshots(snapshots: readonly Snapshot[]): DatedSnapshot[] | null {
  const dated: DatedSnapshot[] = []
  for (const snapshot of snapshots) {
    const match = /\b([A-Z][a-z]{2})[a-z]* (\d{1,2}), (\d{4})\b/.exec(snapshot.label)
    const month = match ? MONTHS.indexOf(match[1]!.toLowerCase()) : -1
    if (!match || month < 0) return null
    dated.push({ ...snapshot, day: dayKey(Number(match[3]), month, Number(match[2])) })
  }
  return dated.length ? dated : null
}

/** Formats a YYYY-MM-DD day without shifting it into the reader's time zone. */
export function formatDay(day: string, options: Intl.DateTimeFormatOptions) {
  return new Intl.DateTimeFormat('en-US', { ...options, timeZone: 'UTC' }).format(
    new Date(`${day}T00:00:00Z`),
  )
}
