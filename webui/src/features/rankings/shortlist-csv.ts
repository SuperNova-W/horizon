import type { DraftT62Ranking } from '../../api/contracts/provisional/t62'

const HEADERS = ['name', 'role', 'project', 'score', 'rank in group', 'run date']

function compare(a: string | number, b: string | number) {
  return a < b ? -1 : a > b ? 1 : 0
}

function safeText(value: string) {
  let index = 0
  while (index < value.length && (value[index]!.match(/\s/u) !== null || value.charCodeAt(index) < 0x20)) index += 1
  return index < value.length && '=+-@'.includes(value[index]!) ? `'${value}` : value
}

function cell(value: string | number) {
  const text = typeof value === 'string' ? safeText(value) : String(value)
  return /[",\r\n]/u.test(text) ? `"${text.replaceAll('"', '""')}"` : text
}

export function serializeShortlistCsv(rows: readonly DraftT62Ranking[], asOf: string) {
  const ordered = [...rows].sort(
    (a, b) =>
      compare(a.comparisonGroup, b.comparisonGroup) ||
      compare(a.rankInGroup ?? Number.MAX_SAFE_INTEGER, b.rankInGroup ?? Number.MAX_SAFE_INTEGER) ||
      compare(a.name, b.name) ||
      compare(a.userPk, b.userPk) ||
      compare(a.projectPk, b.projectPk) ||
      compare(a.role, b.role),
  )
  const lines = [HEADERS.map(cell).join(',')]
  for (const row of ordered) {
    lines.push(
      [
        row.name,
        row.role,
        row.projectName,
        row.overallScore === null ? '' : row.overallScore,
        row.rankInGroup === null ? '' : row.rankInGroup,
        asOf,
      ]
        .map(cell)
        .join(','),
    )
  }
  return `${lines.join('\r\n')}\r\n`
}

export function shortlistFilename(season: string, asOf: string) {
  const date = new Date(asOf)
  const day = Number.isFinite(date.getTime()) ? date.toISOString().slice(0, 10) : 'unknown-date'
  return `horizon-shortlist-${season.toLowerCase()}-${day}.csv`
}

export function downloadShortlistCsv(content: string, filename: string) {
  const url = URL.createObjectURL(new Blob([content], { type: 'text/csv;charset=utf-8' }))
  const link = document.createElement('a')
  link.href = url
  link.download = filename
  link.click()
  window.setTimeout(() => URL.revokeObjectURL(url), 0)
}
