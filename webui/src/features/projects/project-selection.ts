export function readSelection(search: URLSearchParams) {
  const season = search.get('season') ?? undefined
  return { ...(season ? { season } : {}), run: search.get('run') ?? 'current' }
}
