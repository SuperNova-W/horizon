function escapeRegExp(text: string) {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

/** Write a summary with task names: "(SOW-4)" after a name is dropped, a bare key becomes the name. */
export function nameTasks(summary: string, keys: string[], titles: ReadonlyMap<string, string>) {
  return keys
    .filter((key) => titles.has(key))
    .sort((a, b) => b.length - a.length)
    .reduce((text, key) => {
      const pattern = escapeRegExp(key)
      return text
        .replace(new RegExp(`\\s*\\(${pattern}\\)`, 'g'), '')
        .replace(new RegExp(`(?<![\\w-])${pattern}(?![\\w-])`, 'g'), `“${titles.get(key)}”`)
    }, summary)
}
