/** A topic WebSocket endpoint on this page's own origin (`ws:` or `wss:` to match the page). */
export function topicSocketUrl(cluster: string, topic: string, endpoint: string, query = ''): string {
  const scheme = location.protocol === 'https:' ? 'wss:' : 'ws:'
  const path = `/api/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}/${endpoint}`
  return `${scheme}//${location.host}${path}${query}`
}

/** Ask the server to stop (when it can hear us), then close; no handler of ours fires after. */
export function release(ws: WebSocket) {
  ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null
  if (ws.readyState === WebSocket.OPEN) ws.send('stop')
  if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) ws.close(1000)
}
