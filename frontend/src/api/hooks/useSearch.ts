import { useCallback, useEffect, useRef, useState } from 'react'
import type { components } from '../schema'
import type { MessageView } from './messages'
import { release, topicSocketUrl } from './socket'

/** The search's query (backend `SearchRequest`); timestamps are epoch ms. */
export type SearchParams = components['schemas']['SearchRequest']
export type SearchPredicate = components['schemas']['SearchPredicate']
export type Truncated = components['schemas']['TruncatedView']
export type EndReason = components['schemas']['EndFrameView']['reason']

/** Server defaults and ceilings for the limits (backend `SearchRequest`). */
export const SEARCH_DEFAULTS = { max_scanned: 1_000_000, max_seconds: 60, max_matches: 200 }
export const SEARCH_MAX = { max_scanned: 10_000_000, max_seconds: 300, max_matches: 1000 }

interface SearchMatch {
  message: MessageView
  truncated: Truncated | null
}

interface SearchProgress {
  scanned: number
  matched: number
  elapsedMs: number
  rate: number
  /** Messages to scan in all: the sum over partitions of end minus the first position seen. */
  estimate: number
}

interface SearchEnd {
  reason: EndReason
  scanned: number
  matched: number
}

interface SearchError {
  code: string
  message: string
  field?: string | null
}

/** Frames the server sends (backend `api/search.py`). */
type Frame =
  | components['schemas']['MatchFrameView']
  | components['schemas']['ProgressFrameView']
  | components['schemas']['EndFrameView']
  | components['schemas']['ErrorFrameView']
  | components['schemas']['ClosedFrameView']

const CLUSTER_CHANGED: SearchError = {
  code: 'cluster_changed',
  message: 'The search stopped: the cluster was edited, deleted or disconnected.',
}

/**
 * A server-side message search over a WebSocket. `start(request)` opens it and sends the request
 * as the first frame; `stop()` asks the server to cancel (it then reports `end: cancelled`);
 * unmounting, or switching cluster/topic, stops the search and forgets its matches.
 */
export function useSearch(cluster: string, topic: string) {
  const [running, setRunning] = useState(false)
  const [matches, setMatches] = useState<SearchMatch[]>([])
  const [progress, setProgress] = useState<SearchProgress | null>(null)
  const [end, setEnd] = useState<SearchEnd | null>(null)
  const [error, setError] = useState<SearchError | null>(null)
  const socket = useRef<WebSocket | null>(null)
  const stopOnOpen = useRef(false) // Cancel was clicked while the socket was still connecting

  const reset = useCallback((next: boolean) => {
    setMatches([])
    setProgress(null)
    setEnd(null)
    setError(null)
    setRunning(next)
  }, [])

  const stop = useCallback(() => {
    const ws = socket.current
    if (ws?.readyState === WebSocket.OPEN) ws.send('stop')
    else if (ws?.readyState === WebSocket.CONNECTING) stopOnOpen.current = true
  }, [])

  const start = useCallback(
    (request: SearchParams) => {
      if (socket.current) release(socket.current)
      reset(true)
      const ws = new WebSocket(topicSocketUrl(cluster, topic, 'search'))
      socket.current = ws
      stopOnOpen.current = false
      const firstPositions = new Map<number, number>()
      let ended = false // a final end/error/closed frame arrived; the close that follows is expected

      ws.onopen = () => {
        ws.send(JSON.stringify(request))
        if (stopOnOpen.current) ws.send('stop') // the server then ends with `cancelled`
      }
      ws.onmessage = (event: MessageEvent<string>) => {
        const frame = JSON.parse(event.data) as Frame
        switch (frame.type) {
          case 'match':
            setMatches((current) => [...current, { message: frame.message, truncated: frame.truncated }])
            break
          case 'progress': {
            let estimate = 0
            for (const p of frame.partitions) {
              if (!firstPositions.has(p.partition)) firstPositions.set(p.partition, p.position)
              estimate += p.end - (firstPositions.get(p.partition) ?? p.position)
            }
            setProgress({
              scanned: frame.scanned,
              matched: frame.matched,
              elapsedMs: frame.elapsed_ms,
              rate: frame.rate,
              estimate,
            })
            break
          }
          case 'end':
            ended = true
            setEnd({ reason: frame.reason, scanned: frame.scanned, matched: frame.matched })
            setRunning(false)
            break
          case 'error':
            ended = true
            setError({ code: frame.code, message: frame.message, field: frame.field })
            setRunning(false)
            break
          case 'closed':
            ended = true
            setError(CLUSTER_CHANGED)
            setRunning(false)
            break
        }
      }
      ws.onclose = (event: CloseEvent) => {
        socket.current = null
        if (ended) return
        if (event.code !== 1000) {
          setError({
            code: 'connection_lost',
            message: `The search connection closed unexpectedly (code ${event.code}).`,
          })
        }
        setRunning(false)
      }
    },
    [cluster, topic, reset],
  )

  // Unmount, or another cluster/topic in the same view: stop the search and forget its matches.
  useEffect(
    () => () => {
      if (socket.current) release(socket.current)
      socket.current = null
      reset(false)
    },
    [cluster, topic, reset],
  )

  return { running, matches, progress, end, error, start, stop }
}
