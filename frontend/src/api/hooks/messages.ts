import { useMutation } from '@tanstack/react-query'
import { api, unwrap } from '../client'
import type { components, paths } from '../schema'

export type MessageView = components['schemas']['MessageView']
export type Decoded = components['schemas']['DecodedView']
export type HeaderView = components['schemas']['HeaderView']
export type SnapshotQuery = NonNullable<
  paths['/api/clusters/{name}/topics/{topic}/messages']['get']['parameters']['query']
>

/** Snapshot bounds (backend `SnapshotRequest`); `openapi.json` is checked against them in a test. */
export const SNAPSHOT_MAX_COUNT = 10000
export const SNAPSHOT_MAX_TIMEOUT_S = 60

export interface SnapshotRequest {
  query: SnapshotQuery
  /** Aborts the request, for example when the form that asked for it goes away. */
  signal?: AbortSignal
}

/**
 * A one-shot snapshot read. A mutation rather than a query: it is run on demand, the result is
 * only meaningful for the form that asked for it, and it must not be refetched in the background.
 */
export const useSnapshot = (cluster: string, topic: string) =>
  useMutation({
    mutationFn: async ({ query, signal }: SnapshotRequest) =>
      (
        await unwrap(
          api.GET('/api/clusters/{name}/topics/{topic}/messages', {
            params: { path: { name: cluster, topic }, query },
            signal,
          }),
        )
      ).messages,
  })
