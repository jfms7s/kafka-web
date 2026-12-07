import { useMutation, useMutationState, useQuery, useQueryClient } from '@tanstack/react-query'
import { api, unwrap } from '../client'
import type { components } from '../schema'

export type ClusterView = components['schemas']['ClusterView']
export type ClusterInput = components['schemas']['ClusterInput']
export type ClusterUpdate = components['schemas']['ClusterUpdate']
export type ConnectionView = components['schemas']['ConnectionView']

/** The edit form's route; the name goes into a URL path segment. */
export const clusterEditPath = (cluster: string) => `/clusters/${encodeURIComponent(cluster)}/edit`

export const clustersKey = ['clusters'] as const
export const statusKey = ['status'] as const
export const connectKey = ['connect'] as const
export const disconnectKey = ['disconnect'] as const

export const useClusters = () =>
  useQuery({ queryKey: clustersKey, queryFn: () => unwrap(api.GET('/api/clusters')) })

export const useCluster = (
  name: string,
  enabled = true,
  options: { refetchOnMount?: 'always' } = {},
) =>
  useQuery({
    enabled,
    ...options,
    queryKey: [...clustersKey, name],
    queryFn: () => unwrap(api.GET('/api/clusters/{name}', { params: { path: { name } } })),
  })

export const useStatus = () =>
  useQuery({ queryKey: statusKey, queryFn: () => unwrap(api.GET('/api/status')) })

/**
 * A mutation that refreshes the cluster list and connection status however it ends (unless
 * `invalidates` is off). An `onError` given here runs for every call, unlike one passed to
 * `mutate()`, which only runs for the latest.
 *
 * `gcTime: 0` drops the mutation from the cache as soon as nothing observes it: its variables
 * carry the SASL password and truststore, which must not linger in memory.
 */
function useClusterMutation<TVars, TData>(
  mutationFn: (vars: TVars) => Promise<TData>,
  {
    invalidates = true,
    mutationKey,
    onError,
  }: { invalidates?: boolean; mutationKey?: readonly unknown[]; onError?: (error: Error) => void } = {},
) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn,
    mutationKey,
    onError,
    gcTime: 0,
    onSettled: async () => {
      if (!invalidates) return
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: clustersKey }),
        queryClient.invalidateQueries({ queryKey: statusKey }),
      ])
    },
  })
}

export const useCreateCluster = () =>
  useClusterMutation((body: ClusterInput) => unwrap(api.POST('/api/clusters', { body })))

export const useUpdateCluster = (name: string) =>
  useClusterMutation((body: ClusterUpdate) =>
    unwrap(api.PUT('/api/clusters/{name}', { params: { path: { name } }, body })),
  )

export const useDeleteCluster = () =>
  useClusterMutation((name: string) =>
    unwrap(api.DELETE('/api/clusters/{name}', { params: { path: { name } } })),
  )

/** A connectivity probe: it changes no server state, so there is nothing to refresh. */
export const useTestCluster = () =>
  useClusterMutation(
    ({ input, existing }: { input: ClusterInput; existing?: string }) =>
      unwrap(api.POST('/api/clusters/test', { body: input, params: { query: { existing } } })),
    { invalidates: false },
  )

/** Connect a cluster by name; `onError` runs for each failed connect, even overlapping ones. */
export const useConnect = (onError?: (error: Error) => void) =>
  useClusterMutation(
    (name: string) =>
      unwrap(api.POST('/api/clusters/{name}/connect', { params: { path: { name } } })),
    { mutationKey: connectKey, onError },
  )

/** The names of the clusters with a connect in flight, from any `useConnect`. */
export const useConnecting = () =>
  useMutationState({
    filters: { mutationKey: connectKey, status: 'pending' },
    select: (mutation) => mutation.state.variables as string,
  })

/** Disconnect a cluster by name; `onError` runs for each failed disconnect, even overlapping ones. */
export const useDisconnect = (onError?: (error: Error) => void) =>
  useClusterMutation(
    (name: string) =>
      unwrap(api.POST('/api/clusters/{name}/disconnect', { params: { path: { name } } })),
    { mutationKey: disconnectKey, onError },
  )
