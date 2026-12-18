import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api, unwrap } from '../client'
import type { components } from '../schema'
import { clustersKey } from './clusters'

export type LagOverview = components['schemas']['LagOverviewView']
export type GroupLag = components['schemas']['GroupLagView']
export type GroupDetail = components['schemas']['GroupDetailView']
export type GroupOffset = components['schemas']['OffsetView']
export type CreateGroupRequest = components['schemas']['CreateGroupRequest']
export type ResetStrategy = components['schemas']['ResetRequest']['strategy']
export type PartitionTarget = components['schemas']['PartitionTargetRequest']
export type ResetTarget = components['schemas']['ResetTargetView']

export const groupsPath = (cluster: string, group?: string) =>
  `/c/${encodeURIComponent(cluster)}/groups${group === undefined ? '' : `/${encodeURIComponent(group)}`}`

const groupsKey = (cluster: string) => [...clustersKey, cluster, 'groups'] as const

export const useGroups = (cluster: string) =>
  useQuery({
    queryKey: groupsKey(cluster),
    queryFn: async () =>
      (await unwrap(api.GET('/api/clusters/{name}/groups', { params: { path: { name: cluster } } })))
        .groups,
  })

/** Not under `groupsKey`: a group may be named `lag`, and group writes need not refetch it. */
const lagKey = (cluster: string, filter: string) => [...clustersKey, cluster, 'lag', filter] as const

/**
 * The cluster-wide lag overview. It reads every group's offsets, so it only runs once `enabled`
 * and never refetches on its own: the caller's refresh button does that. The unfiltered query
 * (`filter` empty) is shared between the groups list and a topic's Consumers tab.
 */
export const useLagOverview = (cluster: string, filter: string, enabled: boolean) =>
  useQuery({
    queryKey: lagKey(cluster, filter),
    enabled,
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    queryFn: () =>
      unwrap(
        api.GET('/api/clusters/{name}/lag', {
          params: { path: { name: cluster }, query: filter === '' ? {} : { filter } },
        }),
      ),
  })

/** Fetch the offsets CSV; a 422 or 5xx throws an `ApiError`. */
export async function fetchOffsetsCsv(
  cluster: string,
  filter: string,
): Promise<{ blob: Blob; filename: string }> {
  const result = await api.GET('/api/clusters/{name}/lag/offsets.csv', {
    params: { path: { name: cluster }, query: filter === '' ? {} : { filter } },
    parseAs: 'blob',
  })
  const blob = (await unwrap(Promise.resolve(result))) as Blob
  const disposition = result.response.headers.get('Content-Disposition') ?? ''
  const match = /filename="?([^";]+)"?/.exec(disposition)
  return { blob, filename: match?.[1] ?? `${cluster}-offsets.csv` }
}

export const useGroup = (cluster: string, group: string) =>
  useQuery({
    queryKey: [...groupsKey(cluster), group],
    queryFn: () =>
      unwrap(
        api.GET('/api/clusters/{name}/groups/{group}', { params: { path: { name: cluster, group } } }),
      ),
  })

/**
 * Group writes refresh the list and the detail however they end: the broker may have changed.
 * `deletes` names the group a successful write removed: its detail is only marked stale, as a
 * refetch would answer 404 and show an error before the view navigates away (the caller's
 * `onSuccess` waits for this refresh).
 */
function useGroupMutation<TVars, TData>(
  cluster: string,
  mutationFn: (vars: TVars) => Promise<TData>,
  deletes?: string,
) {
  const queryClient = useQueryClient()
  return useMutation({
    // The variables carry the typed confirmation; nothing needs them once the call is over.
    gcTime: 0,
    mutationFn,
    onSettled: (_data, error) =>
      deletes === undefined || error
        ? queryClient.invalidateQueries({ queryKey: groupsKey(cluster) })
        : Promise.all([
          queryClient.invalidateQueries({ queryKey: groupsKey(cluster), exact: true }),
          queryClient.invalidateQueries({
            queryKey: [...groupsKey(cluster), deletes],
            refetchType: 'none',
          }),
        ]),
  })
}

export const useCreateGroup = (cluster: string) =>
  useGroupMutation(cluster, (body: CreateGroupRequest) =>
    unwrap(api.POST('/api/clusters/{name}/groups', { params: { path: { name: cluster } }, body })),
  )

/** What to reset; the same body drives the preview and the commit. */
export interface ResetSpec {
  topic: string
  strategy: ResetStrategy
  /** Epoch milliseconds; only for `strategy: 'timestamp'`. */
  timestamp?: number
  /** A subset of partitions (omitted: every partition); `to_offset` gives each an offset. */
  partitions?: PartitionTarget[]
  /** Only for `strategy: 'shift_by'`; negative rewinds. */
  shift?: number
}

interface ResetVars extends ResetSpec {
  /** The group id, typed by the user in the confirmation dialog. */
  confirm: string
}

/** The targets a reset would commit; commits nothing, so it refreshes nothing. */
export const usePreviewReset = (cluster: string, group: string) =>
  useMutation({
    mutationFn: async (body: ResetSpec) =>
      (
        await unwrap(
          api.POST('/api/clusters/{name}/groups/{group}/reset/preview', {
            params: { path: { name: cluster, group } },
            body,
          }),
        )
      ).targets,
  })

export const useResetOffsets = (cluster: string, group: string) =>
  useGroupMutation(cluster, (body: ResetVars) =>
    unwrap(
      api.POST('/api/clusters/{name}/groups/{group}/reset', {
        params: { path: { name: cluster, group } },
        body,
      }),
    ),
  )

/** `confirm` is the group id, typed by the user in the confirmation dialog. */
export const useDeleteGroup = (cluster: string, group: string) =>
  useGroupMutation(
    cluster,
    (confirm: string) =>
      unwrap(
        api.DELETE('/api/clusters/{name}/groups/{group}', {
          params: { path: { name: cluster, group }, query: { confirm } },
        }),
      ),
    group,
  )
