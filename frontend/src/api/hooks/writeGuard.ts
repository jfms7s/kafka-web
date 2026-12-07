import { useCluster } from './clusters'

/**
 * Whether a view may offer write actions on a cluster: `allowed` only once the cluster is known
 * to be writable (writes fail closed while it loads), otherwise with the `reason` why not.
 */
export type WriteGuard =
  | { allowed: true; loading: false; failed: false; reason: null }
  | {
      allowed: false
      /** The cluster is still being loaded. */
      loading: boolean
      /** The cluster could not be loaded. */
      failed: boolean
      reason: string
    }

/**
 * The one read-only policy for write actions (spec §8: disabled with an explanation).
 * `readOnlyReason` is the explanation the view shows on a read-only cluster.
 */
export function useWriteGuard(cluster: string, readOnlyReason: string): WriteGuard {
  const { data, error, isPending } = useCluster(cluster)
  if (isPending) {
    return { allowed: false, loading: true, failed: false, reason: 'Checking the cluster’s settings…' }
  }
  if (error) {
    return {
      allowed: false,
      loading: false,
      failed: true,
      reason: `Could not load the cluster: ${error.message}`,
    }
  }
  // Fail closed: only a cluster that says it is not read-only is writable, so a missing or
  // malformed flag blocks writes rather than allowing them.
  if (data.read_only !== false) {
    return { allowed: false, loading: false, failed: false, reason: readOnlyReason }
  }
  return { allowed: true, loading: false, failed: false, reason: null }
}
