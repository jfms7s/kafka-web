// Same rule as the backend's PRODUCTION_ENVS (config/models.py): compared after trimming,
// case-insensitively. The backend applies it when read_only is omitted; the cluster form always
// sends read_only, so it applies the rule itself.
const PRODUCTION_ENVS = ['prd', 'prod', 'production']

export const isProductionEnv = (env: string) => PRODUCTION_ENVS.includes(env.trim().toLowerCase())

interface ReadOnlyState {
  env: string
  read_only: boolean
}

/**
 * Whether saving `next` over `saved` needs the cluster name typed again (`confirm_name`). Mirrors
 * `needs_writable_confirmation` in backend/kafka_web/config/models.py.
 *
 * A cluster can only be, or stay, writable on production without the typed name if it already was
 * writable on production. So the name is needed when the result is writable and either (a) the
 * saved cluster was read-only and the saved or the new env is production, or (b) the new env is
 * production and the saved cluster was not a writable production cluster.
 */
export function needsWritableConfirmation(saved: ReadOnlyState, next: ReadOnlyState): boolean {
  if (next.read_only) return false
  const savedProduction = isProductionEnv(saved.env)
  const nextProduction = isProductionEnv(next.env)
  const unlocks = saved.read_only && (savedProduction || nextProduction)
  const wasWritableProduction = savedProduction && !saved.read_only
  return unlocks || (nextProduction && !wasWritableProduction)
}
