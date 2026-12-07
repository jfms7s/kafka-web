import { useId } from 'react'
import type { ButtonHTMLAttributes, ReactNode } from 'react'
import type { WriteGuard } from '../api/hooks/writeGuard'

/** Renders `children` when writes are allowed, and otherwise a note saying why they are not. */
export function WriteGuarded({ guard, children }: { guard: WriteGuard; children: ReactNode }) {
  if (guard.allowed) return children
  if (guard.loading) return <p className="text-slate-500">Loading…</p>
  if (guard.failed) return <p className="text-red-700">{guard.reason}</p>
  return (
    <p className="rounded border border-amber-300 bg-amber-50 p-4 text-sm text-amber-900">
      {guard.reason}
    </p>
  )
}

interface WriteButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  guard: WriteGuard
}

/**
 * A button for a write action, disabled while writes are not allowed. On a read-only cluster the
 * reason is shown beside it as its description; while the cluster loads, or when it failed to
 * load (the view reports that itself), the reason is only its tooltip.
 */
export function WriteButton({ guard, disabled, children, ...props }: WriteButtonProps) {
  const reasonId = useId()
  const explained = !guard.allowed && !guard.loading && !guard.failed
  return (
    <span className="flex items-center gap-2">
      {explained && (
        <span id={reasonId} className="text-sm text-slate-500">
          {guard.reason}
        </span>
      )}
      <button
        type="button"
        {...props}
        disabled={disabled || !guard.allowed}
        title={guard.reason ?? undefined}
        aria-describedby={explained ? reasonId : undefined}
      >
        {children}
      </button>
    </span>
  )
}
