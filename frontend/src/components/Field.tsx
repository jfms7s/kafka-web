import type { ReactNode } from 'react'

/** A form control with its label above it; the wrapping `<label>` names the control. */
export function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <label className="flex flex-col gap-1 text-sm text-slate-600">
      {label}
      {children}
    </label>
  )
}
