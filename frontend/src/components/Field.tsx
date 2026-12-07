import { useId } from 'react'
import type { ReactNode } from 'react'

/** The props that tie a control to its label, hint and error; spread them onto the control. */
export interface FieldControlProps {
  id: string
  'aria-invalid'?: true
  'aria-describedby'?: string
}

const LOOKS = {
  /** A muted label above a toolbar or small-form control. */
  compact: { wrapper: 'flex flex-col gap-1 text-sm text-slate-600', label: undefined },
  /** A full-page form: a stronger label, and the control keeps the page's text colour. */
  form: { wrapper: 'flex flex-col gap-1', label: 'text-sm font-medium text-slate-700' },
}

interface FieldProps {
  label: string
  hint?: string
  error?: string
  /** The control's id; one is generated when absent. */
  id?: string
  look?: keyof typeof LOOKS
  /** Receives the props that tie the control to its label, hint and error. */
  children: (props: FieldControlProps) => ReactNode
}

/** A form control with its label above it and, when given, a hint and an error below it. */
export function Field({ label, hint, error, id, look = 'compact', children }: FieldProps) {
  const generated = useId()
  const controlId = id ?? generated
  const hintId = `${controlId}-hint`
  const errorId = `${controlId}-error`
  const describedBy = [hint ? hintId : null, error ? errorId : null].filter(Boolean).join(' ')
  const { wrapper, label: labelClass } = LOOKS[look]
  return (
    <div className={wrapper}>
      <label htmlFor={controlId} className={labelClass}>
        {label}
      </label>
      {children({
        id: controlId,
        'aria-invalid': error ? true : undefined,
        'aria-describedby': describedBy || undefined,
      })}
      {hint && (
        <p id={hintId} className="text-xs text-slate-500">
          {hint}
        </p>
      )}
      {error && (
        <p id={errorId} className="text-sm text-red-700">
          {error}
        </p>
      )}
    </div>
  )
}
