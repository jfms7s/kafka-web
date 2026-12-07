import { useEffect, useId, useRef, useState } from 'react'
import type { KeyboardEvent, ReactNode } from 'react'

interface Props {
  open: boolean
  title: string
  description: string
  expected: string
  confirmLabel: string
  onConfirm: (typed: string) => void
  onCancel: () => void
  /** While the confirmed action is in flight: confirming again is disabled. */
  busy?: boolean
  /** Extra detail shown under the description, e.g. what exactly will change. */
  children?: ReactNode
}

const FOCUSABLE =
  'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), ' +
  'textarea:not([disabled]), [tabindex]:not([tabindex="-1"])'

/** Tab from the last control goes to the first, Shift+Tab from the first to the last. */
function trapTab(event: KeyboardEvent<HTMLElement>) {
  const focusable = [...event.currentTarget.querySelectorAll<HTMLElement>(FOCUSABLE)]
  if (focusable.length === 0) return
  const first = focusable[0]
  const last = focusable[focusable.length - 1]
  if (event.shiftKey && document.activeElement === first) {
    event.preventDefault()
    last.focus()
  } else if (!event.shiftKey && document.activeElement === last) {
    event.preventDefault()
    first.focus()
  }
}

export function ConfirmDialog(props: Props) {
  // Remount on open so the typed text never survives from a previous confirmation.
  return props.open ? <Dialog {...props} /> : null
}

function Dialog({
  title,
  description,
  expected,
  confirmLabel,
  onConfirm,
  onCancel,
  busy = false,
  children,
}: Props) {
  const [typed, setTyped] = useState('')
  const titleId = useId()
  const inputId = useId()
  const matches = typed === expected
  const dialogRef = useRef<HTMLDivElement>(null)
  // Read while rendering, before the input's autoFocus moves focus into the dialog.
  const [opener] = useState(() => document.activeElement)

  // Give focus back to whatever opened the dialog once it closes. The check on the dialog node
  // tells a real unmount (node already removed) from StrictMode's re-run of the effect.
  useEffect(() => {
    const dialog = dialogRef.current
    return () => {
      if (!dialog?.isConnected && opener instanceof HTMLElement && opener.isConnected) opener.focus()
    }
  }, [opener])

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-slate-900/50 p-4">
      <div
        ref={dialogRef}
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className="w-full max-w-md rounded-lg bg-white p-6 shadow-xl"
        onKeyDown={(e) => {
          if (e.key === 'Escape') onCancel()
          else if (e.key === 'Tab') trapTab(e)
        }}
      >
        <h2 id={titleId} className="text-lg font-semibold text-slate-900">
          {title}
        </h2>
        <p className="mt-2 text-sm text-slate-600">{description}</p>
        {children}
        <label htmlFor={inputId} className="mt-4 block text-sm text-slate-700">
          Type <code className="rounded bg-slate-100 px-1 font-mono">{expected}</code> to confirm
        </label>
        <input
          id={inputId}
          autoFocus
          autoComplete="off"
          value={typed}
          onChange={(e) => setTyped(e.target.value)}
          className="mt-1 w-full rounded border border-slate-300 px-3 py-2 font-mono text-sm"
        />
        <div className="mt-6 flex justify-end gap-2">
          <button
            type="button"
            onClick={onCancel}
            className="rounded border border-slate-300 px-3 py-1.5 text-sm hover:bg-slate-50"
          >
            Cancel
          </button>
          <button
            type="button"
            disabled={!matches || busy}
            onClick={() => onConfirm(typed)}
            className="rounded bg-red-600 px-3 py-1.5 text-sm font-medium text-white hover:bg-red-700 disabled:cursor-not-allowed disabled:opacity-40"
          >
            {confirmLabel}
          </button>
        </div>
      </div>
    </div>
  )
}
