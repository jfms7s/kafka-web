/** Shared Tailwind class strings, so a control looks the same on every screen. */

/** A text input or select in a toolbar or small form; add a width (`w-full`, `w-32`) as needed. */
export const INPUT = 'rounded border border-slate-300 px-2 py-1.5 text-sm'

/** A text input or select in a full-page form (the cluster form), next to `Field look="form"`. */
export const FORM_INPUT =
  'block w-full rounded border border-slate-300 px-3 py-2 text-sm disabled:bg-slate-100 disabled:text-slate-500'

/** A secondary, bordered button (and button-styled link). */
export const BUTTON =
  'rounded border border-slate-300 px-3 py-1.5 text-sm hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-40'

/** The primary, filled button of a form. */
export const BUTTON_PRIMARY =
  'rounded bg-slate-900 px-4 py-1.5 text-sm text-white hover:bg-slate-700 disabled:cursor-not-allowed disabled:opacity-40'

/** A data table; add a margin or max width as needed. */
export const TABLE =
  'w-full border-collapse overflow-hidden rounded-lg border border-slate-200 bg-white text-sm'

/** A data table's header cell. */
export const TH = 'px-3 py-2 font-medium'
