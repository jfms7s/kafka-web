/** What Tab can reach, before ruling out disabled controls and ones with tabindex="-1". */
const CANDIDATES = [
  'a[href]',
  'button',
  'input:not([type="hidden"])',
  'select',
  'textarea',
  '[tabindex]',
  '[contenteditable]:not([contenteditable="false"])',
  'summary',
  'audio[controls]',
  'video[controls]',
]

const FOCUSABLE = CANDIDATES.map((c) => `${c}:not([disabled]):not([tabindex="-1"])`).join(', ')

/** The controls inside `root` that Tab can reach, in document order. */
export const focusableIn = (root: ParentNode) => [...root.querySelectorAll<HTMLElement>(FOCUSABLE)]
