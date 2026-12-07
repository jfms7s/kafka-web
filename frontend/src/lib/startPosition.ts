/**
 * Where a consume starts: the rules shared by the snapshot (Messages tab) and the live stream
 * (Live tab), as the backend shares them in `services/consume.validate_start`.
 */

/** Every start mode the backend knows. The live stream has no `earliest`. */
export type StartMode = 'latest' | 'earliest' | 'offset' | 'timestamp'

/** The start-position inputs of a form, each as the text the user typed or picked. */
export interface StartForm<Mode extends StartMode = StartMode> {
  start: Mode
  offset: string
  timestamp: string // datetime-local value
  partition: string // '' = all partitions
}

/** The start-position parameters of a request. */
export interface StartParams<Mode extends StartMode = StartMode> {
  start: Mode
  offset?: number
  timestamp?: number // epoch ms
  partition?: number
}

export const isInteger = (text: string) => /^-?\d+$/.test(text.trim())

/** A datetime-local value as epoch milliseconds in the browser's time zone; NaN if not a date. */
export const epochMs = (local: string) => new Date(local).getTime()

/** The first thing missing before the form can be sent, or null when it is complete. */
export function missingStartInput(form: StartForm): string | null {
  if (form.start === 'offset') {
    if (form.partition === '') return 'start=offset needs a partition.'
    if (!isInteger(form.offset)) return 'start=offset needs an offset.'
  }
  if (form.start === 'timestamp' && Number.isNaN(epochMs(form.timestamp))) {
    return 'start=timestamp needs a date and time.'
  }
  return null
}

/** Only the parameters that apply to the chosen start mode: stale inputs never leak through. */
export function startParams<Mode extends StartMode>(form: StartForm<Mode>): StartParams<Mode> {
  const params: StartParams<Mode> = { start: form.start }
  if (form.start === 'offset') params.offset = Number(form.offset)
  if (form.start === 'timestamp') params.timestamp = epochMs(form.timestamp)
  if (form.partition !== '') params.partition = Number(form.partition)
  return params
}
