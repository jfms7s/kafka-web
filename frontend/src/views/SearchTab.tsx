import { useMemo, useState } from 'react'
import type { FormEvent } from 'react'
import type { FieldErrors } from '../api/fieldErrors'
import { useTopicConfig } from '../api/hooks/topics'
import { SEARCH_DEFAULTS, SEARCH_MAX, useSearch } from '../api/hooks/useSearch'
import type { EndReason, SearchParams, SearchPredicate, Truncated } from '../api/hooks/useSearch'
import { messageId } from '../components/decoded'
import { Field } from '../components/Field'
import { MessageTable } from '../components/MessageTable'
import { StartPositionFields } from '../components/StartPositionFields'
import { BUTTON, BUTTON_PRIMARY, INPUT } from '../components/styles'
import { epochMs, missingStartInput, startParams } from '../lib/startPosition'
import type { StartForm } from '../lib/startPosition'

type StartMode = SearchParams['start']
type Kind = SearchPredicate['kind']

interface Form extends StartForm<StartMode> {
  kind: Kind
  needle: string
  header: string
  endTimestamp: string // datetime-local value; '' = no end
  maxScanned: string
  maxSeconds: string
  maxMatches: string
}

const INITIAL: Form = {
  kind: 'value_contains',
  needle: '',
  header: '',
  start: 'earliest',
  offset: '',
  timestamp: '',
  partition: '',
  endTimestamp: '',
  maxScanned: String(SEARCH_DEFAULTS.max_scanned),
  maxSeconds: String(SEARCH_DEFAULTS.max_seconds),
  maxMatches: String(SEARCH_DEFAULTS.max_matches),
}

const KINDS: Record<Kind, string> = {
  value_contains: 'value contains',
  key_contains: 'key contains',
  key_equals: 'key equals',
  header_equals: 'header equals',
}

const START_MODES: Record<StartMode, string> = {
  earliest: 'earliest',
  timestamp: 'timestamp',
  offset: 'offset',
}

/** Server `field` names the form has an input for, mapped to the input that shows the error. */
const ERROR_INPUT: Record<string, string> = {
  'predicate.kind': 'kind',
  'predicate.needle': 'needle',
  'predicate.header': 'header',
  end_timestamp: 'endTimestamp',
  offset: 'offset',
  timestamp: 'timestamp',
  partition: 'partition',
  max_scanned: 'maxScanned',
  max_seconds: 'maxSeconds',
  max_matches: 'maxMatches',
}

const count = (n: number) => n.toLocaleString('en-US')
const matchesText = (n: number) => `${count(n)} ${n === 1 ? 'match' : 'matches'}`

/** The first thing missing before the search can be sent, or null when the form is complete. */
function missingInput(form: Form): string | null {
  if (form.needle === '') return 'Enter what to search for.'
  if (form.kind === 'header_equals' && form.header.trim() === '') return 'Enter the header name.'
  if (form.endTimestamp !== '' && Number.isNaN(epochMs(form.endTimestamp))) {
    return 'The end time is not a valid date and time.'
  }
  return missingStartInput(form)
}

const limit = (text: string, fallback: number) => (text.trim() === '' ? fallback : Number(text))

function buildRequest(form: Form): SearchParams {
  const request: SearchParams = {
    ...startParams(form),
    predicate: {
      kind: form.kind,
      needle: form.needle,
      header: form.kind === 'header_equals' ? form.header.trim() : null,
    },
    max_scanned: limit(form.maxScanned, SEARCH_DEFAULTS.max_scanned),
    max_seconds: limit(form.maxSeconds, SEARCH_DEFAULTS.max_seconds),
    max_matches: limit(form.maxMatches, SEARCH_DEFAULTS.max_matches),
  }
  if (form.endTimestamp !== '') request.end_timestamp = epochMs(form.endTimestamp)
  return request
}

interface EndFacts {
  scanned: number
  matched: number
  seconds: number
}

const END_TEXT: Record<EndReason, (facts: EndFacts) => string> = {
  end_of_range: () => 'Reached the end of the range.',
  max_scanned: ({ scanned }) =>
    `Stopped at the ${count(scanned)}-message cap; narrow the time range to scan the rest.`,
  max_seconds: ({ seconds }) => `Stopped after ${seconds} s.`,
  max_matches: ({ matched }) => `Stopped at ${matchesText(matched)}.`,
  cancelled: () => 'Cancelled.',
}

type Search = ReturnType<typeof useSearch>

/** A server error that names an input shows under it; any other error shows as a line below. */
function splitError(error: Search['error']): { errors: FieldErrors; formError: string | null } {
  if (!error) return { errors: {}, formError: null }
  const inputKey = error.field ? ERROR_INPUT[error.field] : undefined
  return inputKey
    ? { errors: { [inputKey]: error.message }, formError: null }
    : { errors: {}, formError: error.message }
}

function truncatedById(matches: Search['matches']): Map<string, Truncated> {
  const byId = new Map<string, Truncated>()
  for (const { message, truncated } of matches) {
    if (truncated) byId.set(messageId(message), truncated)
  }
  return byId
}

function progressText(progress: NonNullable<Search['progress']>): string {
  const { scanned, estimate, matched, rate, elapsedMs } = progress
  const percent = Math.min(100, Math.floor((scanned / Math.max(estimate, 1)) * 100))
  const of = estimate > 0 ? ` of ~${count(estimate)} (${percent}%)` : ''
  return `Scanned ${count(scanned)}${of} · ${matchesText(matched)} · ${count(Math.round(rate))} msg/s · ${Math.round(elapsedMs / 1000)} s`
}

interface LimitFieldProps {
  label: string
  error: string | undefined
  value: string
  max: number
  width: string
  disabled: boolean
  onChange: (value: string) => void
}

function LimitField({ label, error, value, max, width, disabled, onChange }: LimitFieldProps) {
  return (
    <Field label={label} error={error}>
      {(props) => (
        <input
          {...props}
          type="number"
          min={1}
          max={max}
          value={value}
          onChange={(e) => onChange(e.target.value)}
          disabled={disabled}
          className={`${INPUT} ${width}`}
        />
      )}
    </Field>
  )
}

export function SearchTab({ cluster, topic }: { cluster: string; topic: string }) {
  const [form, setForm] = useState<Form>(INITIAL)
  const [submittedSeconds, setSubmittedSeconds] = useState(SEARCH_DEFAULTS.max_seconds)
  const partitions = useTopicConfig(cluster, topic).data?.partitions
  const search = useSearch(cluster, topic)
  const change = (patch: Partial<Form>) => setForm((current) => ({ ...current, ...patch }))

  const { running, progress, end } = search
  const missing = missingInput(form)
  const submit = (event: FormEvent) => {
    event.preventDefault()
    if (missing !== null || running) return
    const request = buildRequest(form)
    setSubmittedSeconds(request.max_seconds)
    search.start(request)
  }

  const { errors, formError } = splitError(search.error)
  const messages = useMemo(() => search.matches.map((m) => m.message), [search.matches])
  const truncated = useMemo(() => truncatedById(search.matches), [search.matches])

  return (
    <div className="space-y-4">
      <form onSubmit={submit} className="space-y-4">
        <div className="flex flex-wrap items-end gap-4">
          <Field label="Match" error={errors.kind}>
            {(props) => (
              <select
                {...props}
                value={form.kind}
                onChange={(e) => change({ kind: e.target.value as Kind })}
                disabled={running}
                className={INPUT}
              >
                {Object.entries<string>(KINDS).map(([value, label]) => (
                  <option key={value} value={value}>
                    {label}
                  </option>
                ))}
              </select>
            )}
          </Field>
          {form.kind === 'header_equals' && (
            <Field label="Header name" error={errors.header}>
              {(props) => (
                <input
                  {...props}
                  type="text"
                  value={form.header}
                  onChange={(e) => change({ header: e.target.value })}
                  disabled={running}
                  className={`${INPUT} w-48`}
                />
              )}
            </Field>
          )}
          <Field label="Needle" error={errors.needle}>
            {(props) => (
              <input
                {...props}
                type="text"
                value={form.needle}
                onChange={(e) => change({ needle: e.target.value })}
                disabled={running}
                className={`${INPUT} w-72`}
              />
            )}
          </Field>
        </div>

        <div className="flex flex-wrap items-end gap-4">
          <StartPositionFields
            form={form}
            onChange={change}
            modes={START_MODES}
            partitions={partitions}
            disabled={running}
            errors={errors}
          />
          <Field label="End time (optional)" error={errors.endTimestamp}>
            {(props) => (
              <input
                {...props}
                type="datetime-local"
                value={form.endTimestamp}
                onChange={(e) => change({ endTimestamp: e.target.value })}
                disabled={running}
                className={INPUT}
              />
            )}
          </Field>
        </div>

        <details>
          <summary className="cursor-pointer text-sm text-slate-600">Limits</summary>
          <div className="mt-3 flex flex-wrap items-end gap-4">
            <LimitField
              label="Max scanned"
              error={errors.maxScanned}
              value={form.maxScanned}
              max={SEARCH_MAX.max_scanned}
              width="w-36"
              disabled={running}
              onChange={(maxScanned) => change({ maxScanned })}
            />
            <LimitField
              label="Max seconds"
              error={errors.maxSeconds}
              value={form.maxSeconds}
              max={SEARCH_MAX.max_seconds}
              width="w-28"
              disabled={running}
              onChange={(maxSeconds) => change({ maxSeconds })}
            />
            <LimitField
              label="Max matches"
              error={errors.maxMatches}
              value={form.maxMatches}
              max={SEARCH_MAX.max_matches}
              width="w-28"
              disabled={running}
              onChange={(maxMatches) => change({ maxMatches })}
            />
          </div>
        </details>

        <div className="flex flex-wrap items-center gap-4">
          <button type="submit" disabled={missing !== null || running} className={BUTTON_PRIMARY}>
            Search
          </button>
          <button type="button" onClick={search.stop} disabled={!running} className={BUTTON}>
            Cancel
          </button>
          {missing && <p className="text-sm text-slate-500">{missing}</p>}
        </div>
      </form>

      {running && (
        <p role="status" className="text-sm text-slate-600">
          {progress ? progressText(progress) : 'Searching…'}
        </p>
      )}
      {end && (
        <p role="status" className="text-sm text-slate-700">
          {END_TEXT[end.reason]({ ...end, seconds: submittedSeconds })} Scanned{' '}
          {count(end.scanned)}, {matchesText(end.matched)}.
        </p>
      )}
      {formError && (
        <p role="alert" className="text-red-700">
          {formError}
        </p>
      )}
      {messages.length > 0 && <MessageTable messages={messages} truncated={truncated} />}
    </div>
  )
}
