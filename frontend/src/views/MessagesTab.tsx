import { useDeferredValue, useEffect, useMemo, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { applyFieldError } from '../api/fieldErrors'
import type { FieldErrors } from '../api/fieldErrors'
import { SNAPSHOT_MAX_COUNT, SNAPSHOT_MAX_TIMEOUT_S, useSnapshot } from '../api/hooks/messages'
import type { MessageView, SnapshotQuery } from '../api/hooks/messages'
import { useTopicConfig } from '../api/hooks/topics'
import { decodedText } from '../components/decoded'
import { Field } from '../components/Field'
import { MessageTable } from '../components/MessageTable'
import { StartPositionFields } from '../components/StartPositionFields'
import { BUTTON, BUTTON_PRIMARY, INPUT } from '../components/styles'
import { useToast } from '../components/Toasts'
import { missingStartInput, startParams } from '../lib/startPosition'
import type { StartForm } from '../lib/startPosition'

type StartMode = NonNullable<SnapshotQuery['start']>

interface Form extends StartForm<StartMode> {
  count: string
  timeout: string
}

const INITIAL: Form = {
  count: '100',
  timeout: '10',
  start: 'latest',
  offset: '',
  timestamp: '',
  partition: '',
}

/** The inputs a snapshot error's `field` can name; any other error is toasted. */
const FORM_FIELDS = ['count', 'timeout', 'offset', 'timestamp', 'partition']

const START_MODES: Record<StartMode, string> = {
  latest: 'latest',
  earliest: 'earliest',
  offset: 'offset',
  timestamp: 'timestamp',
}

/** The snapshot query: start, count and timeout, then the rest of the start position. */
function toQuery(form: Form): SnapshotQuery {
  const { start, ...position } = startParams(form)
  const query: SnapshotQuery = { start }
  if (form.count !== '') query.count = Number(form.count)
  if (form.timeout !== '') query.timeout = Number(form.timeout)
  return { ...query, ...position }
}

/** A message with its key and value lowercased once, so filtering doesn't redo it per keystroke. */
interface Searchable {
  message: MessageView
  key: string
  value: string
}

function toSearchable(message: MessageView): Searchable {
  return {
    message,
    key: decodedText(message.key).toLowerCase(),
    value: decodedText(message.value).toLowerCase(),
  }
}

export function MessagesTab({ cluster, topic }: { cluster: string; topic: string }) {
  const [form, setForm] = useState<Form>(INITIAL)
  const [filter, setFilter] = useState('')
  const [exportNote, setExportNote] = useState<string | null>(null)
  const [errors, setErrors] = useState<FieldErrors>({})
  const toast = useToast()
  const partitions = useTopicConfig(cluster, topic).data?.partitions
  const snapshot = useSnapshot(cluster, topic)
  // The pending snapshot's controller: a snapshot can run for over a minute, so leaving the tab
  // or fetching again cancels it rather than leaving it running.
  const inFlight = useRef<AbortController | null>(null)
  useEffect(() => () => inFlight.current?.abort(), [])

  const set = <K extends keyof Form>(key: K, value: Form[K]) =>
    setForm((current) => ({ ...current, [key]: value }))

  const loaded = snapshot.data
  const searchable = useMemo(() => loaded?.map(toSearchable), [loaded])
  // Deferred: typing stays responsive while a large result is filtered.
  const deferredFilter = useDeferredValue(filter.trim())
  const needle = deferredFilter.toLowerCase()
  const shown = useMemo(
    () =>
      searchable && needle
        ? searchable
            .filter((s) => s.key.includes(needle) || s.value.includes(needle))
            .map((s) => s.message)
        : loaded,
    [loaded, searchable, needle],
  )

  const missing = missingStartInput(form)
  const submit = (event: FormEvent) => {
    event.preventDefault()
    if (missing !== null) return
    setErrors({})
    inFlight.current?.abort()
    const controller = new AbortController()
    inFlight.current = controller
    snapshot.mutate(
      { query: toQuery(form), signal: controller.signal },
      {
        onError: (failure) => {
          if (!controller.signal.aborted) {
            applyFieldError(failure, FORM_FIELDS, setErrors, toast.error)
          }
        },
      },
    )
  }

  const json = () => JSON.stringify(shown ?? [], null, 2)
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(json())
      setExportNote('Copied to the clipboard.')
    } catch {
      setExportNote('Could not copy to the clipboard.')
    }
  }
  const download = () => {
    const url = URL.createObjectURL(new Blob([json()], { type: 'application/json' }))
    const link = document.createElement('a')
    link.href = url
    link.download = `${topic}-messages.json`
    document.body.append(link)
    link.click()
    link.remove()
    URL.revokeObjectURL(url)
  }

  const nothingToExport = !shown || shown.length === 0
  return (
    <div className="space-y-4">
      <form onSubmit={submit} className="flex flex-wrap items-end gap-4">
        <Field label="Count" error={errors.count}>
          {(props) => (
            <input
              {...props}
              type="number"
              min={1}
              max={SNAPSHOT_MAX_COUNT}
              value={form.count}
              onChange={(e) => set('count', e.target.value)}
              className={`${INPUT} w-24`}
            />
          )}
        </Field>
        <Field label="Timeout (s)" error={errors.timeout}>
          {(props) => (
            <input
              {...props}
              type="number"
              min={1}
              max={SNAPSHOT_MAX_TIMEOUT_S}
              value={form.timeout}
              onChange={(e) => set('timeout', e.target.value)}
              className={`${INPUT} w-24`}
            />
          )}
        </Field>
        <StartPositionFields
          form={form}
          onChange={(change) => setForm((current) => ({ ...current, ...change }))}
          modes={START_MODES}
          partitions={partitions}
          errors={errors}
        />
        <button
          type="submit"
          disabled={missing !== null || snapshot.isPending}
          className={BUTTON_PRIMARY}
        >
          Fetch
        </button>
        {missing && <p className="self-center text-sm text-slate-500">{missing}</p>}
      </form>

      {snapshot.isPending && <p className="text-slate-500">Fetching messages…</p>}

      <div className="flex flex-wrap items-center gap-3">
        <input
          type="search"
          aria-label="Filter messages"
          placeholder="Filter loaded messages…"
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          className={`${INPUT} w-72`}
        />
        {loaded && (
          <p className="text-sm text-slate-500">
            {needle
              ? `${shown?.length ?? 0} of ${loaded.length} messages`
              : `${loaded.length} ${loaded.length === 1 ? 'message' : 'messages'}`}
          </p>
        )}
        <div className="ml-auto flex items-center gap-2">
          <span role="status" className="text-sm text-slate-500">
            {exportNote}
          </span>
          <button type="button" onClick={() => void copy()} disabled={nothingToExport} className={BUTTON}>
            Copy JSON
          </button>
          <button type="button" onClick={download} disabled={nothingToExport} className={BUTTON}>
            Download JSON
          </button>
        </div>
      </div>
      {loaded?.length === 0 && <p className="text-slate-600">No messages found.</p>}
      {loaded && loaded.length > 0 && shown?.length === 0 && (
        <p className="text-slate-600">No loaded message matches “{deferredFilter}”.</p>
      )}
      {shown && shown.length > 0 && <MessageTable messages={shown} />}
    </div>
  )
}
