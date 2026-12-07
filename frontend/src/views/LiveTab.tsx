import { useMemo, useState } from 'react'
import type { FormEvent } from 'react'
import { useTopicConfig } from '../api/hooks/topics'
import { LIVE_BUFFER_SIZE, useLiveStream } from '../api/hooks/useLiveStream'
import type { LiveParams, LiveStatus } from '../api/hooks/useLiveStream'
import { MessageTable } from '../components/MessageTable'
import { StartPositionFields } from '../components/StartPositionFields'
import { missingStartInput, startParams } from '../lib/startPosition'
import type { StartForm } from '../lib/startPosition'

type StartMode = LiveParams['start']
type Form = StartForm<StartMode>

const INITIAL: Form = { start: 'latest', offset: '', timestamp: '', partition: '' }

const START_MODES: Record<StartMode, string> = {
  latest: 'latest (new messages only)',
  offset: 'offset',
  timestamp: 'timestamp',
}

const BUTTON = 'rounded px-4 py-1.5 text-sm disabled:opacity-40'

const STATUS_STYLE: Record<LiveStatus, string> = {
  idle: 'bg-slate-100 text-slate-600',
  connecting: 'bg-amber-100 text-amber-800',
  live: 'bg-green-100 text-green-800',
  closed: 'bg-slate-200 text-slate-700',
  error: 'bg-red-100 text-red-800',
}

export function LiveTab({ cluster, topic }: { cluster: string; topic: string }) {
  const [form, setForm] = useState<Form>(INITIAL)
  const [autoScroll, setAutoScroll] = useState(true)
  const partitions = useTopicConfig(cluster, topic).data?.partitions
  const params = useMemo(() => startParams(form), [form])
  const live = useLiveStream({ cluster, topic, params })

  const running = live.status === 'connecting' || live.status === 'live'
  const missing = missingStartInput(form)
  const submit = (event: FormEvent) => {
    event.preventDefault()
    if (missing === null && !running) live.start()
  }

  const count = live.messages.length
  return (
    <div className="space-y-4">
      <form onSubmit={submit} className="flex flex-wrap items-end gap-4">
        <StartPositionFields
          form={form}
          onChange={(change) => setForm((current) => ({ ...current, ...change }))}
          modes={START_MODES}
          partitions={partitions}
          disabled={running}
        />
        <button
          type="submit"
          disabled={missing !== null || running}
          className={`${BUTTON} bg-slate-900 text-white hover:bg-slate-700`}
        >
          Start
        </button>
        <button
          type="button"
          onClick={live.stop}
          disabled={!running}
          className={`${BUTTON} border border-slate-300 hover:bg-slate-50`}
        >
          Stop
        </button>
        {missing && <p className="self-center text-sm text-slate-500">{missing}</p>}
      </form>

      <div className="flex flex-wrap items-center gap-4 text-sm">
        <span
          role="status"
          aria-label="Stream status"
          className={`rounded-full px-2.5 py-0.5 font-medium ${STATUS_STYLE[live.status]}`}
        >
          {live.status}
        </span>
        <span className="text-slate-600">
          {count} {count === 1 ? 'message' : 'messages'}
        </span>
        <span className="text-slate-500">
          (the browser keeps the last {LIVE_BUFFER_SIZE.toLocaleString('en-US')})
        </span>
        <span className="text-slate-600">Dropped by server: {live.dropped}</span>
        <label className="ml-auto flex items-center gap-2 text-slate-600">
          <input
            type="checkbox"
            checked={autoScroll}
            onChange={(e) => setAutoScroll(e.target.checked)}
          />
          Auto-scroll
        </label>
      </div>

      {live.error && (
        <p role="alert" className={live.status === 'error' ? 'text-red-700' : 'text-slate-700'}>
          {live.error.message}
        </p>
      )}
      {count > 0 && <MessageTable messages={live.messages} followTail={autoScroll} />}
    </div>
  )
}
