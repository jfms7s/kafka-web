import { useMemo, useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useNavigate, useParams } from 'react-router'
import { applyFieldError } from '../api/fieldErrors'
import type { FieldErrors } from '../api/fieldErrors'
import {
  groupsPath,
  useDeleteGroup,
  useGroup,
  usePreviewReset,
  useResetOffsets,
} from '../api/hooks/groups'
import type {
  GroupDetail as GroupDetailView,
  GroupOffset,
  ResetSpec,
  ResetStrategy,
  ResetTarget,
} from '../api/hooks/groups'
import { useWriteGuard } from '../api/hooks/writeGuard'
import type { WriteGuard } from '../api/hooks/writeGuard'
import { ConfirmDialog } from '../components/ConfirmDialog'
import { Field } from '../components/Field'
import { GroupStateBadge } from '../components/GroupStateBadge'
import { useToast } from '../components/Toasts'
import { BUTTON, INPUT, TABLE, TH } from '../components/styles'
import { epochMs } from '../lib/startPosition'

const UNKNOWN = '—'

export function GroupDetail() {
  const { cluster = '', group = '' } = useParams()
  const { data, error, isPending, isFetching, refetch } = useGroup(cluster, group)
  const guard = useWriteGuard(
    cluster,
    'This cluster is read-only, so group offsets and groups cannot be changed.',
  )

  return (
    <div>
      <p className="text-sm">
        <Link
          to={groupsPath(cluster)}
          className="text-slate-600 underline-offset-2 hover:underline"
        >
          ← Consumer Groups
        </Link>
      </p>
      <div className="mt-2 mb-4 flex items-center justify-between gap-4">
        <div className="flex items-center gap-3">
          <h1 className="font-mono text-2xl font-semibold break-all text-slate-900">{group}</h1>
          {data && <GroupStateBadge state={data.state} />}
          {data && <span className="text-sm text-slate-500">{data.type}</span>}
        </div>
        <button
          type="button"
          onClick={() => void refetch()}
          disabled={isFetching}
          className={BUTTON}
        >
          Refresh
        </button>
      </div>

      {isPending && <p className="text-slate-500">Loading group…</p>}
      {error && <p className="text-red-700">Could not load the group: {error.message}</p>}
      {data && (
        <div className="space-y-8">
          <Members detail={data} />
          <Offsets detail={data} />
          <Actions
            cluster={cluster}
            group={group}
            detail={data}
            guard={guard}
          />
        </div>
      )}
    </div>
  )
}

function Members({ detail }: { detail: GroupDetailView }) {
  return (
    <section aria-labelledby="group-members">
      <h2 id="group-members" className="mb-2 text-lg font-semibold text-slate-900">
        Members
      </h2>
      {detail.members.length === 0 ? (
        <p className="text-sm text-slate-600">No active members.</p>
      ) : (
        <table aria-label="Members" className={TABLE}>
          <thead className="bg-slate-100 text-left text-slate-600">
            <tr>
              <th className={TH}>Member id</th>
              <th className={TH}>Client id</th>
              <th className={TH}>Host</th>
              <th className={TH}>Assigned partitions</th>
            </tr>
          </thead>
          <tbody>
            {detail.members.map((m) => (
              <tr key={m.member_id} className="border-t border-slate-100">
                <td className="px-3 py-2 font-mono break-all">{m.member_id}</td>
                <td className="px-3 py-2">{m.client_id}</td>
                <td className="px-3 py-2">{m.host}</td>
                <td className="px-3 py-2 font-mono">
                  {m.assignments.map((a) => `${a.topic}-${a.partition}`).join(', ')}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  )
}

function Offsets({ detail }: { detail: GroupDetailView }) {
  const known = detail.offsets.filter((o) => o.lag !== null)
  const totalLag = known.reduce((sum, o) => sum + (o.lag ?? 0), 0)
  const unknown = detail.offsets.length - known.length
  return (
    <section aria-labelledby="group-offsets">
      <div className="mb-2 flex items-baseline gap-4">
        <h2 id="group-offsets" className="text-lg font-semibold text-slate-900">
          Offsets
        </h2>
        <p className="text-sm font-medium text-slate-800">Total lag: {totalLag}</p>
        {unknown > 0 && (
          <p className="text-sm text-slate-500">
            {unknown} {unknown === 1 ? 'partition' : 'partitions'} with unknown lag
          </p>
        )}
      </div>
      {detail.offsets.length === 0 ? (
        <p className="text-sm text-slate-600">This group has no committed offsets.</p>
      ) : (
        <table aria-label="Offsets" className={TABLE}>
          <thead className="bg-slate-100 text-left text-slate-600">
            <tr>
              <th className={TH}>Topic</th>
              <th className={TH}>Partition</th>
              <th className={TH}>Committed</th>
              <th className={TH}>End</th>
              <th className={TH}>Lag</th>
            </tr>
          </thead>
          <tbody>
            {detail.offsets.map((o) => (
              <tr key={`${o.topic}/${o.partition}`} className="border-t border-slate-100">
                <td className="px-3 py-2 font-mono">{o.topic}</td>
                <td className="px-3 py-2">{o.partition}</td>
                <td className="px-3 py-2">{o.committed ?? UNKNOWN}</td>
                <td className="px-3 py-2">{o.end ?? UNKNOWN}</td>
                <td className="px-3 py-2">{o.lag ?? UNKNOWN}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  )
}

interface ActionsProps {
  cluster: string
  group: string
  detail: GroupDetailView
  guard: WriteGuard
}

/** Why the write actions are unavailable, or null when they are. */
function blockedReason(guard: WriteGuard, state: string): string | null {
  if (!guard.allowed) return guard.reason
  if (state !== 'empty') {
    return `The group must be empty (it is ${state}); stop its consumers first.`
  }
  return null
}

function Actions({ cluster, group, detail, guard }: ActionsProps) {
  const toast = useToast()
  const navigate = useNavigate()
  const remove = useDeleteGroup(cluster, group)
  const [deleting, setDeleting] = useState(false)
  const blocked = blockedReason(guard, detail.state)

  const confirmDelete = (confirm: string) =>
    remove.mutate(confirm, {
      onSuccess: () => {
        toast.success(`Deleted group ${group}.`)
        void navigate(groupsPath(cluster))
      },
      onError: (failure) => {
        toast.error(failure)
        setDeleting(false)
      },
    })

  return (
    <section aria-labelledby="group-actions" className="space-y-4">
      <h2 id="group-actions" className="text-lg font-semibold text-slate-900">
        Actions
      </h2>
      {blocked && (
        <p className="rounded border border-amber-300 bg-amber-50 p-3 text-sm text-amber-900">
          {blocked}
        </p>
      )}

      <ResetForm cluster={cluster} group={group} detail={detail} blocked={blocked} />

      <div>
        <span title={blocked ?? undefined}>
          <button
            type="button"
            disabled={blocked !== null || remove.isPending}
            onClick={() => setDeleting(true)}
            className="rounded border border-red-300 px-3 py-1.5 text-sm text-red-700 hover:bg-red-50 disabled:cursor-not-allowed disabled:opacity-40"
          >
            Delete group
          </button>
        </span>
      </div>

      <ConfirmDialog
        open={deleting}
        title="Delete group"
        description={`Deletes ${group} and all its committed offsets. This cannot be undone.`}
        expected={group}
        confirmLabel="Delete group"
        busy={remove.isPending}
        onConfirm={confirmDelete}
        onCancel={() => setDeleting(false)}
      />
    </section>
  )
}

const STRATEGY_LABELS: Record<ResetStrategy, string> = {
  earliest: 'earliest',
  latest: 'latest',
  timestamp: 'timestamp',
  to_offset: 'to offset',
  shift_by: 'shift by',
}

/** One partition row of the reset form: whether it is reset and, for to_offset, to where. */
interface RowState {
  selected: boolean
  target: string
}

/** The API field names the reset form shows an error under; others are toasted. */
const RESET_FIELDS = ['topic', 'timestamp', 'shift']
/** The fields of `RESET_FIELDS` the form has an input for under `strategy`. */
const shownResetFields = (strategy: ResetStrategy): string[] => [
  'topic',
  ...(strategy === 'timestamp' ? ['timestamp'] : []),
  ...(strategy === 'shift_by' ? ['shift'] : []),
]

const rowKey = (o: GroupOffset) => `${o.topic}/${o.partition}`
const defaultRow = (o: GroupOffset): RowState => ({
  selected: true,
  target: o.committed === null ? '' : String(o.committed),
})
/** A whole number typed in decimal (no `1e3`, `0x1F`), within JS's exact integer range. */
const asOffset = (text: string): number | null => {
  const trimmed = text.trim()
  const value = Number(trimmed)
  return /^-?\d+$/.test(trimmed) && Number.isSafeInteger(value) ? value : null
}

interface ResetFormProps {
  cluster: string
  group: string
  detail: GroupDetailView
  blocked: string | null
}

/**
 * Reset one topic's partitions: all or some, to earliest / latest / a timestamp, to explicit
 * offsets or by a shift. The resolved targets are previewed before the typed confirmation.
 */
function ResetForm({ cluster, group, detail, blocked }: ResetFormProps) {
  const toast = useToast()
  const preview = usePreviewReset(cluster, group)
  const reset = useResetOffsets(cluster, group)

  const topics = useMemo(
    () => [...new Set(detail.offsets.map((o) => o.topic))].sort(),
    [detail.offsets],
  )
  const [topicChoice, setTopic] = useState('')
  const [strategy, setStrategy] = useState<ResetStrategy>('latest')
  const [timestamp, setTimestamp] = useState('')
  const [shift, setShift] = useState('')
  const [rowEdits, setRowEdits] = useState<Record<string, RowState>>({})
  const [formError, setFormError] = useState<string | null>(null)
  const [fieldErrors, setFieldErrors] = useState<FieldErrors>({})
  const [plan, setPlan] = useState<{ spec: ResetSpec; targets: ResetTarget[] } | null>(null)

  const topic = topics.includes(topicChoice) ? topicChoice : (topics[0] ?? '')
  const partitions = detail.offsets
    .filter((o) => o.topic === topic)
    .sort((a, b) => a.partition - b.partition)
  const row = (o: GroupOffset) => rowEdits[rowKey(o)] ?? defaultRow(o)
  const editRow = (o: GroupOffset, change: Partial<RowState>) =>
    setRowEdits((current) => ({ ...current, [rowKey(o)]: { ...row(o), ...change } }))
  const chosen = partitions.filter((o) => row(o).selected)

  /** Drop the server's field errors except those `keep` accepts. */
  const keepFieldErrors = (keep: (name: string) => boolean) =>
    setFieldErrors((current) =>
      Object.fromEntries(Object.entries(current).filter(([name]) => keep(name))),
    )
  // An edited field's error is about the old value, so it goes.
  const clearFieldError = (name: string) => keepFieldErrors((other) => other !== name)
  // A field the new strategy hides takes its error with it: it must not linger unseen and
  // reappear with the field.
  const changeStrategy = (next: ResetStrategy) => {
    setStrategy(next)
    const shown = shownResetFields(next)
    keepFieldErrors((name) => shown.includes(name))
  }

  /** The request body, or the reason the form is not ready. */
  function buildSpec(): ResetSpec | string {
    if (chosen.length === 0) return 'Choose at least one partition'
    const spec: ResetSpec = { topic, strategy }
    if (strategy === 'timestamp') {
      const millis = epochMs(timestamp)
      if (Number.isNaN(millis)) return 'Timestamp is required'
      spec.timestamp = millis
    }
    if (strategy === 'shift_by') {
      const by = asOffset(shift)
      if (by === null) return 'Shift must be a whole number'
      spec.shift = by
    }
    if (strategy === 'to_offset') {
      const targets = chosen.map((o) => ({ partition: o.partition, offset: asOffset(row(o).target) }))
      const bad = targets.find((t) => t.offset === null || t.offset < 0)
      if (bad) return `Partition ${bad.partition} needs a target offset of 0 or more`
      spec.partitions = targets.map((t) => ({ partition: t.partition, offset: t.offset as number }))
    } else if (chosen.length < partitions.length) {
      spec.partitions = chosen.map((o) => ({ partition: o.partition }))
    }
    return spec
  }

  const requestReset = (event: FormEvent) => {
    event.preventDefault()
    const spec = buildSpec()
    if (typeof spec === 'string') {
      setFormError(spec)
      return
    }
    setFormError(null)
    setFieldErrors({})
    preview.mutate(spec, {
      onSuccess: (targets) => setPlan({ spec, targets }),
      onError: (failure) => applyFieldError(failure, RESET_FIELDS, setFieldErrors, toast.error),
    })
  }

  // Commit exactly the previewed targets, not the request again: if the log or the committed
  // offsets moved since the preview, re-resolving would commit something the user never saw.
  const confirmReset = (confirm: string) => {
    if (!plan || reset.isPending) return
    const partitions = plan.targets.map((t) => ({ partition: t.partition, offset: t.target }))
    reset.mutate(
      { topic: plan.spec.topic, strategy: 'to_offset', partitions, confirm },
      {
        onSuccess: () => toast.success(`Offsets of ${group} reset.`),
        onError: (failure) => applyFieldError(failure, RESET_FIELDS, setFieldErrors, toast.error),
        onSettled: () => setPlan(null),
      },
    )
  }

  return (
    <>
      <form onSubmit={requestReset} className="space-y-3">
        <div className="flex flex-wrap items-end gap-4">
          <Field label="Topic" error={fieldErrors.topic}>
            {(props) => (
              <select
                {...props}
                value={topic}
                onChange={(e) => {
                  setTopic(e.target.value)
                  clearFieldError('topic')
                }}
                className={INPUT}
              >
                {topics.map((t) => (
                  <option key={t} value={t}>
                    {t}
                  </option>
                ))}
              </select>
            )}
          </Field>
          <Field label="Strategy">
            {(props) => (
              <select
                {...props}
                value={strategy}
                onChange={(e) => changeStrategy(e.target.value as ResetStrategy)}
                className={INPUT}
              >
                {Object.entries(STRATEGY_LABELS).map(([value, label]) => (
                  <option key={value} value={value}>
                    {label}
                  </option>
                ))}
              </select>
            )}
          </Field>
          {strategy === 'timestamp' && (
            <Field label="Timestamp" error={fieldErrors.timestamp}>
              {(props) => (
                <input
                  {...props}
                  type="datetime-local"
                  value={timestamp}
                  onChange={(e) => {
                    setTimestamp(e.target.value)
                    clearFieldError('timestamp')
                  }}
                  className={INPUT}
                />
              )}
            </Field>
          )}
          {strategy === 'shift_by' && (
            <Field label="Shift by" error={fieldErrors.shift}>
              {(props) => (
                <input
                  {...props}
                  inputMode="numeric"
                  placeholder="-1000 rewinds, 1 skips one"
                  value={shift}
                  onChange={(e) => {
                    setShift(e.target.value)
                    clearFieldError('shift')
                  }}
                  className={INPUT}
                />
              )}
            </Field>
          )}
          <span title={blocked ?? undefined}>
            <button
              type="submit"
              disabled={blocked !== null || topics.length === 0 || preview.isPending || reset.isPending}
              className={BUTTON}
            >
              Reset offsets
            </button>
          </span>
        </div>
        {formError && <p className="text-sm text-red-700">{formError}</p>}

        {partitions.length > 0 && (
          <table aria-label="Partitions to reset" className={TABLE}>
            <thead className="bg-slate-100 text-left text-slate-600">
              <tr>
                <th className={TH}>Reset</th>
                <th className={TH}>Partition</th>
                <th className={TH}>Committed</th>
                <th className={TH}>End</th>
                {strategy === 'to_offset' && <th className={TH}>Target</th>}
              </tr>
            </thead>
            <tbody>
              {partitions.map((o) => (
                <tr key={rowKey(o)} className="border-t border-slate-100">
                  <td className="px-3 py-2">
                    <input
                      type="checkbox"
                      aria-label={`Reset partition ${o.partition}`}
                      checked={row(o).selected}
                      onChange={(e) => editRow(o, { selected: e.target.checked })}
                    />
                  </td>
                  <td className="px-3 py-2">{o.partition}</td>
                  <td className="px-3 py-2">{o.committed ?? UNKNOWN}</td>
                  <td className="px-3 py-2">{o.end ?? UNKNOWN}</td>
                  {strategy === 'to_offset' && (
                    <td className="flex items-center gap-2 px-3 py-2">
                      <input
                        aria-label={`Target offset of partition ${o.partition}`}
                        inputMode="numeric"
                        value={row(o).target}
                        disabled={!row(o).selected}
                        onChange={(e) => editRow(o, { target: e.target.value })}
                        className={`${INPUT} w-32`}
                      />
                      <button
                        type="button"
                        aria-label={`Skip one on partition ${o.partition}`}
                        title="Committed offset + 1: skips the next message"
                        disabled={!row(o).selected || o.committed === null}
                        onClick={() =>
                          o.committed !== null && editRow(o, { target: String(o.committed + 1) })
                        }
                        className={BUTTON}
                      >
                        Skip one
                      </button>
                    </td>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </form>

      <ConfirmDialog
        open={plan !== null}
        title="Reset offsets"
        description={
          plan
            ? `Resets ${group} on topic ${plan.spec.topic} (${STRATEGY_LABELS[plan.spec.strategy]}). Consumers will resume from these offsets; partitions not listed keep theirs.`
            : ''
        }
        expected={group}
        confirmLabel="Reset offsets"
        busy={reset.isPending}
        onConfirm={confirmReset}
        onCancel={() => setPlan(null)}
      >
        <ul aria-label="Reset targets" className="mt-3 max-h-48 overflow-y-auto font-mono text-sm">
          {plan?.targets.map((t) => (
            <li key={t.partition} className={t.clamped ? 'text-amber-800' : 'text-slate-800'}>
              partition {t.partition}: {t.current ?? 'none'} → {t.target}
              {t.clamped && ' (clamped to the log)'}
            </li>
          ))}
        </ul>
      </ConfirmDialog>
    </>
  )
}
