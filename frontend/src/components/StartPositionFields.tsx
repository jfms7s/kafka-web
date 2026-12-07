import type { StartForm, StartMode } from '../lib/startPosition'
import { Field } from './Field'

const INPUT = 'rounded border border-slate-300 px-2 py-1.5 text-sm'

interface StartPositionFieldsProps<Mode extends StartMode> {
  form: StartForm<Mode>
  /** Called with the one input that changed. */
  onChange: (change: Partial<StartForm<Mode>>) => void
  /** The start modes offered, in order, each with the text its option shows. */
  modes: Record<Mode, string>
  partitions?: readonly { id: number }[]
  disabled?: boolean
}

/**
 * The Start, Offset, Timestamp and Partition inputs of a consume form. Offset and Timestamp
 * appear only for the start mode that uses them.
 */
export function StartPositionFields<Mode extends StartMode>({
  form,
  onChange,
  modes,
  partitions,
  disabled,
}: StartPositionFieldsProps<Mode>) {
  return (
    <>
      <Field label="Start">
        {(props) => (
          <select
            {...props}
            value={form.start}
            onChange={(e) => onChange({ start: e.target.value as Mode })}
            disabled={disabled}
            className={INPUT}
          >
            {Object.entries<string>(modes).map(([value, label]) => (
              <option key={value} value={value}>
                {label}
              </option>
            ))}
          </select>
        )}
      </Field>
      {form.start === 'offset' && (
        <Field label="Offset">
          {(props) => (
            <input
              {...props}
              type="number"
              min={0}
              value={form.offset}
              onChange={(e) => onChange({ offset: e.target.value })}
              disabled={disabled}
              className={`${INPUT} w-32`}
            />
          )}
        </Field>
      )}
      {form.start === 'timestamp' && (
        <Field label="Timestamp">
          {(props) => (
            <input
              {...props}
              type="datetime-local"
              value={form.timestamp}
              onChange={(e) => onChange({ timestamp: e.target.value })}
              disabled={disabled}
              className={INPUT}
            />
          )}
        </Field>
      )}
      <Field label="Partition">
        {(props) => (
          <select
            {...props}
            value={form.partition}
            onChange={(e) => onChange({ partition: e.target.value })}
            disabled={disabled}
            className={INPUT}
          >
            <option value="">All partitions</option>
            {partitions?.map((p) => (
              <option key={p.id} value={p.id}>
                {p.id}
              </option>
            ))}
          </select>
        )}
      </Field>
    </>
  )
}
