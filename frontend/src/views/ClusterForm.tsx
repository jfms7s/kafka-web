import { useLayoutEffect, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useNavigate, useParams } from 'react-router'
import { applyFieldError } from '../api/fieldErrors'
import type { FieldErrors } from '../api/fieldErrors'
import {
  useCluster,
  useCreateCluster,
  useTestCluster,
  useUpdateCluster,
} from '../api/hooks/clusters'
import type { ClusterInput, ClusterView } from '../api/hooks/clusters'
import { ConfirmDialog } from '../components/ConfirmDialog'
import { Field } from '../components/Field'
import { useToast } from '../components/Toasts'
import { FORM_INPUT } from '../components/styles'
import { isProductionEnv, needsWritableConfirmation } from '../lib/writeProtection'
import {
  buildClusterInput,
  hasSavedTruststore,
  initialState,
  usesSasl,
  usesTls,
} from './clusterFormState'
import type { FormState, Mechanism, Protocol } from './clusterFormState'

const PROTOCOLS: Protocol[] = ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL']
const MECHANISMS: Mechanism[] = ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512']
/** Mirrors ALLOWED_EXTRA_KEYS in backend/kafka_web/config/models.py; the server rejects any other key. */
const EXTRA_HINT =
  'Allowed keys: client.rack, debug, isolation.level, socket.timeout.ms, socket.keepalive.enable, ' +
  'socket.connection.setup.timeout.ms, metadata.max.age.ms, topic.metadata.refresh.interval.ms, ' +
  'request.timeout.ms, message.timeout.ms, fetch.max.bytes, max.partition.fetch.bytes, ' +
  'fetch.wait.max.ms, fetch.min.bytes, receive.message.max.bytes, message.max.bytes, linger.ms, ' +
  'batch.size, batch.num.messages, compression.type, broker.address.family, ' +
  'reconnect.backoff.ms, reconnect.backoff.max.ms'
const KEEP_HINT = 'Leave blank to keep the saved value'
/**
 * The API field names this form shows an error under, when their input is rendered; errors for
 * any other field, or for a field whose fieldset is hidden, are toasted.
 */
const BASE_FIELDS = ['name', 'env', 'region', 'bootstrap_servers', 'security_protocol', 'extra']
const SASL_FIELDS = ['sasl_mechanism', 'sasl_username', 'sasl_password']
const TLS_FIELDS = ['truststore', 'truststore_password']

type SetField = <K extends keyof FormState>(key: K, value: FormState[K]) => void

type TestResult = { ok: true } | { ok: false; message: string }

function readAsBase64(file: File): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader()
    reader.onerror = () => reject(reader.error ?? new Error('Could not read the file'))
    reader.onload = () => {
      const url = String(reader.result)
      resolve(url.slice(url.indexOf(',') + 1)) // strip the "data:<type>;base64," prefix
    }
    reader.readAsDataURL(file)
  })
}

export function ClusterForm() {
  const { name } = useParams()
  return name ? <EditLoader name={name} /> : <FormBody />
}

function EditLoader({ name }: { name: string }) {
  // A cached copy may be stale, and a full PUT from a stale form would silently revert changes
  // (e.g. read-only), so the form is only seeded once a fetch made after mounting has landed.
  const { data, isError, error, isFetchedAfterMount } = useCluster(name, true, {
    refetchOnMount: 'always',
  })
  // Once seeded, later background refetches must neither unmount the form nor reset what the
  // user has typed (`FormBody` reads `saved` only for its initial state).
  const [seeded, setSeeded] = useState(false)
  if (!seeded && isFetchedAfterMount && !isError && data) setSeeded(true)

  if (seeded && data) return <FormBody key={name} saved={data} />
  if (isError) {
    return (
      <p className="text-red-700">
        Could not load cluster “{name}”: {error.message}.{' '}
        <Link to="/" className="underline">
          Back to clusters
        </Link>
      </p>
    )
  }
  return <p className="text-slate-500">Loading cluster…</p>
}

interface FieldsetProps {
  form: FormState
  errors: FieldErrors
  set: SetField
}

function SaslFieldset({
  form,
  errors,
  set,
  hasSavedPassword,
}: FieldsetProps & { hasSavedPassword: boolean }) {
  return (
    <fieldset className="space-y-5 rounded border border-slate-200 p-4">
      <legend className="px-1 text-sm font-medium text-slate-600">SASL</legend>
      <Field look="form" label="SASL mechanism" id="f-sasl_mechanism" error={errors.sasl_mechanism}>
        {(props) => (
          <select
            {...props}
            value={form.mechanism}
            onChange={(e) => set('mechanism', e.target.value as Mechanism)}
            className={FORM_INPUT}
          >
            {MECHANISMS.map((m) => (
              <option key={m}>{m}</option>
            ))}
          </select>
        )}
      </Field>
      <Field look="form" label="SASL username" id="f-sasl_username" error={errors.sasl_username}>
        {(props) => (
          <input
            {...props}
            required
            autoComplete="off"
            value={form.username}
            onChange={(e) => set('username', e.target.value)}
            className={FORM_INPUT}
          />
        )}
      </Field>
      <Field look="form" label="SASL password" id="f-sasl_password" error={errors.sasl_password}>
        {(props) => (
          <input
            {...props}
            type="password"
            required={!hasSavedPassword}
            autoComplete="new-password"
            placeholder={hasSavedPassword ? KEEP_HINT : ''}
            value={form.password}
            onChange={(e) => set('password', e.target.value)}
            className={FORM_INPUT}
          />
        )}
      </Field>
    </fieldset>
  )
}

function TruststoreFieldset({
  form,
  errors,
  set,
  saved,
  fileChosen,
  onFile,
}: FieldsetProps & {
  saved?: ClusterView
  fileChosen: boolean
  onFile: (chosen: File | undefined) => void
}) {
  const editing = saved !== undefined
  return (
    <fieldset className="space-y-5 rounded border border-slate-200 p-4">
      <legend className="px-1 text-sm font-medium text-slate-600">Truststore</legend>
      {hasSavedTruststore(saved) && (
        <div className="text-sm text-slate-700">
          <p className="font-medium">Saved truststore</p>
          <ul className="mt-1 list-disc pl-5">
            {saved?.truststore?.map((cert) => (
              <li key={`${cert.subject}${cert.not_after}`}>
                {cert.subject} — expires {cert.not_after.slice(0, 10)}
              </li>
            ))}
          </ul>
        </div>
      )}
      <Field look="form" label="Truststore file" id="f-truststore_file">
        {(props) => (
          <input
            {...props}
            type="file"
            onChange={(e) => onFile(e.target.files?.[0])}
            className="block w-full text-sm"
          />
        )}
      </Field>
      <Field look="form" label="Truststore (base64)" id="f-truststore" error={errors.truststore}>
        {(props) => (
          <textarea
            {...props}
            rows={3}
            disabled={fileChosen}
            placeholder={
              editing ? 'Leave blank to keep the saved truststore' : 'or paste the base64 content'
            }
            value={form.pastedTruststore}
            onChange={(e) => set('pastedTruststore', e.target.value)}
            className={`${FORM_INPUT} font-mono text-xs`}
          />
        )}
      </Field>
      <Field look="form" label="Truststore password" id="f-truststore_password" error={errors.truststore_password}>
        {(props) => (
          <input
            {...props}
            type="password"
            autoComplete="new-password"
            placeholder={editing ? 'Only needed with a new truststore; leave blank to keep' : 'if the store has one'}
            value={form.truststorePassword}
            onChange={(e) => set('truststorePassword', e.target.value)}
            className={FORM_INPUT}
          />
        )}
      </Field>
    </fieldset>
  )
}

function FormBody({ saved }: { saved?: ClusterView }) {
  const editing = saved !== undefined
  const navigate = useNavigate()
  const toast = useToast()
  const create = useCreateCluster()
  const update = useUpdateCluster(saved?.name ?? '')
  const testConnection = useTestCluster()

  const [form, setForm] = useState<FormState>(() => initialState(saved))
  const [file, setFile] = useState<{ name: string; base64: string } | null>(null)
  const [reading, setReading] = useState(false)
  const [readOnlyTouched, setReadOnlyTouched] = useState(false)
  const [errors, setErrors] = useState<FieldErrors>({})
  const [testResult, setTestResult] = useState<TestResult | null>(null)
  /** An edit that leaves a cluster writable on production, waiting for the typed name. */
  const [awaitingName, setAwaitingName] = useState<ClusterInput | null>(null)

  // Any edit invalidates a previous or pending test: its verdict was about the values as they were
  // then. `formVersion` counts edits so a test that resolves after one can tell.
  const formVersion = useRef(0)
  function edited() {
    formVersion.current++
    setTestResult(null)
  }

  const set: SetField = (key, value) => {
    edited()
    setForm((current) => ({ ...current, [key]: value }))
  }

  const tls = usesTls(form.protocol)
  const sasl = usesSasl(form.protocol)
  const shownFields = [...BASE_FIELDS, ...(sasl ? SASL_FIELDS : []), ...(tls ? TLS_FIELDS : [])]
  // The fields on screen now, for a save that fails after the protocol changed under it.
  const shownFieldsNow = useRef(shownFields)
  useLayoutEffect(() => {
    shownFieldsNow.current = shownFields
  })
  const hasSavedPassword = saved?.has_sasl_password === true
  const savedTruststore = hasSavedTruststore(saved)

  function changeEnv(env: string) {
    edited()
    setForm((current) => ({
      ...current,
      env,
      readOnly: !readOnlyTouched && isProductionEnv(env) ? true : current.readOnly,
    }))
  }

  // Numbers each file choice, so a slow read never overwrites a file chosen after it.
  const latestRead = useRef(0)

  async function chooseFile(chosen: File | undefined) {
    edited()
    const read = ++latestRead.current
    if (!chosen) {
      setFile(null)
      setReading(false)
      return
    }
    setReading(true)
    try {
      const base64 = await readAsBase64(chosen)
      if (read === latestRead.current) setFile({ name: chosen.name, base64 })
    } catch (error) {
      if (read === latestRead.current) toast.error(error)
    } finally {
      if (read === latestRead.current) setReading(false)
    }
  }

  /** Validate and build the request body; null (with `errors` set) when invalid. */
  function build(): ClusterInput | null {
    const result = buildClusterInput(form, {
      fileBase64: file?.base64,
      hasSavedPassword,
      hasSavedTruststore: savedTruststore,
    })
    setErrors(result.ok ? {} : result.problems)
    return result.ok ? result.input : null
  }

  async function save(input: ClusterInput, confirmName?: string) {
    try {
      await (editing
        ? update.mutateAsync({ ...input, confirm_name: confirmName })
        : create.mutateAsync(input))
      await navigate('/')
    } catch (error) {
      applyFieldError(error, shownFieldsNow.current, setErrors, toast.error)
    }
  }

  async function submit(event: FormEvent) {
    event.preventDefault()
    const input = build()
    if (!input) return
    // A cluster can only be, or stay, writable on production without the typed name if it already
    // was writable on production; otherwise the server refuses the save without `confirm_name`, so
    // it waits for the name. The rule (a) / (b) is spelled out on `needsWritableConfirmation`.
    if (editing && needsWritableConfirmation(saved, { env: input.env, read_only: input.read_only ?? false })) {
      setAwaitingName(input)
      return
    }
    await save(input)
  }

  function confirmWritable(typed: string) {
    const input = awaitingName
    setAwaitingName(null)
    if (input) void save(input, typed)
  }

  async function runTest() {
    const input = build()
    if (!input) return
    setTestResult(null)
    const version = formVersion.current
    try {
      await testConnection.mutateAsync({ input, existing: saved?.name })
      if (version === formVersion.current) setTestResult({ ok: true })
    } catch (error) {
      // A verdict on values the user has since edited would mislead, so it is dropped.
      if (version !== formVersion.current) return
      // The status line below reports every failure, so nothing is toasted; a known field also
      // gets the error under its input.
      applyFieldError(error, shownFields, setErrors, () => {})
      setTestResult({ ok: false, message: error instanceof Error ? error.message : 'Test failed' })
    }
  }

  const saving = create.isPending || update.isPending

  return (
    <>
      <form onSubmit={submit} className="max-w-2xl space-y-5">
        <h1 className="text-2xl font-semibold text-slate-900">
          {editing ? `Edit cluster ${saved.name}` : 'Add cluster'}
        </h1>

        <Field look="form" label="Name" id="f-name" error={errors.name}>
          {(props) => (
            <input
              {...props}
              required
              disabled={editing}
              pattern="[a-z0-9][a-z0-9\-]{0,62}"
              title="Lowercase letters, digits and hyphens; cannot be changed later"
              value={form.name}
              onChange={(e) => set('name', e.target.value)}
              className={FORM_INPUT}
            />
          )}
        </Field>
        <Field look="form" label="Environment" id="f-env" error={errors.env}>
          {(props) => (
            <input
              {...props}
              required
              placeholder="qa, stg, prd…"
              value={form.env}
              onChange={(e) => changeEnv(e.target.value)}
              className={FORM_INPUT}
            />
          )}
        </Field>
        <Field look="form" label="Region" id="f-region" error={errors.region}>
          {(props) => (
            <input
              {...props}
              placeholder="optional"
              value={form.region}
              onChange={(e) => set('region', e.target.value)}
              className={FORM_INPUT}
            />
          )}
        </Field>
        <Field look="form" label="Bootstrap servers" id="f-bootstrap_servers" error={errors.bootstrap_servers}>
          {(props) => (
            <input
              {...props}
              required
              placeholder="host1:9092,host2:9092"
              value={form.bootstrapServers}
              onChange={(e) => set('bootstrapServers', e.target.value)}
              className={FORM_INPUT}
            />
          )}
        </Field>
        <Field look="form" label="Security protocol" id="f-security_protocol" error={errors.security_protocol}>
          {(props) => (
            <select
              {...props}
              value={form.protocol}
              onChange={(e) => set('protocol', e.target.value as Protocol)}
              className={FORM_INPUT}
            >
              {PROTOCOLS.map((p) => (
                <option key={p}>{p}</option>
              ))}
            </select>
          )}
        </Field>

        {sasl && (
          <SaslFieldset
            form={form}
            errors={errors}
            set={set}
            hasSavedPassword={hasSavedPassword}
          />
        )}

        {tls && (
          <TruststoreFieldset
            form={form}
            errors={errors}
            set={set}
            saved={saved}
            fileChosen={file !== null}
            onFile={(chosen) => void chooseFile(chosen)}
          />
        )}

        <Field look="form" label="Extra properties (one key=value per line)" id="f-extra" hint={EXTRA_HINT} error={errors.extra}>
          {(props) => (
            <textarea
              {...props}
              rows={3}
              placeholder="librdkafka tuning properties"
              value={form.extra}
              onChange={(e) => set('extra', e.target.value)}
              className={`${FORM_INPUT} font-mono text-xs`}
            />
          )}
        </Field>

        <label className="flex items-center gap-2 text-sm text-slate-800">
          <input
            type="checkbox"
            checked={form.readOnly}
            onChange={(e) => {
              setReadOnlyTouched(true)
              set('readOnly', e.target.checked) // also clears a stale test result
            }}
          />
          Read-only
        </label>

        <div className="flex flex-wrap items-center gap-3">
          <button
            type="submit"
            disabled={saving || reading}
            className="rounded bg-slate-900 px-4 py-2 text-sm font-medium text-white hover:bg-slate-700 disabled:opacity-50"
          >
            Save
          </button>
          <button
            type="button"
            onClick={() => void runTest()}
            disabled={testConnection.isPending || reading}
            className="rounded border border-slate-300 px-4 py-2 text-sm hover:bg-slate-50 disabled:opacity-50"
          >
            Test connection
          </button>
          <Link to="/" className="px-2 py-2 text-sm text-slate-600 underline">
            Cancel
          </Link>
          <span role="status" className="text-sm">
            {testConnection.isPending && <span className="text-slate-500">Testing…</span>}
            {testResult?.ok === true && <span className="text-green-700">Connection OK</span>}
            {testResult?.ok === false && (
              <span className="text-red-700">Connection failed: {testResult.message}</span>
            )}
          </span>
        </div>
      </form>

      {/* Outside the form, so Enter in the dialog's input does not submit the form again. */}
      <ConfirmDialog
        open={awaitingName !== null}
        title="Make a production cluster writable"
        description={`Saving leaves ${saved?.name ?? ''} writable, with a production env before or after the edit: publishing, offset resets and group changes will be allowed on it.`}
        expected={saved?.name ?? ''}
        confirmLabel="Make writable"
        busy={saving}
        onConfirm={confirmWritable}
        onCancel={() => setAwaitingName(null)}
      />
    </>
  )
}
