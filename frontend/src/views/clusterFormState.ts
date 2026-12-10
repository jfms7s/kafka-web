import type { FieldErrors } from '../api/fieldErrors'
import type { ClusterInput, ClusterView } from '../api/hooks/clusters'

export type Protocol = ClusterInput['security_protocol'] & string
export type Mechanism = ClusterInput['sasl_mechanism'] & string

export const TRUSTSTORE_REQUIRED = 'Truststore is required for TLS'
export const NO_PASSWORD = 'Password is required (none is saved)'

export const usesTls = (p: Protocol) => p === 'SSL' || p === 'SASL_SSL'
export const usesSasl = (p: Protocol) => p === 'SASL_PLAINTEXT' || p === 'SASL_SSL'

export interface FormState {
  name: string
  env: string
  region: string
  bootstrapServers: string
  protocol: Protocol
  mechanism: Mechanism
  username: string
  password: string
  pastedTruststore: string
  truststorePassword: string
  readOnly: boolean
  extra: string
}

export const formatExtra = (extra: Record<string, string>) =>
  Object.entries(extra)
    .map(([key, value]) => `${key}=${value}`)
    .join('\n')

/** Parse `key=value` lines; returns the failing line number instead on malformed input. */
export function parseExtra(text: string): { value: Record<string, string> } | { badLine: number } {
  const value: Record<string, string> = {}
  const lines = text.split('\n')
  for (const [index, line] of lines.entries()) {
    if (!line.trim()) continue
    const eq = line.indexOf('=')
    const key = eq > 0 ? line.slice(0, eq).trim() : ''
    if (!key) return { badLine: index + 1 }
    value[key] = line.slice(eq + 1).trim()
  }
  return { value }
}

const blankState = (): FormState => ({
  name: '',
  env: '',
  region: '',
  bootstrapServers: '',
  protocol: 'PLAINTEXT',
  mechanism: 'PLAIN',
  username: '',
  password: '',
  pastedTruststore: '',
  truststorePassword: '',
  readOnly: false,
  extra: '',
})

/** The form's initial values: blank for a new cluster, the saved ones (never secrets) for an edit. */
export function initialState(saved?: ClusterView): FormState {
  if (!saved) return blankState()
  return {
    ...blankState(),
    name: saved.name,
    env: saved.env,
    region: saved.region ?? '',
    bootstrapServers: saved.bootstrap_servers,
    protocol: saved.security_protocol,
    mechanism: saved.sasl_mechanism ?? 'PLAIN',
    username: saved.sasl_username ?? '',
    readOnly: saved.read_only,
    extra: formatExtra(saved.extra),
  }
}

/** Whether the saved cluster (when editing) already has a truststore, so a new one is optional. */
export const hasSavedTruststore = (saved?: ClusterView) => (saved?.truststore?.length ?? 0) > 0

/** What the request body depends on besides the typed values. */
export interface BuildContext {
  /** Base64 of the chosen truststore file, if one was read. */
  fileBase64?: string
  hasSavedPassword: boolean
  hasSavedTruststore: boolean
}

export type BuildResult = { ok: true; input: ClusterInput } | { ok: false; problems: FieldErrors }

type ExtraParse = ReturnType<typeof parseExtra>

function findProblems(
  form: FormState,
  truststore: string,
  extra: ExtraParse,
  context: BuildContext,
): FieldErrors {
  const problems: FieldErrors = {}
  if (usesTls(form.protocol) && !truststore && !context.hasSavedTruststore) {
    problems.truststore = TRUSTSTORE_REQUIRED
  }
  if (usesSasl(form.protocol) && !form.password && !context.hasSavedPassword) {
    problems.sasl_password = NO_PASSWORD
  }
  if ('badLine' in extra) problems.extra = `Line ${extra.badLine} must look like key=value`
  return problems
}

/** The SASL fields of the body; a blank password is left out so the server keeps the saved one. */
function saslFields(form: FormState): Partial<ClusterInput> {
  const fields: Partial<ClusterInput> = {
    sasl_mechanism: form.mechanism,
    sasl_username: form.username,
  }
  if (form.password) fields.sasl_password = form.password
  return fields
}

/** The truststore fields of the body; blank ones are left out so the server keeps the saved ones. */
function tlsFields(form: FormState, truststore: string): Partial<ClusterInput> {
  const fields: Partial<ClusterInput> = {}
  if (truststore) fields.truststore_base64 = truststore
  if (form.truststorePassword) fields.truststore_password = form.truststorePassword
  return fields
}

/** Validate the form and build the request body; the per-field problems when it is invalid. */
export function buildClusterInput(form: FormState, context: BuildContext): BuildResult {
  const truststore = context.fileBase64 ?? form.pastedTruststore.trim()
  const extra = parseExtra(form.extra)
  const problems = findProblems(form, truststore, extra, context)
  if ('badLine' in extra || Object.keys(problems).length > 0) return { ok: false, problems }

  const input: ClusterInput = {
    name: form.name,
    env: form.env.trim(),
    region: form.region.trim() || null,
    bootstrap_servers: form.bootstrapServers.trim(),
    security_protocol: form.protocol,
    read_only: form.readOnly,
    extra: extra.value,
  }
  if (usesSasl(form.protocol)) Object.assign(input, saslFields(form))
  if (usesTls(form.protocol)) Object.assign(input, tlsFields(form, truststore))
  return { ok: true, input }
}
