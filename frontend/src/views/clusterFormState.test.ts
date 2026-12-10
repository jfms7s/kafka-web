import { describe, expect, it } from 'vitest'
import { clusterView } from '../test/api'
import {
  buildClusterInput,
  formatExtra,
  hasSavedTruststore,
  initialState,
  NO_PASSWORD,
  parseExtra,
  TRUSTSTORE_REQUIRED,
} from './clusterFormState'
import type { BuildContext, FormState } from './clusterFormState'

const form = (overrides: Partial<FormState> = {}): FormState => ({
  ...initialState(),
  name: 'dev',
  env: ' dev ',
  bootstrapServers: ' localhost:9092 ',
  ...overrides,
})
const context = (overrides: Partial<BuildContext> = {}): BuildContext => ({
  hasSavedPassword: false,
  hasSavedTruststore: false,
  ...overrides,
})

describe('initialState', () => {
  it('is blank and PLAINTEXT for a new cluster', () => {
    expect(initialState()).toEqual({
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
  })

  it('takes the saved values and never pre-fills secrets', () => {
    const saved = clusterView({
      name: 'stg',
      env: 'stg',
      region: 'eu',
      bootstrap_servers: 'b:9094',
      security_protocol: 'SASL_SSL',
      sasl_mechanism: 'SCRAM-SHA-256',
      sasl_username: 'svc',
      has_sasl_password: true,
      read_only: true,
      extra: { 'client.rack': 'r1', debug: 'all' },
    })
    expect(initialState(saved)).toEqual({
      name: 'stg',
      env: 'stg',
      region: 'eu',
      bootstrapServers: 'b:9094',
      protocol: 'SASL_SSL',
      mechanism: 'SCRAM-SHA-256',
      username: 'svc',
      password: '',
      pastedTruststore: '',
      truststorePassword: '',
      readOnly: true,
      extra: 'client.rack=r1\ndebug=all',
    })
  })

  it('falls back to blanks for the saved fields that are null', () => {
    const saved = clusterView({ region: null, sasl_mechanism: null, sasl_username: null })
    expect(initialState(saved)).toMatchObject({ region: '', mechanism: 'PLAIN', username: '' })
  })
})

describe('hasSavedTruststore', () => {
  it.each([
    ['a new cluster', undefined, false],
    ['no truststore', clusterView({ truststore: null }), false],
    ['an empty truststore', clusterView({ truststore: [] }), false],
    [
      'saved certificates',
      clusterView({ truststore: [{ subject: 'CN=x', not_after: '2030-01-01T00:00:00Z' }] }),
      true,
    ],
  ])('for %s', (_label, saved, expected) => {
    expect(hasSavedTruststore(saved)).toBe(expected)
  })
})

describe('formatExtra and parseExtra', () => {
  it('round-trips key=value lines', () => {
    const extra = { 'client.rack': 'r1', debug: 'all' }
    expect(parseExtra(formatExtra(extra))).toEqual({ value: extra })
  })

  it('skips blank lines and trims keys and values', () => {
    expect(parseExtra('a = 1\n\n  \n b=2=3 ')).toEqual({ value: { a: '1', b: '2=3' } })
  })

  it.each([
    ['no equals sign', 'ok=1\nnope', 2],
    ['an empty key', '=1', 1],
    ['a blank key', ' =1', 1],
  ])('reports the line of %s', (_label, text, badLine) => {
    expect(parseExtra(text)).toEqual({ badLine })
  })
})

describe('buildClusterInput', () => {
  it('builds a plaintext body with trimmed values and a null empty region', () => {
    expect(buildClusterInput(form(), context())).toEqual({
      ok: true,
      input: {
        name: 'dev',
        env: 'dev',
        region: null,
        bootstrap_servers: 'localhost:9092',
        security_protocol: 'PLAINTEXT',
        read_only: false,
        extra: {},
      },
    })
  })

  it('ignores SASL and truststore values the protocol does not use', () => {
    const result = buildClusterInput(
      form({ password: 'pw', pastedTruststore: 'QUJD', truststorePassword: 'tp' }),
      context(),
    )
    expect(result).toMatchObject({ ok: true })
    expect(Object.keys((result as { input: object }).input)).toEqual([
      'name',
      'env',
      'region',
      'bootstrap_servers',
      'security_protocol',
      'read_only',
      'extra',
    ])
  })

  it('adds the SASL fields, leaving a blank password out', () => {
    const base = form({ protocol: 'SASL_PLAINTEXT', mechanism: 'SCRAM-SHA-256', username: 'svc' })
    expect(buildClusterInput({ ...base, password: 'pw' }, context())).toMatchObject({
      ok: true,
      input: { sasl_mechanism: 'SCRAM-SHA-256', sasl_username: 'svc', sasl_password: 'pw' },
    })
    const kept = buildClusterInput(base, context({ hasSavedPassword: true }))
    expect(kept).toMatchObject({
      ok: true,
      input: { sasl_mechanism: 'SCRAM-SHA-256', sasl_username: 'svc' },
    })
    expect((kept as { input: object }).input).not.toHaveProperty('sasl_password')
  })

  it('requires a SASL password when none is saved', () => {
    const result = buildClusterInput(form({ protocol: 'SASL_PLAINTEXT' }), context())
    expect(result).toEqual({ ok: false, problems: { sasl_password: NO_PASSWORD } })
  })

  it('requires a truststore for TLS unless one is saved', () => {
    const tls = form({ protocol: 'SSL' })
    expect(buildClusterInput(tls, context())).toEqual({
      ok: false,
      problems: { truststore: TRUSTSTORE_REQUIRED },
    })
    expect(buildClusterInput(tls, context({ hasSavedTruststore: true }))).toMatchObject({
      ok: true,
    })
  })

  it('prefers the chosen file over the pasted truststore and adds its password', () => {
    const tls = form({ protocol: 'SSL', pastedTruststore: ' QUJD ', truststorePassword: 'tp' })
    expect(buildClusterInput(tls, context({ fileBase64: 'RklMRQ==' }))).toMatchObject({
      ok: true,
      input: { truststore_base64: 'RklMRQ==', truststore_password: 'tp' },
    })
    expect(buildClusterInput(tls, context())).toMatchObject({
      ok: true,
      input: { truststore_base64: 'QUJD', truststore_password: 'tp' },
    })
  })

  it('reports every problem at once, including a malformed extra line', () => {
    const result = buildClusterInput(
      form({ protocol: 'SASL_SSL', extra: 'a=1\nbroken' }),
      context(),
    )
    expect(result).toEqual({
      ok: false,
      problems: {
        truststore: TRUSTSTORE_REQUIRED,
        sasl_password: NO_PASSWORD,
        extra: 'Line 2 must look like key=value',
      },
    })
  })

  it('sends the parsed extra properties and the read-only flag', () => {
    expect(buildClusterInput(form({ extra: 'a=1', readOnly: true }), context())).toMatchObject({
      ok: true,
      input: { extra: { a: '1' }, read_only: true },
    })
  })
})
