import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ToastProvider } from '../components/Toasts'
import { clusterView, type Schema } from '../test/api'
import { ClusterForm } from './ClusterForm'

type Handler = (request: Request) => Response | Promise<Response>
type User = ReturnType<typeof userEvent.setup>
let fetchMock: ReturnType<typeof vi.fn<(request: Request) => Promise<Response>>>

function mockFetch(handler: Handler = () => Response.json(clusterView())) {
  fetchMock = vi.fn(async (request: Request) => handler(request))
  vi.stubGlobal('fetch', fetchMock)
}

const callsTo = (method: string, pathname: string) =>
  fetchMock.mock.calls
    .map(([request]) => request)
    .filter((r) => r.method === method && new URL(r.url).pathname === pathname)
const bodyOf = (request: Request) => request.clone().json() as Promise<Record<string, unknown>>

function renderForm(path = '/clusters/new', prime?: (client: QueryClient) => void) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  prime?.(client)
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <ToastProvider>
          <Routes>
            <Route path="/clusters/new" element={<ClusterForm />} />
            <Route path="/clusters/:name/edit" element={<ClusterForm />} />
            <Route path="/" element={<p>cluster list</p>} />
          </Routes>
        </ToastProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return userEvent.setup()
}

const SAVED = {
  name: 'stg-eu',
  env: 'stg',
  region: 'eu-west-1',
  bootstrap_servers: 'b1:9094',
  security_protocol: 'SASL_SSL',
  sasl_mechanism: 'SCRAM-SHA-512',
  sasl_username: 'svc',
  has_sasl_password: true,
  read_only: false,
  extra: {},
  truststore: [{ subject: 'CN=Corp Root CA', not_after: '2030-05-17T12:00:00Z' }],
  usable: true,
  unusable_reason: null,
  connected: false,
} satisfies Schema<'ClusterView'>

const editHandler: Handler = () => Response.json(SAVED)

async function fillBasics(user: ReturnType<typeof userEvent.setup>) {
  await user.type(screen.getByLabelText('Name'), 'dev')
  await user.type(screen.getByLabelText('Environment'), 'dev')
  await user.type(screen.getByLabelText('Bootstrap servers'), 'localhost:9092')
}

beforeEach(() => mockFetch())
afterEach(() => vi.unstubAllGlobals())

describe('ClusterForm field visibility', () => {
  it('PLAINTEXT hides SASL and truststore fields', () => {
    renderForm()
    expect(screen.getByLabelText('Security protocol')).toHaveValue('PLAINTEXT')
    expect(screen.queryByLabelText('SASL mechanism')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('SASL username')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('SASL password')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Truststore file')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Truststore (base64)')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Truststore password')).not.toBeInTheDocument()
  })

  it('SASL_SSL shows both SASL and truststore fields', async () => {
    const user = renderForm()
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SASL_SSL')
    expect(screen.getByLabelText('SASL mechanism')).toBeInTheDocument()
    expect(screen.getByLabelText('SASL username')).toBeInTheDocument()
    expect(screen.getByLabelText('SASL password')).toBeInTheDocument()
    expect(screen.getByLabelText('Truststore file')).toBeInTheDocument()
    expect(screen.getByLabelText('Truststore (base64)')).toBeInTheDocument()
    expect(screen.getByLabelText('Truststore password')).toBeInTheDocument()
  })

  it('SSL shows the truststore but not SASL', async () => {
    const user = renderForm()
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    expect(screen.getByLabelText('Truststore file')).toBeInTheDocument()
    expect(screen.queryByLabelText('SASL mechanism')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('SASL password')).not.toBeInTheDocument()
  })

  it('SASL_PLAINTEXT shows SASL but not the truststore', async () => {
    const user = renderForm()
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SASL_PLAINTEXT')
    expect(screen.getByLabelText('SASL password')).toBeInTheDocument()
    expect(screen.queryByLabelText('Truststore file')).not.toBeInTheDocument()
  })
})

describe('ClusterForm create', () => {
  it.each(['prd', 'PRD', 'prod', 'Production'])(
    'checks read-only when the env is typed as %s',
    async (env) => {
      const user = renderForm()
      const readOnly = screen.getByLabelText('Read-only')
      expect(readOnly).not.toBeChecked()
      await user.type(screen.getByLabelText('Environment'), env)
      expect(readOnly).toBeChecked()
    },
  )

  it('leaves read-only alone for other envs', async () => {
    const user = renderForm()
    await user.type(screen.getByLabelText('Environment'), 'preprod')
    expect(screen.getByLabelText('Read-only')).not.toBeChecked()
  })

  it('does not re-check read-only once the user unchecked it', async () => {
    const user = renderForm()
    const env = screen.getByLabelText('Environment')
    await user.type(env, 'prd')
    await user.click(screen.getByLabelText('Read-only'))
    await user.clear(env)
    await user.type(env, 'prod')
    expect(screen.getByLabelText('Read-only')).not.toBeChecked()
  })

  it('posts only ClusterInput fields', async () => {
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('POST', '/api/clusters')).toHaveLength(1))
    expect(await bodyOf(callsTo('POST', '/api/clusters')[0])).toEqual({
      name: 'dev',
      env: 'dev',
      region: null,
      bootstrap_servers: 'localhost:9092',
      security_protocol: 'PLAINTEXT',
      read_only: false,
      extra: {},
    })
    expect(await screen.findByText('cluster list')).toBeInTheDocument()
  })

  it('refuses SSL without a truststore and does not call the API', async () => {
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    expect(await screen.findByText('Truststore is required for TLS')).toBeInTheDocument()
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('sends an uploaded truststore file as base64', async () => {
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    const bytes = new Uint8Array([0xfe, 0xed, 0xfe, 0xed, 1, 2, 3])
    await user.upload(
      screen.getByLabelText('Truststore file'),
      new File([bytes], 'truststore.jks', { type: 'application/octet-stream' }),
    )
    await user.type(screen.getByLabelText('Truststore password'), 'changeit')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('POST', '/api/clusters')).toHaveLength(1))
    const body = await bodyOf(callsTo('POST', '/api/clusters')[0])
    expect(body.truststore_base64).toBe('/u3+7QECAw==')
    expect(body.truststore_password).toBe('changeit')
  })

  it('keeps the file chosen last when an earlier file finishes reading after it', async () => {
    // A FileReader whose reads finish only when the test says so.
    const reads: { finish: (base64: string) => void }[] = []
    class ManualReader {
      result: string | null = null
      error: DOMException | null = null
      onload: (() => void) | null = null
      onerror: (() => void) | null = null
      readAsDataURL() {
        reads.push({
          finish: (base64) => {
            this.result = `data:application/octet-stream;base64,${base64}`
            this.onload?.()
          },
        })
      }
    }
    vi.stubGlobal('FileReader', ManualReader)
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    const input = screen.getByLabelText('Truststore file')
    await user.upload(input, new File(['first'], 'first.jks'))
    await user.upload(input, new File(['second'], 'second.jks'))
    expect(reads).toHaveLength(2)

    await act(async () => reads[1].finish('U0VDT05E'))
    await act(async () => reads[0].finish('RklSU1Q='))
    await user.click(screen.getByRole('button', { name: 'Save' }))

    await waitFor(() => expect(callsTo('POST', '/api/clusters')).toHaveLength(1))
    expect((await bodyOf(callsTo('POST', '/api/clusters')[0])).truststore_base64).toBe('U0VDT05E')
  })

  it('sends a pasted base64 truststore', async () => {
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    await user.type(screen.getByLabelText('Truststore (base64)'), 'QUJD')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('POST', '/api/clusters')).toHaveLength(1))
    expect((await bodyOf(callsTo('POST', '/api/clusters')[0])).truststore_base64).toBe('QUJD')
  })

  it('frees the pasted truststore again when the chosen file is cleared', async () => {
    const user = renderForm()
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    const input = screen.getByLabelText('Truststore file')
    await user.upload(input, new File(['x'], 'truststore.jks'))
    await waitFor(() => expect(screen.getByLabelText('Truststore (base64)')).toBeDisabled())
    await user.upload(input, [])
    await waitFor(() => expect(screen.getByLabelText('Truststore (base64)')).toBeEnabled())
    expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled()
  })

  it('toasts a file that cannot be read and leaves the form usable', async () => {
    class FailingReader {
      result: string | null = null
      error: DOMException | null = null
      onload: (() => void) | null = null
      onerror: (() => void) | null = null
      readAsDataURL() {
        this.error = new DOMException('disk gone')
        this.onerror?.()
      }
    }
    vi.stubGlobal('FileReader', FailingReader)
    const user = renderForm()
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    await user.upload(screen.getByLabelText('Truststore file'), new File(['x'], 'truststore.jks'))
    expect(await screen.findByRole('alert')).toHaveTextContent('Something went wrong')
    expect(screen.getByLabelText('Truststore (base64)')).toBeEnabled()
    expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled()
  })

  it('lists the allowed extra keys as a hint under the field', () => {
    renderForm()
    expect(screen.getByLabelText(/Extra properties/)).toHaveAccessibleDescription(
      /Allowed keys: client\.rack, debug, isolation\.level.*reconnect\.backoff\.max\.ms/,
    )
  })

  it('sends SASL credentials and parsed extra properties', async () => {
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SASL_PLAINTEXT')
    await user.selectOptions(screen.getByLabelText('SASL mechanism'), 'SCRAM-SHA-256')
    await user.type(screen.getByLabelText('SASL username'), 'svc')
    await user.type(screen.getByLabelText('SASL password'), 'pw')
    await user.type(screen.getByLabelText(/Extra properties/), 'client.rack=kw{enter}  fetch.max.bytes = 10')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('POST', '/api/clusters')).toHaveLength(1))
    expect(await bodyOf(callsTo('POST', '/api/clusters')[0])).toMatchObject({
      sasl_mechanism: 'SCRAM-SHA-256',
      sasl_username: 'svc',
      sasl_password: 'pw',
      extra: { 'client.rack': 'kw', 'fetch.max.bytes': '10' },
    })
  })

  it('renders a server field error next to the truststore field', async () => {
    mockFetch(() =>
      Response.json(
        { code: 'truststore_invalid_password', message: 'Incorrect truststore password', field: 'truststore' },
        { status: 422 },
      ),
    )
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    await user.type(screen.getByLabelText('Truststore (base64)'), 'QUJD')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    const message = await screen.findByText('Incorrect truststore password')
    expect(screen.getByLabelText('Truststore (base64)')).toHaveAccessibleDescription(
      'Incorrect truststore password',
    )
    expect(message).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument() // field error, not a toast
  })

  it.each([
    ['sasl_password', 'SASL password is wrong'],
    ['truststore', 'Truststore is unreadable'],
    ['truststore_password', 'Incorrect truststore password'],
    ['read_only', 'read_only: bad value'],
    ['extra.foo', 'extra.foo: bad value'],
  ])('toasts a server error for %s, whose input this PLAINTEXT form does not show', async (field, message) => {
    mockFetch(() => Response.json({ code: 'validation_failed', message, field }, { status: 422 }))
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Save' }))
    expect(await screen.findByRole('alert')).toHaveTextContent(message)
  })

  it('toasts a server error for a field hidden while the save was pending', async () => {
    let respond!: (response: Response) => void
    mockFetch(() => new Promise<Response>((resolve) => (respond = resolve)))
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SASL_PLAINTEXT')
    await user.type(screen.getByLabelText('SASL username'), 'svc')
    await user.type(screen.getByLabelText('SASL password'), 'pw')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('POST', '/api/clusters')).toHaveLength(1))

    await user.selectOptions(screen.getByLabelText('Security protocol'), 'PLAINTEXT')
    act(() =>
      respond(
        Response.json(
          { code: 'validation_failed', message: 'SASL password is wrong', field: 'sasl_password' },
          { status: 422 },
        ),
      ),
    )
    expect(await screen.findByRole('alert')).toHaveTextContent('SASL password is wrong')
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SASL_PLAINTEXT')
    expect(screen.getByLabelText('SASL password')).not.toHaveAccessibleDescription('SASL password is wrong')
  })

  it('toasts an error that has no field', async () => {
    mockFetch(() =>
      Response.json({ code: 'cluster_exists', message: "Cluster 'dev' already exists" }, { status: 409 }),
    )
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Save' }))
    expect(await screen.findByRole('alert')).toHaveTextContent("Cluster 'dev' already exists")
  })
})

describe('ClusterForm edit', () => {
  beforeEach(() => mockFetch(editHandler))

  it('loads the saved values, locks the name and never pre-fills secrets', async () => {
    renderForm('/clusters/stg-eu/edit')
    expect(await screen.findByDisplayValue('b1:9094')).toBeInTheDocument()
    expect(screen.getByLabelText('Name')).toHaveValue('stg-eu')
    expect(screen.getByLabelText('Name')).toBeDisabled()
    expect(screen.getByLabelText('SASL username')).toHaveValue('svc')
    expect(screen.getByLabelText('SASL password')).toHaveValue('')
    expect(screen.getByLabelText('SASL password')).toHaveAttribute(
      'placeholder',
      expect.stringMatching(/leave blank to keep/i),
    )
    expect(screen.getByLabelText('Truststore password')).toHaveValue('')
    expect(screen.getByLabelText('Truststore (base64)')).toHaveValue('')
    expect(screen.getByLabelText('Truststore (base64)')).toHaveAttribute(
      'placeholder',
      expect.stringMatching(/leave blank to keep/i),
    )
  })

  it('lists the saved truststore certificates', async () => {
    renderForm('/clusters/stg-eu/edit')
    expect(await screen.findByText('CN=Corp Root CA — expires 2030-05-17')).toBeInTheDocument()
  })

  it('does not require a new truststore and omits blank secrets on PUT', async () => {
    const user = renderForm('/clusters/stg-eu/edit')
    await screen.findByDisplayValue('b1:9094')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    const body = await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])
    expect(body).toEqual({
      name: 'stg-eu',
      env: 'stg',
      region: 'eu-west-1',
      bootstrap_servers: 'b1:9094',
      security_protocol: 'SASL_SSL',
      sasl_mechanism: 'SCRAM-SHA-512',
      sasl_username: 'svc',
      read_only: false,
      extra: {},
    })
  })

  it('shows the saved extra properties and sends them back on PUT', async () => {
    mockFetch(() => Response.json({ ...SAVED, extra: { 'client.rack': 'r1', debug: 'all' } }))
    const user = renderForm('/clusters/stg-eu/edit')
    await screen.findByDisplayValue('b1:9094')
    expect(screen.getByLabelText(/Extra properties/)).toHaveValue('client.rack=r1\ndebug=all')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    expect((await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])).extra).toEqual({
      'client.rack': 'r1',
      debug: 'all',
    })
  })

  it('checks read-only when the env is edited to prod', async () => {
    const user = renderForm('/clusters/stg-eu/edit')
    const env = await screen.findByLabelText('Environment')
    expect(screen.getByLabelText('Read-only')).not.toBeChecked()
    await user.clear(env)
    await user.type(env, 'prod')
    expect(screen.getByLabelText('Read-only')).toBeChecked()
  })

  it('does not auto-check read-only on edit once the user touched it', async () => {
    const user = renderForm('/clusters/stg-eu/edit')
    const env = await screen.findByLabelText('Environment')
    const readOnly = screen.getByLabelText('Read-only')
    await user.click(readOnly)
    await user.click(readOnly)
    await user.clear(env)
    await user.type(env, 'prd')
    expect(readOnly).not.toBeChecked()
  })
})

describe('ClusterForm turning read-only off on production', () => {
  const PRODUCTION = { ...SAVED, name: 'prd-eu', env: 'prd', read_only: true } satisfies Schema<'ClusterView'>
  const PUT_PATH = '/api/clusters/prd-eu'

  async function uncheckReadOnlyAndSave(path = '/clusters/prd-eu/edit') {
    const user = renderForm(path)
    await screen.findByDisplayValue('b1:9094')
    await user.click(screen.getByLabelText('Read-only'))
    await user.click(screen.getByRole('button', { name: 'Save' }))
    return user
  }

  it('asks for the typed cluster name and sends it as confirm_name', async () => {
    mockFetch(() => Response.json(PRODUCTION))
    const user = await uncheckReadOnlyAndSave()

    const dialog = await screen.findByRole('dialog')
    expect(callsTo('PUT', PUT_PATH)).toHaveLength(0)
    const confirm = within(dialog).getByRole('button', { name: 'Make writable' })
    await user.type(within(dialog).getByRole('textbox'), 'prd-e')
    expect(confirm).toBeDisabled()
    await user.type(within(dialog).getByRole('textbox'), 'u')
    await user.click(confirm)

    await waitFor(() => expect(callsTo('PUT', PUT_PATH)).toHaveLength(1))
    expect(await bodyOf(callsTo('PUT', PUT_PATH)[0])).toMatchObject({
      read_only: false,
      confirm_name: 'prd-eu',
    })
  })

  it('saves nothing when the confirmation is cancelled', async () => {
    mockFetch(() => Response.json(PRODUCTION))
    const user = await uncheckReadOnlyAndSave()

    await user.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Cancel' }))

    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(callsTo('PUT', PUT_PATH)).toHaveLength(0)
  })

  it('asks too when the env is changed away from production in the same edit', async () => {
    mockFetch(() => Response.json(PRODUCTION))
    const user = renderForm('/clusters/prd-eu/edit')
    const env = await screen.findByLabelText('Environment')
    await user.clear(env)
    await user.type(env, 'stg')
    await user.click(screen.getByLabelText('Read-only'))
    await user.click(screen.getByRole('button', { name: 'Save' }))

    expect(await screen.findByRole('dialog')).toBeInTheDocument()
    expect(callsTo('PUT', PUT_PATH)).toHaveLength(0)
  })

  it('does not ask on a non-production cluster', async () => {
    mockFetch(() => Response.json({ ...SAVED, read_only: true }))
    await uncheckReadOnlyAndSave('/clusters/stg-eu/edit')

    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    const body = await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])
    expect(body.read_only).toBe(false)
    expect(body).not.toHaveProperty('confirm_name')
  })
})

describe('ClusterForm keeping a cluster writable on production', () => {
  const STG_PATH = '/api/clusters/stg-eu'

  async function moveToProduction() {
    const user = renderForm('/clusters/stg-eu/edit')
    const env = await screen.findByLabelText('Environment')
    await user.clear(env)
    await user.type(env, 'prod')
    return user
  }

  it('asks when a writable cluster moved to production has read-only unticked', async () => {
    mockFetch(() => Response.json(SAVED))
    const user = await moveToProduction()
    expect(screen.getByLabelText('Read-only')).toBeChecked()
    await user.click(screen.getByLabelText('Read-only'))
    await user.click(screen.getByRole('button', { name: 'Save' }))

    const dialog = await screen.findByRole('dialog')
    expect(callsTo('PUT', STG_PATH)).toHaveLength(0)
    await user.type(within(dialog).getByRole('textbox'), 'stg-eu')
    await user.click(within(dialog).getByRole('button', { name: 'Make writable' }))

    await waitFor(() => expect(callsTo('PUT', STG_PATH)).toHaveLength(1))
    expect(await bodyOf(callsTo('PUT', STG_PATH)[0])).toMatchObject({
      env: 'prod',
      read_only: false,
      confirm_name: 'stg-eu',
    })
  })

  it('asks when read-only was unticked before the env was changed to production', async () => {
    mockFetch(() => Response.json({ ...SAVED, read_only: true }))
    const user = renderForm('/clusters/stg-eu/edit')
    await screen.findByDisplayValue('b1:9094')
    await user.click(screen.getByLabelText('Read-only'))
    const env = screen.getByLabelText('Environment')
    await user.clear(env)
    await user.type(env, 'prd')
    await user.click(screen.getByRole('button', { name: 'Save' }))

    expect(await screen.findByRole('dialog')).toBeInTheDocument()
    expect(callsTo('PUT', STG_PATH)).toHaveLength(0)
  })

  it('saves a writable cluster moved to production as read-only without asking', async () => {
    mockFetch(() => Response.json(SAVED))
    const user = await moveToProduction()
    await user.click(screen.getByRole('button', { name: 'Save' }))

    await waitFor(() => expect(callsTo('PUT', STG_PATH)).toHaveLength(1))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    const body = await bodyOf(callsTo('PUT', STG_PATH)[0])
    expect(body).toMatchObject({ env: 'prod', read_only: true })
    expect(body).not.toHaveProperty('confirm_name')
  })

  it('does not ask when an already writable production cluster is edited', async () => {
    const writable = { ...SAVED, name: 'prd-eu', env: 'prd', read_only: false } satisfies Schema<'ClusterView'>
    mockFetch(() => Response.json(writable))
    const user = renderForm('/clusters/prd-eu/edit')
    const region = await screen.findByDisplayValue('eu-west-1')
    await user.clear(region)
    await user.type(region, 'eu-central-1')
    await user.click(screen.getByRole('button', { name: 'Save' }))

    await waitFor(() => expect(callsTo('PUT', '/api/clusters/prd-eu')).toHaveLength(1))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    const body = await bodyOf(callsTo('PUT', '/api/clusters/prd-eu')[0])
    expect(body).toMatchObject({ region: 'eu-central-1', read_only: false })
    expect(body).not.toHaveProperty('confirm_name')
  })
})

describe('ClusterForm edit of an unusable or switched cluster', () => {
  it('asks again for the missing secret and truststore of an unusable cluster, then saves them', async () => {
    mockFetch((request) =>
      request.method === 'GET'
        ? Response.json(
            clusterView({
              ...SAVED,
              has_sasl_password: false,
              truststore: null,
              usable: false,
              unusable_reason: 'SASL password and truststore are missing',
            }),
          )
        : Response.json(SAVED),
    )
    const user = renderForm('/clusters/stg-eu/edit')
    const password = await screen.findByLabelText('SASL password')
    expect(password).toBeRequired()
    expect(screen.queryByText('Saved truststore')).not.toBeInTheDocument()

    fireEvent.submit(password.closest('form')!)
    expect(await screen.findByText('Password is required (none is saved)')).toBeInTheDocument()
    expect(screen.getByText('Truststore is required for TLS')).toBeInTheDocument()
    expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(0)

    await user.type(password, 'new-secret')
    await user.type(screen.getByLabelText('Truststore (base64)'), 'QUJD')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    expect(await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])).toMatchObject({
      sasl_password: 'new-secret',
      truststore_base64: 'QUJD',
    })
  })

  const SSL_SAVED = clusterView({
    ...SAVED,
    security_protocol: 'SSL',
    sasl_mechanism: null,
    sasl_username: null,
    has_sasl_password: false,
  })

  it('switching an SSL cluster to PLAINTEXT hides the truststore and sends none', async () => {
    mockFetch(() => Response.json(SSL_SAVED))
    const user = renderForm('/clusters/stg-eu/edit')
    await user.type(await screen.findByLabelText('Truststore (base64)'), 'QUJD')
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'PLAINTEXT')
    expect(screen.queryByLabelText('Truststore (base64)')).not.toBeInTheDocument()
    expect(screen.queryByText('Saved truststore')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    const body = await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])
    expect(body.security_protocol).toBe('PLAINTEXT')
    expect(body).not.toHaveProperty('truststore_base64')
    expect(body).not.toHaveProperty('truststore_password')
  })

  it('switching SSL to PLAINTEXT and back keeps the saved truststore without asking for a new one', async () => {
    mockFetch(() => Response.json(SSL_SAVED))
    const user = renderForm('/clusters/stg-eu/edit')
    const protocol = await screen.findByLabelText('Security protocol')
    await user.selectOptions(protocol, 'PLAINTEXT')
    await user.selectOptions(protocol, 'SSL')
    expect(screen.getByText('CN=Corp Root CA — expires 2030-05-17')).toBeInTheDocument()
    expect(screen.getByLabelText('Truststore (base64)')).toHaveValue('')

    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    expect(screen.queryByText('Truststore is required for TLS')).not.toBeInTheDocument()
    const body = await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])
    expect(body.security_protocol).toBe('SSL')
    expect(body).not.toHaveProperty('truststore_base64')
  })
})

describe('ClusterForm saved SASL password', () => {
  it('refuses to save a SASL cluster that has no saved password and none typed', async () => {
    mockFetch(() => Response.json({ ...SAVED, has_sasl_password: false } satisfies Schema<'ClusterView'>))
    const user = renderForm('/clusters/stg-eu/edit')
    const password = await screen.findByLabelText('SASL password')
    expect(password).not.toHaveAttribute('placeholder', expect.stringMatching(/leave blank/i))
    expect(password).toBeRequired()

    // The browser's own `required` check stops a click on Save; submit directly to reach ours.
    await user.click(screen.getByRole('button', { name: 'Save' }))
    expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(0)
    fireEvent.submit(password.closest('form')!)

    expect(await screen.findByText('Password is required (none is saved)')).toBeInTheDocument()
    expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(0)
  })

  it('accepts a typed password when none is saved', async () => {
    mockFetch(() => Response.json({ ...SAVED, has_sasl_password: false } satisfies Schema<'ClusterView'>))
    const user = renderForm('/clusters/stg-eu/edit')
    await user.type(await screen.findByLabelText('SASL password'), 'new-secret')
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    expect(await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])).toMatchObject({
      sasl_password: 'new-secret',
    })
  })

  it('requires a password when an existing non-SASL cluster is switched to SASL', async () => {
    mockFetch(() =>
      Response.json({
        ...SAVED,
        security_protocol: 'PLAINTEXT',
        sasl_mechanism: null,
        sasl_username: null,
        has_sasl_password: false,
        truststore: null,
      } satisfies Schema<'ClusterView'>),
    )
    const user = renderForm('/clusters/stg-eu/edit')
    await user.selectOptions(await screen.findByLabelText('Security protocol'), 'SASL_PLAINTEXT')
    await user.type(screen.getByLabelText('SASL username'), 'svc')
    expect(screen.getByLabelText('SASL password')).toBeRequired()
    fireEvent.submit(screen.getByLabelText('SASL password').closest('form')!)
    expect(await screen.findByText('Password is required (none is saved)')).toBeInTheDocument()
    expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(0)
  })

  it('keeps the keep-blank hint when a password is saved', async () => {
    mockFetch(editHandler)
    renderForm('/clusters/stg-eu/edit')
    expect(await screen.findByLabelText('SASL password')).toHaveAttribute(
      'placeholder',
      expect.stringMatching(/leave blank to keep/i),
    )
    expect(screen.getByLabelText('SASL password')).not.toBeRequired()
  })
})

describe('ClusterForm edit with a stale cache', () => {
  it('seeds the form from a fresh fetch, not from the cached cluster', async () => {
    // The cache still says read_only: false; the server (e.g. after another tab) says true.
    mockFetch(() => Response.json({ ...SAVED, read_only: true } satisfies Schema<'ClusterView'>))
    const user = renderForm('/clusters/stg-eu/edit', (client) =>
      client.setQueryData(['clusters', 'stg-eu'], { ...SAVED, read_only: false }),
    )
    expect(screen.queryByLabelText('Read-only')).not.toBeInTheDocument()
    expect(screen.getByText(/loading/i)).toBeInTheDocument()

    expect(await screen.findByLabelText('Read-only')).toBeChecked()
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(callsTo('PUT', '/api/clusters/stg-eu')).toHaveLength(1))
    expect(await bodyOf(callsTo('PUT', '/api/clusters/stg-eu')[0])).toMatchObject({
      read_only: true,
    })
  })

  it('shows the error when the refetch fails instead of the stale cached values', async () => {
    mockFetch(() => Response.json({ code: 'boom', message: 'Server exploded' }, { status: 500 }))
    renderForm('/clusters/stg-eu/edit', (client) =>
      client.setQueryData(['clusters', 'stg-eu'], { ...SAVED, read_only: false }),
    )
    expect(await screen.findByText(/Server exploded/)).toBeInTheDocument()
    expect(screen.queryByLabelText('Read-only')).not.toBeInTheDocument()
  })

  it('keeps the form and what was typed when a later background refetch changes the data', async () => {
    mockFetch(editHandler)
    const clientRef: { current?: QueryClient } = {}
    const user = renderForm('/clusters/stg-eu/edit', (client) => (clientRef.current = client))
    const env = await screen.findByLabelText('Environment')
    await user.clear(env)
    await user.type(env, 'qa')

    mockFetch(() => Response.json({ ...SAVED, env: 'other', read_only: true } satisfies Schema<'ClusterView'>))
    await clientRef.current!.invalidateQueries({ queryKey: ['clusters', 'stg-eu'] })

    await waitFor(() => expect(fetchMock).toHaveBeenCalled())
    expect(screen.getByLabelText('Environment')).toHaveValue('qa')
    expect(screen.getByLabelText('Read-only')).not.toBeChecked()
  })
})

describe('ClusterForm test connection', () => {
  it('posts the form values to /api/clusters/test and shows success', async () => {
    mockFetch(() => Response.json({ ok: true } satisfies Schema<'ConnectionTestView'>))
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Test connection' }))
    expect(await screen.findByText('Connection OK')).toBeInTheDocument()
    const calls = callsTo('POST', '/api/clusters/test')
    expect(calls).toHaveLength(1)
    expect(new URL(calls[0].url).search).toBe('')
    expect(await bodyOf(calls[0])).toMatchObject({ name: 'dev', bootstrap_servers: 'localhost:9092' })
    expect(callsTo('POST', '/api/clusters')).toHaveLength(0)
  })

  it.each([
    ['bootstrap servers', (user: User) => user.type(screen.getByLabelText('Bootstrap servers'), '2')],
    ['environment', (user: User) => user.type(screen.getByLabelText('Environment'), 'x')],
    ['read-only', (user: User) => user.click(screen.getByLabelText('Read-only'))],
    [
      'security protocol',
      (user: User) => user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL'),
    ],
  ])('clears a stale "Connection OK" once the %s is changed', async (_field, change) => {
    mockFetch(() => Response.json({ ok: true } satisfies Schema<'ConnectionTestView'>))
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Test connection' }))
    expect(await screen.findByText('Connection OK')).toBeInTheDocument()

    await change(user)

    expect(screen.queryByText('Connection OK')).not.toBeInTheDocument()
  })

  it('does not show "Connection OK" for a test that resolves after the form was edited', async () => {
    let respond!: (response: Response) => void
    mockFetch(() => new Promise<Response>((resolve) => (respond = resolve)))
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Test connection' }))
    await waitFor(() => expect(callsTo('POST', '/api/clusters/test')).toHaveLength(1))

    await user.type(screen.getByLabelText('Bootstrap servers'), '2')
    await act(async () => respond(Response.json({ ok: true } satisfies Schema<'ConnectionTestView'>)))

    await waitFor(() => expect(screen.queryByText('Testing…')).not.toBeInTheDocument())
    expect(screen.queryByText('Connection OK')).not.toBeInTheDocument()
  })

  it('clears a stale "Connection OK" once a truststore file is chosen', async () => {
    mockFetch(() => Response.json({ ok: true } satisfies Schema<'ConnectionTestView'>))
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    await user.type(screen.getByLabelText('Truststore (base64)'), 'cGVt')
    await user.click(screen.getByRole('button', { name: 'Test connection' }))
    expect(await screen.findByText('Connection OK')).toBeInTheDocument()

    await user.upload(
      screen.getByLabelText('Truststore file'),
      new File(['x'], 'ca.pem', { type: 'text/plain' }),
    )

    expect(screen.queryByText('Connection OK')).not.toBeInTheDocument()
  })

  it('shows the failure message inline', async () => {
    mockFetch(() =>
      Response.json({ code: 'kafka_timeout', message: 'Timed out connecting to the broker' }, { status: 504 }),
    )
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Test connection' }))
    expect(await screen.findByText(/Timed out connecting to the broker/)).toBeInTheDocument()
    expect(screen.queryByText('Connection OK')).not.toBeInTheDocument()
  })

  it('puts a failure for a known field under its input as well as in the status line', async () => {
    mockFetch(() =>
      Response.json(
        { code: 'truststore_invalid_password', message: 'Incorrect truststore password', field: 'truststore' },
        { status: 422 },
      ),
    )
    const user = renderForm()
    await fillBasics(user)
    await user.selectOptions(screen.getByLabelText('Security protocol'), 'SSL')
    await user.type(screen.getByLabelText('Truststore (base64)'), 'QUJD')
    await user.click(screen.getByRole('button', { name: 'Test connection' }))

    expect(await screen.findByRole('status')).toHaveTextContent(
      'Connection failed: Incorrect truststore password',
    )
    expect(screen.getByLabelText('Truststore (base64)')).toHaveAccessibleDescription(
      'Incorrect truststore password',
    )
    expect(screen.queryByRole('alert')).not.toBeInTheDocument() // no toast as well
  })

  it('reports a failure for a field the form does not have only in the status line', async () => {
    mockFetch(() =>
      Response.json(
        { code: 'validation_failed', message: 'acks: bad value', field: 'acks' },
        { status: 422 },
      ),
    )
    const user = renderForm()
    await fillBasics(user)
    await user.click(screen.getByRole('button', { name: 'Test connection' }))

    expect(await screen.findByRole('status')).toHaveTextContent('Connection failed: acks: bad value')
    expect(screen.getAllByText(/acks: bad value/)).toHaveLength(1)
    expect(document.querySelector('[aria-invalid]')).toBeNull()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('passes ?existing=<name> in edit mode', async () => {
    mockFetch((request) =>
      new URL(request.url).pathname === '/api/clusters/test'
        ? Response.json({ ok: true } satisfies Schema<'ConnectionTestView'>)
        : Response.json(SAVED),
    )
    const user = renderForm('/clusters/stg-eu/edit')
    await screen.findByDisplayValue('b1:9094')
    await user.click(screen.getByRole('button', { name: 'Test connection' }))
    expect(await screen.findByText('Connection OK')).toBeInTheDocument()
    expect(new URL(callsTo('POST', '/api/clusters/test')[0].url).search).toBe('?existing=stg-eu')
  })
})
