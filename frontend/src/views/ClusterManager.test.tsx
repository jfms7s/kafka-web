import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { ToastProvider } from '../components/Toasts'
import { clusterView, type Schema } from '../test/api'
import { ClusterManager } from './ClusterManager'

const idle = clusterView()
const connected = clusterView({ name: 'stg-eu', env: 'stg', region: 'eu-west-1', connected: true, read_only: true })
const broken = clusterView({
  name: 'prd-eu',
  env: 'prd',
  usable: false,
  unusable_reason: 'Truststore file is missing',
})

let fetchMock: ReturnType<typeof vi.fn<(request: Request) => Promise<Response>>>
function setup(
  clusters: Schema<'ClusterView'>[],
  extra?: (request: Request) => Response | Promise<Response> | undefined,
) {
  fetchMock = vi.fn(async (request: Request) => {
    const custom = extra?.(request)
    if (custom) return custom
    if (request.method === 'GET') return Response.json(clusters)
    // POST .../connect answers with the cluster; DELETE and POST .../disconnect with 204.
    return request.url.endsWith('/connect')
      ? Response.json(clusterView({ connected: true }))
      : new Response(null, { status: 204 })
  })
  vi.stubGlobal('fetch', fetchMock)
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <ToastProvider>
          <Routes>
            <Route path="/" element={<ClusterManager />} />
            <Route path="/c/:cluster/topics" element={<p>topics page</p>} />
            <Route path="/clusters/new" element={<p>new cluster page</p>} />
            <Route path="/clusters/:name/edit" element={<p>edit page</p>} />
          </Routes>
        </ToastProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return userEvent.setup()
}
const requests = (method: string) =>
  fetchMock.mock.calls.map(([r]) => r).filter((r) => r.method === method && new URL(r.url).pathname !== '/api/clusters')

const card = (name: string) => screen.getByRole('article', { name })

afterEach(() => vi.unstubAllGlobals())

describe('ClusterManager', () => {
  it('shows an empty state with a link to add a cluster', async () => {
    const user = setup([])
    expect(await screen.findByText(/no clusters yet/i)).toBeInTheDocument()
    await user.click(screen.getByRole('link', { name: 'Add cluster' }))
    expect(screen.getByText('new cluster page')).toBeInTheDocument()
  })

  it('renders one card per cluster with env, region, bootstrap servers and state', async () => {
    setup([idle, connected, broken])
    await screen.findByRole('article', { name: 'dev' })
    expect(within(card('dev')).getByText('idle')).toBeInTheDocument()
    expect(within(card('dev')).getByText('localhost:9092')).toBeInTheDocument()
    expect(within(card('stg-eu')).getByText('connected')).toBeInTheDocument()
    expect(within(card('stg-eu')).getByText('stg 🔒')).toBeInTheDocument()
    expect(within(card('stg-eu')).getByText('eu-west-1')).toBeInTheDocument()
    expect(within(card('prd-eu')).getByText('unusable')).toBeInTheDocument()
    expect(within(card('prd-eu')).getByText('Truststore file is missing')).toBeInTheDocument()
  })

  it('offers Connect to idle clusters and Disconnect to connected ones', async () => {
    setup([idle, connected])
    await screen.findByRole('article', { name: 'dev' })
    expect(within(card('dev')).getByRole('button', { name: 'Connect' })).toBeInTheDocument()
    expect(within(card('dev')).queryByRole('button', { name: 'Disconnect' })).not.toBeInTheDocument()
    expect(within(card('stg-eu')).getByRole('button', { name: 'Disconnect' })).toBeInTheDocument()
    expect(within(card('stg-eu')).queryByRole('button', { name: 'Connect' })).not.toBeInTheDocument()
  })

  it('connects and disconnects through the API', async () => {
    const user = setup([idle, connected])
    await screen.findByRole('article', { name: 'dev' })
    await user.click(within(card('dev')).getByRole('button', { name: 'Connect' }))
    await waitFor(() => expect(requests('POST').map((r) => new URL(r.url).pathname)).toContain('/api/clusters/dev/connect'))
    await user.click(within(card('stg-eu')).getByRole('button', { name: 'Disconnect' }))
    await waitFor(() => expect(requests('POST').map((r) => new URL(r.url).pathname)).toContain('/api/clusters/stg-eu/disconnect'))
  })

  it('disables Connect and Open for an unusable cluster', async () => {
    setup([broken])
    await screen.findByRole('article', { name: 'prd-eu' })
    expect(within(card('prd-eu')).getByRole('button', { name: 'Connect' })).toBeDisabled()
    expect(within(card('prd-eu')).queryByRole('link', { name: 'Open' })).not.toBeInTheDocument()
    expect(within(card('prd-eu')).getByRole('link', { name: 'Edit' })).toBeInTheDocument()
  })

  it('opens a cluster at its topics page', async () => {
    const user = setup([idle])
    await screen.findByRole('article', { name: 'dev' })
    await user.click(within(card('dev')).getByRole('link', { name: 'Open' }))
    expect(screen.getByText('topics page')).toBeInTheDocument()
  })

  it('links Edit to the edit form', async () => {
    const user = setup([idle])
    await screen.findByRole('article', { name: 'dev' })
    await user.click(within(card('dev')).getByRole('link', { name: 'Edit' }))
    expect(screen.getByText('edit page')).toBeInTheDocument()
  })

  it('deletes only after the cluster name is typed', async () => {
    const user = setup([idle, connected])
    await screen.findByRole('article', { name: 'dev' })
    await user.click(within(card('dev')).getByRole('button', { name: 'Delete' }))
    const dialog = screen.getByRole('dialog')
    const confirm = within(dialog).getByRole('button', { name: 'Delete cluster' })
    expect(confirm).toBeDisabled()
    await user.type(within(dialog).getByLabelText(/type .* to confirm/i), 'dev')
    await user.click(confirm)
    await waitFor(() => expect(requests('DELETE').map((r) => new URL(r.url).pathname)).toEqual(['/api/clusters/dev']))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('cancelling the delete dialog deletes nothing', async () => {
    const user = setup([idle])
    await screen.findByRole('article', { name: 'dev' })
    await user.click(within(card('dev')).getByRole('button', { name: 'Delete' }))
    await user.click(screen.getByRole('button', { name: 'Cancel' }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(requests('DELETE')).toHaveLength(0)
  })

  it('toasts a failed connect', async () => {
    const user = setup([idle], (request) =>
      request.method === 'POST'
        ? Response.json({ code: 'kafka_timeout', message: 'Timed out' }, { status: 504 })
        : undefined,
    )
    await screen.findByRole('article', { name: 'dev' })
    await user.click(within(card('dev')).getByRole('button', { name: 'Connect' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Timed out')
  })

  it('keeps each Connect disabled while its own connect runs and toasts each failure', async () => {
    const qa = clusterView({ name: 'qa-eu', env: 'qa' })
    const answers: Record<string, (response: Response) => void> = {}
    const user = setup([idle, qa], (request) => {
      const name = /\/api\/clusters\/([^/]+)\/connect$/.exec(new URL(request.url).pathname)?.[1]
      if (!name) return undefined
      return new Promise<Response>((resolve) => (answers[name] = resolve))
    })
    await screen.findByRole('article', { name: 'dev' })
    const connectDev = within(card('dev')).getByRole('button', { name: 'Connect' })
    const connectQa = within(card('qa-eu')).getByRole('button', { name: 'Connect' })

    await user.click(connectDev)
    await user.click(connectQa)
    await waitFor(() => expect(Object.keys(answers)).toEqual(['dev', 'qa-eu']))
    expect(connectDev).toBeDisabled()
    expect(connectQa).toBeDisabled()

    answers.dev(Response.json({ code: 'kafka_timeout', message: 'dev timed out' }, { status: 504 }))
    expect(await screen.findByRole('alert')).toHaveTextContent('dev timed out')
    await waitFor(() => expect(connectDev).toBeEnabled())
    expect(connectQa).toBeDisabled()

    answers['qa-eu'](Response.json({ code: 'kafka_timeout', message: 'qa timed out' }, { status: 504 }))
    await waitFor(() => expect(screen.getAllByRole('alert')).toHaveLength(2))
    expect(screen.getAllByRole('alert')[1]).toHaveTextContent('qa timed out')
  })

  it('toasts each failed disconnect, even when they overlap', async () => {
    const qa = clusterView({ name: 'qa-eu', env: 'qa', connected: true })
    const answers: Record<string, (response: Response) => void> = {}
    const user = setup([connected, qa], (request) => {
      const name = /\/api\/clusters\/([^/]+)\/disconnect$/.exec(new URL(request.url).pathname)?.[1]
      if (!name) return undefined
      return new Promise<Response>((resolve) => (answers[name] = resolve))
    })
    await screen.findByRole('article', { name: 'stg-eu' })

    await user.click(within(card('stg-eu')).getByRole('button', { name: 'Disconnect' }))
    await user.click(within(card('qa-eu')).getByRole('button', { name: 'Disconnect' }))
    await waitFor(() => expect(Object.keys(answers)).toEqual(['stg-eu', 'qa-eu']))

    answers['stg-eu'](Response.json({ code: 'kafka_timeout', message: 'stg timed out' }, { status: 504 }))
    expect(await screen.findByRole('alert')).toHaveTextContent('stg timed out')

    answers['qa-eu'](Response.json({ code: 'kafka_timeout', message: 'qa timed out' }, { status: 504 }))
    await waitFor(() => expect(screen.getAllByRole('alert')).toHaveLength(2))
    expect(screen.getAllByRole('alert')[1]).toHaveTextContent('qa timed out')
  })

  it('shows a load error', async () => {
    setup([], () => Response.json({ code: 'config_file_invalid', message: 'clusters.yaml is malformed' }, { status: 500 }))
    expect(await screen.findByText(/clusters\.yaml is malformed/)).toBeInTheDocument()
  })
})
