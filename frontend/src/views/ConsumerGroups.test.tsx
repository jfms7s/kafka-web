import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { ToastProvider } from '../components/Toasts'
import { clusterView, type Schema } from '../test/api'
import { ConsumerGroups } from './ConsumerGroups'

const groups = [
  { group_id: 'billing', state: 'stable', type: 'consumer', is_simple: false },
  { group_id: 'Audit-Batch', state: 'empty', type: 'classic', is_simple: false },
  { group_id: 'audit', state: 'empty', type: 'classic', is_simple: false },
] satisfies Schema<'GroupSummaryView'>[]
const topics = [
  { name: '__consumer_offsets', partitions: 50, replication_factor: 1, internal: true },
  { name: 'orders', partitions: 3, replication_factor: 1, internal: false },
  { name: 'payments', partitions: 1, replication_factor: 1, internal: false },
] satisfies Schema<'TopicSummaryView'>[]

const overview = (overrides: Partial<Schema<'LagOverviewView'>> = {}) =>
  ({
    captured_at: '2026-01-02T03:04:05Z',
    total_groups: 3,
    included_groups: 3,
    truncated: false,
    groups: [
      { group_id: 'billing', state: 'stable', members: 2, total_lag: 5, unknown_partitions: 0, error: null, topics: [] },
      { group_id: 'Audit-Batch', state: 'empty', members: null, total_lag: null, unknown_partitions: 1, error: null, topics: [] },
      { group_id: 'audit', state: 'empty', members: 0, total_lag: 1200, unknown_partitions: 0, error: null, topics: [] },
    ],
    ...overrides,
  }) satisfies Schema<'LagOverviewView'>

type Handler = (request: Request) => Response | Promise<Response>
let fetchMock: ReturnType<typeof vi.fn<(request: Request) => Promise<Response>>>

function setup({
  readOnly = false,
  create,
  lag = () => Response.json(overview()),
  csv = () => new Response('group\n', { headers: { 'Content-Disposition': 'attachment; filename="dev-offsets.csv"' } }),
}: { readOnly?: boolean; create?: Handler; lag?: Handler; csv?: Handler } = {}) {
  fetchMock = vi.fn(async (request: Request) => {
    const path = new URL(request.url).pathname
    if (path === '/api/clusters/dev') return Response.json(clusterView({ read_only: readOnly }))
    if (path === '/api/clusters/dev/topics') return Response.json({ topics } satisfies Schema<'TopicListView'>)
    if (path === '/api/clusters/dev/groups' && request.method === 'GET') {
      return Response.json({ groups } satisfies Schema<'GroupListView'>)
    }
    if (path === '/api/clusters/dev/groups' && request.method === 'POST') {
      const created = { group_id: 'fresh' } satisfies Schema<'CreatedGroupView'>
      return (await create?.(request)) ?? Response.json(created, { status: 201 })
    }
    if (path === '/api/clusters/dev/lag') return lag(request)
    if (path === '/api/clusters/dev/lag/offsets.csv') return csv(request)
    return new Response('unexpected', { status: 500 })
  })
  vi.stubGlobal('fetch', fetchMock)
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={['/c/dev/groups']}>
        <ToastProvider>
          <Routes>
            <Route path="/c/:cluster/groups" element={<ConsumerGroups />} />
            <Route path="/c/:cluster/groups/:group" element={<p>detail page</p>} />
          </Routes>
        </ToastProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return userEvent.setup()
}

const ids = () =>
  screen
    .getAllByRole('row')
    .slice(1)
    .map((row) => within(row).getAllByRole('cell')[0].textContent)

const posts = () => fetchMock.mock.calls.map(([r]) => r).filter((r) => r.method === 'POST')

async function submitNewGroup(user: ReturnType<typeof userEvent.setup>, groupId: string) {
  await screen.findByRole('link', { name: 'billing' })
  await user.click(screen.getByRole('button', { name: 'Create group' }))
  await user.type(screen.getByRole('textbox', { name: 'Group id' }), groupId)
  await user.selectOptions(screen.getByRole('combobox', { name: 'Topic' }), 'orders')
  await user.click(screen.getByRole('button', { name: 'Create' }))
}

afterEach(() => vi.unstubAllGlobals())

describe('ConsumerGroups list', () => {
  it('lists groups with state and type, linking to the detail', async () => {
    const user = setup()

    const link = await screen.findByRole('link', { name: 'billing' })
    const row = link.closest('tr')!
    expect(within(row).getByText('stable')).toBeInTheDocument()
    expect(within(row).getByText('consumer')).toBeInTheDocument()
    expect(screen.getByText('3 groups')).toBeInTheDocument()
    await user.click(link)
    expect(await screen.findByText('detail page')).toBeInTheDocument()
  })

  it('filters by case-insensitive substring and shows the count', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })

    await user.type(screen.getByRole('searchbox', { name: 'Filter groups' }), 'AUDIT')

    expect(ids()).toEqual(['Audit-Batch', 'audit'])
    expect(screen.getByText('2 of 3 groups')).toBeInTheDocument()
  })

  it('says when nothing matches', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })

    await user.type(screen.getByRole('searchbox', { name: 'Filter groups' }), 'zzz')

    expect(screen.getByText('No groups match “zzz”.')).toBeInTheDocument()
  })

  it('shows the API error message', async () => {
    fetchMock = vi.fn(async () =>
      Response.json({ code: 'broker_unreachable', message: 'all brokers down' }, { status: 502 }),
    )
    vi.stubGlobal('fetch', fetchMock)
    render(
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <MemoryRouter initialEntries={['/c/dev/groups']}>
          <ToastProvider>
            <Routes>
              <Route path="/c/:cluster/groups" element={<ConsumerGroups />} />
            </Routes>
          </ToastProvider>
        </MemoryRouter>
      </QueryClientProvider>,
    )

    expect(await screen.findByText(/all brokers down/)).toBeInTheDocument()
  })
})

describe('ConsumerGroups create', () => {
  it('creates a group from the form and refreshes the list', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })

    await user.click(screen.getByRole('button', { name: 'Create group' }))
    await user.type(screen.getByRole('textbox', { name: 'Group id' }), 'fresh')
    const topic = screen.getByRole('combobox', { name: 'Topic' })
    expect(within(topic).queryByRole('option', { name: '__consumer_offsets' })).toBeNull()
    await user.selectOptions(topic, 'payments')
    await user.selectOptions(screen.getByRole('combobox', { name: 'Start' }), 'latest')
    await user.click(screen.getByRole('button', { name: 'Create' }))

    await waitFor(() => expect(posts()).toHaveLength(1))
    expect(await posts()[0].json()).toEqual({ group_id: 'fresh', topic: 'payments', start: 'latest' })
    expect(await screen.findByText(/Created group fresh/)).toBeInTheDocument()
    await waitFor(() =>
      expect(fetchMock.mock.calls.filter(([r]) => r.method === 'GET' && r.url.endsWith('/groups'))).toHaveLength(2),
    )
  })

  it('needs a group id and a topic before sending anything', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })
    await user.click(screen.getByRole('button', { name: 'Create group' }))

    await user.click(screen.getByRole('button', { name: 'Create' }))

    expect(screen.getByText('Group id is required')).toBeInTheDocument()
    expect(posts()).toHaveLength(0)
  })

  it('toasts an API failure and keeps the form open', async () => {
    const user = setup({
      create: () => Response.json({ code: 'group_exists', message: 'Group already exists' }, { status: 409 }),
    })
    await screen.findByRole('link', { name: 'billing' })
    await user.click(screen.getByRole('button', { name: 'Create group' }))
    await user.type(screen.getByRole('textbox', { name: 'Group id' }), 'billing')
    await user.selectOptions(screen.getByRole('combobox', { name: 'Topic' }), 'orders')

    await user.click(screen.getByRole('button', { name: 'Create' }))

    expect(await screen.findByText('Group already exists')).toBeInTheDocument()
    expect(screen.getByRole('textbox', { name: 'Group id' })).toHaveValue('billing')
  })

  it('shows a server error for the group id under that input', async () => {
    const user = setup({
      create: () =>
        Response.json(
          { code: 'validation_failed', message: 'group_id: too long', field: 'group_id' },
          { status: 422 },
        ),
    })
    await submitNewGroup(user, 'fresh')

    const input = screen.getByRole('textbox', { name: 'Group id' })
    await waitFor(() => expect(input).toHaveAttribute('aria-invalid', 'true'))
    expect(input).toHaveAccessibleDescription('group_id: too long')
    expect(screen.queryByRole('alert')).toBeNull()
  })

  it('toasts a server error for a field the form does not have', async () => {
    const user = setup({
      create: () =>
        Response.json(
          { code: 'validation_failed', message: 'start: invalid value', field: 'start_offset' },
          { status: 422 },
        ),
    })
    await submitNewGroup(user, 'fresh')

    expect(await screen.findByRole('alert')).toHaveTextContent('start: invalid value')
    expect(screen.getByRole('textbox', { name: 'Group id' })).not.toHaveAttribute('aria-invalid')
  })

  it('is disabled and explained on a read-only cluster', async () => {
    setup({ readOnly: true })
    await screen.findByRole('link', { name: 'billing' })

    const button = screen.getByRole('button', { name: 'Create group' })
    await waitFor(() => expect(button).toHaveAccessibleDescription(/cluster is read-only/i))
    expect(button).toBeDisabled()
    expect(screen.getByText(/cluster is read-only/i)).toBeVisible()
  })

  it('stays disabled while it is still unknown whether the cluster is read-only', async () => {
    setup()

    expect(screen.getByRole('button', { name: 'Create group' })).toBeDisabled()
    await waitFor(() => expect(screen.getByRole('button', { name: 'Create group' })).toBeEnabled())
  })
})

describe('ConsumerGroups lag', () => {
  it('loads lag only on click and shows Members and Lag columns', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })
    expect(screen.queryByRole('columnheader', { name: /Lag/ })).toBeNull()
    expect(fetchMock.mock.calls.some(([r]) => r.url.includes('/lag'))).toBe(false)

    await user.type(screen.getByRole('searchbox', { name: 'Filter groups' }), 'audit')
    await user.click(screen.getByRole('button', { name: 'Load lag' }))

    expect(await screen.findByRole('button', { name: 'Refresh lag' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: 'Members' })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: /Lag/ })).toBeInTheDocument()
    const sent = fetchMock.mock.calls.map(([r]) => new URL(r.url)).find((u) => u.pathname.endsWith('/lag'))
    expect(sent?.searchParams.get('filter')).toBe('audit')
    expect(screen.getByText(/Lag at \d\d:\d\d:\d\d/)).toBeInTheDocument()
  })

  it('refreshes lag with the same filter instead of reloading the page state', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })
    await user.click(screen.getByRole('button', { name: 'Load lag' }))
    await user.click(await screen.findByRole('button', { name: 'Refresh lag' }))

    await waitFor(() =>
      expect(fetchMock.mock.calls.filter(([r]) => new URL(r.url).pathname.endsWith('/lag'))).toHaveLength(2),
    )
  })

  it('refreshes the group list from the Refresh button', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })

    await user.click(screen.getByRole('button', { name: 'Refresh' }))

    await waitFor(() =>
      expect(
        fetchMock.mock.calls.filter(([r]) => new URL(r.url).pathname === '/api/clusters/dev/groups'),
      ).toHaveLength(2),
    )
  })

  it('sorts by lag, descending first, with unknown lag always last', async () => {
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })
    await user.click(screen.getByRole('button', { name: 'Load lag' }))
    await screen.findByRole('button', { name: 'Refresh lag' })

    expect(ids()).toEqual(['audit', 'billing', 'Audit-Batch'])
    await user.click(screen.getByRole('button', { name: /Lag/ }))
    expect(ids()).toEqual(['billing', 'audit', 'Audit-Batch'])
    expect(within(screen.getAllByRole('row')[3]).getAllByRole('cell')[4]).toHaveTextContent('—')
  })

  it('says when the overview was truncated', async () => {
    const user = setup({
      lag: () => Response.json(overview({ truncated: true, included_groups: 500, total_groups: 812 })),
    })
    await screen.findByRole('link', { name: 'billing' })
    await user.click(screen.getByRole('button', { name: 'Load lag' }))

    expect(
      await screen.findByText(/for 500 of 812 groups — narrow the filter to see the rest/),
    ).toBeInTheDocument()
  })

  it('marks a group whose lag failed with a tooltip', async () => {
    const failing = overview()
    failing.groups[0] = {
      ...failing.groups[0],
      total_lag: null,
      error: { code: 'group_unavailable', message: 'coordinator down' },
    }
    const user = setup({ lag: () => Response.json(failing) })
    await screen.findByRole('link', { name: 'billing' })
    await user.click(screen.getByRole('button', { name: 'Load lag' }))

    expect(await screen.findByTitle('coordinator down')).toHaveTextContent('!')
  })

  it('toasts a CSV download refusal', async () => {
    const user = setup({
      csv: () =>
        Response.json(
          { code: 'too_many_groups', message: 'Too many groups for a CSV', field: 'filter' },
          { status: 422 },
        ),
    })
    await screen.findByRole('link', { name: 'billing' })

    await user.click(screen.getByRole('button', { name: 'Download offsets CSV' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('Too many groups for a CSV')
  })

  it('saves the CSV under the server-given filename', async () => {
    Object.assign(URL, { createObjectURL: () => 'blob:x', revokeObjectURL: () => {} })
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
      expect(this.download).toBe('dev-offsets.csv')
    })
    const user = setup()
    await screen.findByRole('link', { name: 'billing' })

    await user.click(screen.getByRole('button', { name: 'Download offsets CSV' }))

    await waitFor(() => expect(click).toHaveBeenCalledOnce())
    click.mockRestore()
    Reflect.deleteProperty(URL, 'createObjectURL')
    Reflect.deleteProperty(URL, 'revokeObjectURL')
  })
})
