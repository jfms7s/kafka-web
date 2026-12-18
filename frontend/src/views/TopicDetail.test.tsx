import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { ToastProvider } from '../components/Toasts'
import { clusterView, type Schema } from '../test/api'
import { TopicDetail } from './TopicDetail'

const lagTopic = (topic: string, lag: number | null): Schema<'TopicLagView'> => ({
  topic,
  partitions: 2,
  lag,
  unknown_partitions: lag === null ? 2 : 0,
})
const group = (id: string, topics: Schema<'TopicLagView'>[]): Schema<'GroupLagView'> => ({
  group_id: id,
  state: 'stable',
  members: 1,
  total_lag: null,
  unknown_partitions: 0,
  error: null,
  topics,
})
const lagOverview = {
  captured_at: '2026-01-02T03:04:05Z',
  total_groups: 4,
  included_groups: 4,
  truncated: false,
  groups: [
    group('small', [lagTopic('orders', 3)]),
    group('other', [lagTopic('payments', 99)]),
    group('unknown', [lagTopic('orders', null)]),
    group('big', [lagTopic('payments', 1), lagTopic('orders', 1000)]),
  ],
} satisfies Schema<'LagOverviewView'>

function Search() {
  return <output data-testid="search">{useLocation().search}</output>
}

function setup(entry: string) {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (request: Request) => {
      const path = new URL(request.url).pathname
      if (path === '/api/clusters/dev/lag') return Response.json(lagOverview)
      return path === '/api/clusters/dev'
        ? Response.json(clusterView())
        : Response.json(
            { name: 't', replication_factor: 1, partitions: [], entries: [] } satisfies Schema<'TopicConfigView'>,
          )
    }),
  )
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={client}>
      <ToastProvider>
        <MemoryRouter initialEntries={[entry]}>
          <Routes>
            <Route
              path="/c/:cluster/topics/:topic"
              element={
                <>
                  <TopicDetail />
                  <Search />
                </>
              }
            />
          </Routes>
        </MemoryRouter>
      </ToastProvider>
    </QueryClientProvider>,
  )
  return userEvent.setup()
}

afterEach(() => vi.unstubAllGlobals())

describe('TopicDetail', () => {
  it('shows the decoded topic name and the six tabs', () => {
    setup('/c/dev/topics/orders.v1_x-y')

    expect(screen.getByRole('heading', { name: 'orders.v1_x-y' })).toBeInTheDocument()
    expect(screen.getAllByRole('tab').map((t) => t.textContent)).toEqual([
      'Messages',
      'Live',
      'Search',
      'Consumers',
      'Config',
      'Publish',
    ])
  })

  it('renders the tab named in ?tab= and falls back for unknown values', async () => {
    setup('/c/dev/topics/t?tab=config')
    expect(screen.getByRole('tab', { name: 'Config' })).toHaveAttribute('aria-selected', 'true')
    expect(await screen.findByText(/0 partitions/)).toBeInTheDocument()
  })

  it('shows the snapshot form on the Messages tab', () => {
    setup('/c/dev/topics/t')

    expect(screen.getByRole('button', { name: 'Fetch' })).toBeInTheDocument()
  })

  it('falls back to the first tab for an unknown ?tab=', () => {
    setup('/c/dev/topics/t?tab=bogus')

    expect(screen.getByRole('tab', { name: 'Messages' })).toHaveAttribute('aria-selected', 'true')
  })

  it('switches tabs through the URL', async () => {
    const user = setup('/c/dev/topics/t?tab=config')

    await user.click(screen.getByRole('tab', { name: 'Publish' }))

    expect(screen.getByTestId('search')).toHaveTextContent('?tab=publish')
    expect(screen.getByRole('tab', { name: 'Publish' })).toHaveAttribute('aria-selected', 'true')
    expect(await screen.findByRole('heading', { name: 'Publish a message' })).toBeInTheDocument()
  })

  it('shows the live stream controls on the Live tab', () => {
    setup('/c/dev/topics/t?tab=live')

    expect(screen.getByRole('tab', { name: 'Live' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('button', { name: 'Start' })).toBeInTheDocument()
  })

  it('lists only the groups consuming the topic on the Consumers tab, by lag', async () => {
    setup('/c/dev/topics/orders?tab=consumers')

    const link = await screen.findByRole('link', { name: 'big' })
    expect(link).toHaveAttribute('href', '/c/dev/groups/big')
    const rows = screen.getAllByRole('row').slice(1)
    expect(rows.map((r) => within(r).getAllByRole('cell')[0].textContent)).toEqual(['big', 'small', 'unknown'])
    expect(within(rows[0]).getByText('1,000')).toBeInTheDocument()
    expect(within(rows[2]).getAllByRole('cell')[3]).toHaveTextContent('—')
    expect(screen.queryByRole('link', { name: 'other' })).toBeNull()
  })

  it('says when no group consumes the topic', async () => {
    setup('/c/dev/topics/nobody?tab=consumers')

    expect(await screen.findByText(/No consumer group has committed offsets/)).toBeInTheDocument()
  })
})
