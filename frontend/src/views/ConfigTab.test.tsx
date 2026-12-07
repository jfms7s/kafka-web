import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Schema } from '../test/api'
import { ConfigTab } from './ConfigTab'

const config = {
  name: 'orders.v1_x-y',
  replication_factor: 3,
  partitions: [
    { id: 0, leader: 1, replicas: [1, 2, 3], isr: [1, 2, 3] },
    { id: 1, leader: 2, replicas: [2, 3, 1], isr: [2, 3] },
  ],
  entries: [
    {
      name: 'retention.ms',
      value: '604800000',
      display_value: '7d',
      is_default: false,
      source: 'DYNAMIC_TOPIC_CONFIG',
      sensitive: false,
    },
    {
      name: 'log.segment.bytes',
      value: '536870912',
      display_value: '512 MiB',
      is_default: false,
      source: 'STATIC_BROKER_CONFIG',
      sensitive: false,
    },
    {
      name: 'cleanup.policy',
      value: 'delete',
      display_value: 'delete',
      is_default: true,
      source: 'DEFAULT_CONFIG',
      sensitive: false,
    },
    {
      name: 'secret.thing',
      value: null,
      display_value: null,
      is_default: true,
      source: 'DEFAULT_CONFIG',
      sensitive: true,
    },
  ],
} satisfies Schema<'TopicConfigView'>

let fetchMock: ReturnType<typeof vi.fn<(request: Request) => Promise<Response>>>
function setup(respond?: () => Response) {
  fetchMock = vi.fn(async () => respond?.() ?? Response.json(config))
  vi.stubGlobal('fetch', fetchMock)
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={client}>
      <ConfigTab cluster="dev" topic="orders.v1_x-y" />
    </QueryClientProvider>,
  )
}

afterEach(() => vi.unstubAllGlobals())

describe('ConfigTab', () => {
  it('requests the config of a topic whose name has legal punctuation, unchanged', async () => {
    setup()
    await screen.findByText('retention.ms')

    expect(new URL(fetchMock.mock.calls[0][0].url).pathname).toBe(
      '/api/clusters/dev/topics/orders.v1_x-y/config',
    )
  })

  it('shows humanized values with the raw value in the title', async () => {
    setup()

    const row = (await screen.findByText('retention.ms')).closest('tr')!
    const value = within(row).getByText('7d')
    expect(value).toHaveAttribute('title', '604800000')
  })

  it('highlights only the rows set on this topic', async () => {
    setup()
    await screen.findByText('retention.ms')

    const row = (name: string) => screen.getByText(name).closest('tr')
    expect(screen.getByText('Highlighted rows are set on this topic.')).toBeInTheDocument()
    expect(row('retention.ms')).toHaveAttribute('data-set-on-topic', 'true')
    expect(row('retention.ms')).toHaveClass('bg-amber-50')
    for (const name of ['log.segment.bytes', 'cleanup.policy']) {
      expect(row(name)).toHaveAttribute('data-set-on-topic', 'false')
      expect(row(name)).not.toHaveClass('bg-amber-50')
    }
  })

  it('lists the rows set on this topic first, then the rest by name', async () => {
    setup(() => Response.json({ ...config, entries: [...config.entries].reverse() }))
    await screen.findByText('retention.ms')

    const configTable = screen.getAllByRole('table')[1]
    const names = within(configTable)
      .getAllByRole('row')
      .slice(1)
      .map((r) => within(r).getAllByRole('cell')[0].textContent)
    expect(names).toEqual(['retention.ms', 'cleanup.policy', 'log.segment.bytes', 'secret.thing'])
  })

  it('hides sensitive values', async () => {
    setup()

    const row = (await screen.findByText('secret.thing')).closest('tr')!
    expect(within(row).getByText('hidden')).toBeInTheDocument()
  })

  it('summarises partitions and replication', async () => {
    setup()

    expect(await screen.findByText('2 partitions · replication factor 3')).toBeInTheDocument()
    const row = screen.getByRole('cell', { name: '2, 3' }).closest('tr')!
    expect(within(row).getAllByRole('cell').map((c) => c.textContent)).toEqual(['1', '2', '2, 3, 1', '2, 3'])
  })

  it('shows a leaderless partition as having no leader', async () => {
    const leaderless = { id: 2, leader: -1, replicas: [3, 1, 2], isr: [] }
    setup(() => Response.json({ ...config, partitions: [...config.partitions, leaderless] }))

    const cell = await screen.findByText('none')
    expect(within(cell.closest('tr')!).getAllByRole('cell')[0]).toHaveTextContent('2')
    expect(cell).toHaveClass('text-amber-800')
    expect(screen.queryByText('-1')).not.toBeInTheDocument()
  })

  it('flags a partition whose metadata has an error, by name', async () => {
    const failed = {
      id: 2,
      leader: -1,
      replicas: [3, 1, 2],
      isr: [],
      error: 'LEADER_NOT_AVAILABLE',
    } satisfies Schema<'PartitionView'>
    setup(() => Response.json({ ...config, partitions: [...config.partitions, failed] }))

    const cell = await screen.findByText('LEADER_NOT_AVAILABLE')
    expect(screen.getByRole('columnheader', { name: 'Error' })).toBeInTheDocument()
    expect(within(cell.closest('tr')!).getAllByRole('cell')[0]).toHaveTextContent('2')
    expect(cell).toHaveClass('text-red-700')
    const healthy = screen.getByRole('cell', { name: '2, 3' }).closest('tr')!
    expect(within(healthy).getAllByRole('cell')[4]).toHaveTextContent('—')
  })

  it('leaves out the error column when no partition has an error', async () => {
    setup()
    await screen.findByText('retention.ms')

    expect(screen.queryByRole('columnheader', { name: 'Error' })).not.toBeInTheDocument()
  })

  it('shows the API error message', async () => {
    setup(() => Response.json({ code: 'topic_not_found', message: 'gone' }, { status: 404 }))

    expect(await screen.findByText(/gone/)).toBeInTheDocument()
  })
})
