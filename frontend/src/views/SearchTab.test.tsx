import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Schema } from '../test/api'
import { mockVirtualLayout } from '../test/layout'
import { SearchTab } from './SearchTab'

/** A WebSocket stand-in the test drives by hand: `open()`, `frame(...)`, `serverClose(...)`. */
class MockWebSocket {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSING = 2
  static readonly CLOSED = 3
  static instances: MockWebSocket[] = []

  readyState = MockWebSocket.CONNECTING
  sent: string[] = []
  closedWith: (number | undefined)[] = []
  onopen: ((event: Event) => void) | null = null
  onmessage: ((event: MessageEvent) => void) | null = null
  onclose: ((event: CloseEvent) => void) | null = null
  onerror: ((event: Event) => void) | null = null

  readonly url: string

  constructor(url: string) {
    this.url = url
    MockWebSocket.instances.push(this)
  }

  send(data: string) {
    if (this.readyState !== MockWebSocket.OPEN) throw new Error('send on a socket that is not open')
    this.sent.push(data)
  }

  close(code?: number) {
    this.closedWith.push(code)
    this.readyState = MockWebSocket.CLOSED
  }

  open() {
    act(() => {
      this.readyState = MockWebSocket.OPEN
      this.onopen?.(new Event('open'))
    })
  }

  frame(data: unknown) {
    act(() => this.onmessage?.(new MessageEvent('message', { data: JSON.stringify(data) })))
  }

  serverClose(code: number) {
    act(() => {
      this.readyState = MockWebSocket.CLOSED
      this.onclose?.(new CloseEvent('close', { code }))
    })
  }
}

const config = {
  name: 'orders',
  replication_factor: 1,
  partitions: [
    { id: 0, leader: 1, replicas: [1], isr: [1] },
    { id: 1, leader: 1, replicas: [1], isr: [1] },
  ],
  entries: [],
} satisfies Schema<'TopicConfigView'>

const text = (data: string) => ({ encoding: 'utf-8', data, is_json: false }) satisfies Schema<'DecodedView'>
const message = (offset: number) => ({
  partition: 0,
  offset,
  timestamp: 1_700_000_000_000 + offset,
  timestamp_type: 'create',
  key: text(`key-${offset}`),
  value: text(`value-${offset}`),
  headers: [],
}) satisfies Schema<'MessageView'>

const socket = () => {
  const last = MockWebSocket.instances.at(-1)
  if (!last) throw new Error('no WebSocket was opened')
  return last
}

function setup() {
  vi.stubGlobal('fetch', vi.fn(async () => Response.json(config)))
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const view = render(
    <QueryClientProvider client={client}>
      <SearchTab cluster="dev" topic="orders" />
    </QueryClientProvider>,
  )
  return { user: userEvent.setup(), unmount: view.unmount }
}

const searchButton = () => screen.getByRole('button', { name: 'Search' })
const cancelButton = () => screen.getByRole('button', { name: 'Cancel' })

/** Fill the needle, press Search and let the socket open. */
async function run(user: ReturnType<typeof userEvent.setup>, needle = 'boom') {
  await user.type(screen.getByLabelText('Needle'), needle)
  await user.click(searchButton())
  socket().open()
}

const progressFrame = (scanned: number, first = 0) => ({
  type: 'progress',
  scanned,
  matched: 14,
  elapsed_ms: 11_400,
  rate: 38_000,
  partitions: [{ partition: 0, position: first + scanned, end: first + 2_100_000 }],
})

beforeEach(() => {
  MockWebSocket.instances = []
  vi.stubGlobal('WebSocket', MockWebSocket)
})
afterEach(() => vi.unstubAllGlobals())

describe('SearchTab', () => {
  mockVirtualLayout()

  it('needs a needle before it can search', () => {
    setup()

    expect(searchButton()).toBeDisabled()
    expect(cancelButton()).toBeDisabled()
    expect(MockWebSocket.instances).toHaveLength(0)
  })

  it('opens the search socket and sends the default request as the first frame', async () => {
    const { user } = setup()

    await run(user)

    expect(socket().url).toBe(`ws://${location.host}/api/clusters/dev/topics/orders/search`)
    expect(JSON.parse(socket().sent[0])).toEqual({
      start: 'earliest',
      predicate: { kind: 'value_contains', needle: 'boom', header: null },
      max_scanned: 1_000_000,
      max_seconds: 60,
      max_matches: 200,
    })
  })

  it('sends the chosen predicate, start, partition, end time and limits', async () => {
    const { user } = setup()
    await screen.findByRole('option', { name: '1' })

    await user.selectOptions(screen.getByLabelText('Match'), 'header_equals')
    await user.type(screen.getByLabelText('Header name'), 'trace-id')
    await user.type(screen.getByLabelText('Needle'), 'abc')
    await user.selectOptions(screen.getByLabelText('Start'), 'offset')
    await user.selectOptions(screen.getByLabelText('Partition'), '1')
    await user.type(screen.getByLabelText('Offset'), '12')
    await user.type(screen.getByLabelText('End time (optional)'), '2023-11-15T03:43')
    await user.click(screen.getByText('Limits'))
    await user.clear(screen.getByLabelText('Max matches'))
    await user.type(screen.getByLabelText('Max matches'), '5')
    await user.click(searchButton())
    socket().open()

    // Asia/Kolkata (vite.config.ts): UTC+5:30, so 03:43 local is 22:13 UTC the day before.
    expect(JSON.parse(socket().sent[0])).toEqual({
      start: 'offset',
      offset: 12,
      partition: 1,
      end_timestamp: Date.UTC(2023, 10, 14, 22, 13),
      predicate: { kind: 'header_equals', needle: 'abc', header: 'trace-id' },
      max_scanned: 1_000_000,
      max_seconds: 60,
      max_matches: 5,
    })
  })

  it('renders the progress line with an estimate from the first positions seen', async () => {
    const { user } = setup()
    await run(user)

    socket().frame(progressFrame(0, 500)) // first sighting: position 500, end 2,100,500
    socket().frame(progressFrame(412_300, 500))

    expect(screen.getByRole('status')).toHaveTextContent(
      'Scanned 412,300 of ~2,100,000 (19%) · 14 matches · 38,000 msg/s · 11 s',
    )
  })

  it('Cancel sends "stop" and shows why the search ended', async () => {
    const { user } = setup()
    await run(user)

    await user.click(cancelButton())
    expect(socket().sent.at(-1)).toBe('stop')

    socket().frame({ type: 'end', reason: 'cancelled', scanned: 1200, matched: 3 })
    expect(screen.getByRole('status')).toHaveTextContent('Cancelled.')
    expect(searchButton()).toBeEnabled()
  })

  it.each([
    ['end_of_range', 'Reached the end of the range.'],
    ['max_scanned', 'Stopped at the 1,000,000-message cap; narrow the time range to scan the rest.'],
    ['max_matches', 'Stopped at 200 matches.'],
    ['max_seconds', 'Stopped after 60 s.'],
  ] as const)('explains an end for %s', async (reason, expected) => {
    const { user } = setup()
    await run(user)

    socket().frame({
      type: 'end',
      reason,
      scanned: 1_000_000,
      matched: reason === 'max_matches' ? 200 : 4,
    })

    expect(screen.getByRole('status')).toHaveTextContent(expected)
    expect(cancelButton()).toBeDisabled()
  })

  it('lists matches in the table and marks truncated fields', async () => {
    const { user } = setup()
    await run(user)

    socket().frame({ type: 'match', message: message(7), truncated: null })
    socket().frame({ type: 'match', message: message(9), truncated: { key: null, value: 70_000, headers: null } })

    const table = screen.getByTestId('message-scroll')
    expect(within(table).getByText('value-7')).toBeInTheDocument()
    expect(within(table).getByText('value-9')).toBeInTheDocument()
    expect(within(table).getAllByText('truncated')).toHaveLength(1)

    await user.click(within(table).getByText('value-9'))
    expect(within(table).getByText('truncated (70,000 bytes)')).toBeInTheDocument()
  })

  it('shows a server validation error under the input it names', async () => {
    const { user } = setup()
    await run(user)

    socket().frame({
      type: 'error',
      code: 'validation_failed',
      message: 'predicate.needle: must not be empty',
      field: 'predicate.needle',
    })

    expect(screen.getByLabelText('Needle')).toHaveAccessibleDescription(
      'predicate.needle: must not be empty',
    )
    expect(cancelButton()).toBeDisabled()
  })

  it('shows an error without a field as an alert', async () => {
    const { user } = setup()
    await run(user)

    socket().frame({ type: 'error', code: 'unavailable', message: 'Broker unreachable' })

    expect(screen.getByRole('alert')).toHaveTextContent('Broker unreachable')
  })

  it('stops the search when the tab goes away', async () => {
    const { user, unmount } = setup()
    await run(user)

    unmount()

    expect(socket().sent.at(-1)).toBe('stop')
    expect(socket().closedWith).toEqual([1000])
  })
})
