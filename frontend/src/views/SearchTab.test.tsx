import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mockVirtualLayout } from '../test/layout'
import { message, topicConfig } from '../test/topic'
import { MockWebSocket, socket } from '../test/websocket'
import { SearchTab } from './SearchTab'

function setup() {
  vi.stubGlobal('fetch', vi.fn(async () => Response.json(topicConfig)))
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

  it('a Cancel clicked while the socket is connecting stops the search once it opens', async () => {
    const { user } = setup()
    await user.type(screen.getByLabelText('Needle'), 'boom')
    await user.click(searchButton())

    await user.click(cancelButton())
    expect(socket().sent).toEqual([])
    socket().open()

    expect(socket().sent).toHaveLength(2)
    expect(JSON.parse(socket().sent[0]).predicate.needle).toBe('boom')
    expect(socket().sent[1]).toBe('stop')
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

  it('sends the typed scan and time limits', async () => {
    const { user } = setup()
    await user.type(screen.getByLabelText('Needle'), 'boom')
    await user.click(screen.getByText('Limits'))
    await user.clear(screen.getByLabelText('Max scanned'))
    await user.type(screen.getByLabelText('Max scanned'), '5000')
    await user.clear(screen.getByLabelText('Max seconds'))
    await user.type(screen.getByLabelText('Max seconds'), '30')
    await user.click(searchButton())
    socket().open()

    expect(JSON.parse(socket().sent[0])).toMatchObject({ max_scanned: 5000, max_seconds: 30 })
  })

  it('says so when the cluster changed under the search', async () => {
    const { user } = setup()
    await run(user)

    socket().frame({ type: 'closed', reason: 'cluster_changed' })

    expect(screen.getByRole('alert')).toHaveTextContent(
      'The search stopped: the cluster was edited, deleted or disconnected.',
    )
    expect(searchButton()).toBeEnabled()
  })

  it('reports a connection that closed without an end frame', async () => {
    const { user } = setup()
    await run(user)

    socket().serverClose(1006)

    expect(screen.getByRole('alert')).toHaveTextContent(
      'The search connection closed unexpectedly (code 1006).',
    )
    expect(searchButton()).toBeEnabled()
  })

  it('stops quietly when the server closes the connection normally', async () => {
    const { user } = setup()
    await run(user)

    socket().serverClose(1000)

    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(searchButton()).toBeEnabled()
  })
})
