import { act } from '@testing-library/react'

/** A WebSocket stand-in the test drives by hand: `open()`, `frame(...)`, `serverClose(...)`. */
export class MockWebSocket {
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

export const socket = () => {
  const last = MockWebSocket.instances.at(-1)
  if (!last) throw new Error('no WebSocket was opened')
  return last
}
