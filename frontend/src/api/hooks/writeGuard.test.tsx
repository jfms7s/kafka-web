import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { clusterView, type Schema } from '../../test/api'
import { useWriteGuard } from './writeGuard'

const READ_ONLY = 'This cluster is read-only.'

afterEach(() => vi.unstubAllGlobals())

function setup(respond: (request: Request) => Response | Promise<Response>) {
  vi.stubGlobal('fetch', vi.fn(async (request: Request) => respond(request)))
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  )
  return { client, wrapper }
}

/** A `ClusterView` without its `read_only` flag, as a malformed response would send it. */
function withoutReadOnly(): Partial<Schema<'ClusterView'>> {
  const body: Partial<Schema<'ClusterView'>> = clusterView()
  delete body.read_only
  return body
}

const FAILED = () =>
  Response.json({ code: 'cluster_not_found', message: 'No such cluster' }, { status: 404 })

describe('useWriteGuard', () => {
  it('blocks writes while the cluster loads', () => {
    const { wrapper } = setup(() => new Promise<Response>(() => {}))
    const { result } = renderHook(() => useWriteGuard('dev', READ_ONLY), { wrapper })

    expect(result.current).toEqual({
      allowed: false,
      loading: true,
      failed: false,
      reason: expect.stringMatching(/checking/i),
    })
  })

  it('blocks writes when the cluster cannot be loaded and says why', async () => {
    const { wrapper } = setup(FAILED)
    const { result } = renderHook(() => useWriteGuard('dev', READ_ONLY), { wrapper })

    await waitFor(() => expect(result.current.failed).toBe(true))
    expect(result.current).toEqual({
      allowed: false,
      loading: false,
      failed: true,
      reason: 'Could not load the cluster: No such cluster',
    })
  })

  it('blocks writes when a refetch fails, even though a writable copy is still cached', async () => {
    let fail = false
    const { client, wrapper } = setup(() => (fail ? FAILED() : Response.json(clusterView())))
    const { result } = renderHook(() => useWriteGuard('dev', READ_ONLY), { wrapper })
    await waitFor(() => expect(result.current.allowed).toBe(true))

    fail = true
    await act(() => client.refetchQueries({ queryKey: ['clusters', 'dev'] }))

    await waitFor(() => expect(result.current.failed).toBe(true))
    expect(result.current.allowed).toBe(false)
  })

  it('allows writes on a cluster that is not read-only', async () => {
    const { wrapper } = setup(() => Response.json(clusterView({ read_only: false })))
    const { result } = renderHook(() => useWriteGuard('dev', READ_ONLY), { wrapper })

    await waitFor(() => expect(result.current.loading).toBe(false))
    expect(result.current).toEqual({ allowed: true, loading: false, failed: false, reason: null })
  })

  it.each([
    ['read-only', () => clusterView({ read_only: true })],
    ['missing its read_only flag', withoutReadOnly],
    ['carrying a null read_only flag', () => ({ ...clusterView(), read_only: null })],
  ])('blocks writes on a cluster %s, with the given reason', async (_case, body) => {
    const { wrapper } = setup(() => Response.json(body()))
    const { result } = renderHook(() => useWriteGuard('dev', READ_ONLY), { wrapper })

    await waitFor(() => expect(result.current.loading).toBe(false))
    expect(result.current).toEqual({ allowed: false, loading: false, failed: false, reason: READ_ONLY })
  })

  it('follows a switch to another cluster rather than keeping the previous verdict', async () => {
    let releaseProd: () => void = () => {}
    const prodLoaded = new Promise<void>((resolve) => (releaseProd = resolve))
    const { wrapper } = setup(async (request) => {
      if (new URL(request.url).pathname === '/api/clusters/prod') {
        await prodLoaded
        return Response.json(clusterView({ name: 'prod', read_only: true }))
      }
      return Response.json(clusterView())
    })
    const { result, rerender } = renderHook(
      ({ cluster }) => useWriteGuard(cluster, READ_ONLY),
      { wrapper, initialProps: { cluster: 'dev' } },
    )
    await waitFor(() => expect(result.current.allowed).toBe(true))

    rerender({ cluster: 'prod' })
    expect(result.current).toMatchObject({ allowed: false, loading: true })

    releaseProd()
    await waitFor(() => expect(result.current.loading).toBe(false))
    expect(result.current).toEqual({ allowed: false, loading: false, failed: false, reason: READ_ONLY })
  })
})
