import type { components } from '../api/schema'

/**
 * A response body as the backend's OpenAPI document defines it. Type mocked bodies with
 * `satisfies Schema<'…'>` so `npm run typecheck` fails when a mock stops matching the API.
 */
export type Schema<K extends keyof components['schemas']> = components['schemas'][K]

/** A complete `ClusterView` of an idle, usable, writable PLAINTEXT cluster named `dev`. */
export function clusterView(overrides: Partial<Schema<'ClusterView'>> = {}): Schema<'ClusterView'> {
  return {
    name: 'dev',
    env: 'dev',
    region: null,
    bootstrap_servers: 'localhost:9092',
    security_protocol: 'PLAINTEXT',
    sasl_mechanism: null,
    sasl_username: null,
    has_sasl_password: false,
    read_only: false,
    extra: {},
    truststore: null,
    usable: true,
    unusable_reason: null,
    connected: false,
    ...overrides,
  }
}
