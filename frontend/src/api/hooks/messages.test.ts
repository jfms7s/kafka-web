import { describe, expect, it } from 'vitest'
import openapi from '../openapi.json'
import { SNAPSHOT_MAX_COUNT, SNAPSHOT_MAX_TIMEOUT_S } from './messages'

interface Parameter {
  name: string
  schema: { maximum?: number }
}

describe('snapshot bounds', () => {
  const parameters = openapi.paths['/api/clusters/{name}/topics/{topic}/messages'].get
    .parameters as Parameter[]
  const maximum = (name: string) => parameters.find((p) => p.name === name)?.schema.maximum

  it('match the maximums in the API schema', () => {
    expect(SNAPSHOT_MAX_COUNT).toBe(maximum('count'))
    expect(SNAPSHOT_MAX_TIMEOUT_S).toBe(maximum('timeout'))
  })
})
