import { describe, expect, it } from 'vitest'
import { groupsPath } from './groups'

describe('groupsPath', () => {
  it('percent-encodes a group id, which may hold any character', () => {
    expect(groupsPath('dev', 'billing #1')).toBe('/c/dev/groups/billing%20%231')
  })

  it('links to the list without a group id', () => {
    expect(groupsPath('dev')).toBe('/c/dev/groups')
  })
})
