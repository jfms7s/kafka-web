import { describe, expect, it } from 'vitest'
import { epochMs, isInteger, missingStartInput, startParams } from './startPosition'
import type { StartForm } from './startPosition'

const form = (change: Partial<StartForm> = {}): StartForm => ({
  start: 'latest',
  offset: '',
  timestamp: '',
  partition: '',
  ...change,
})

describe('isInteger', () => {
  it('accepts whole decimal numbers, negative ones and surrounding spaces', () => {
    expect(isInteger('0')).toBe(true)
    expect(isInteger('42')).toBe(true)
    expect(isInteger('-3')).toBe(true)
    expect(isInteger(' 7 ')).toBe(true)
  })

  it('rejects empty, fractional, exponent and hex text', () => {
    expect(isInteger('')).toBe(false)
    expect(isInteger('  ')).toBe(false)
    expect(isInteger('1.5')).toBe(false)
    expect(isInteger('1e3')).toBe(false)
    expect(isInteger('0x1F')).toBe(false)
  })
})

describe('epochMs', () => {
  it('reads a datetime-local value in the local zone', () => {
    // TZ is pinned to Asia/Kolkata (UTC+5:30, no DST) in vite.config.ts: 10:30 local is 05:00Z.
    expect(epochMs('2024-05-01T10:30')).toBe(Date.UTC(2024, 4, 1, 5, 0))
  })

  it('is NaN for an empty or invalid value', () => {
    expect(epochMs('')).toBeNaN()
    expect(epochMs('not a date')).toBeNaN()
  })
})

describe('missingStartInput', () => {
  it('needs nothing for latest or earliest', () => {
    expect(missingStartInput(form({ start: 'latest' }))).toBeNull()
    expect(missingStartInput(form({ start: 'earliest' }))).toBeNull()
  })

  it('asks start=offset for a partition first', () => {
    expect(missingStartInput(form({ start: 'offset', offset: '5' }))).toBe(
      'start=offset needs a partition.',
    )
    expect(missingStartInput(form({ start: 'offset' }))).toBe('start=offset needs a partition.')
  })

  it('asks start=offset for a whole-number offset once it has a partition', () => {
    expect(missingStartInput(form({ start: 'offset', partition: '0' }))).toBe(
      'start=offset needs an offset.',
    )
    expect(missingStartInput(form({ start: 'offset', partition: '0', offset: '1.5' }))).toBe(
      'start=offset needs an offset.',
    )
    expect(missingStartInput(form({ start: 'offset', partition: '0', offset: '0' }))).toBeNull()
  })

  it('asks start=timestamp for a date and time', () => {
    expect(missingStartInput(form({ start: 'timestamp' }))).toBe(
      'start=timestamp needs a date and time.',
    )
    expect(missingStartInput(form({ start: 'timestamp', timestamp: '2024-05-01T10:30' }))).toBeNull()
  })

  it('ignores inputs that belong to another start mode', () => {
    expect(missingStartInput(form({ start: 'latest', offset: 'x', timestamp: 'x' }))).toBeNull()
    expect(
      missingStartInput(form({ start: 'offset', partition: '0', offset: '1', timestamp: 'x' })),
    ).toBeNull()
    expect(missingStartInput(form({ start: 'timestamp', timestamp: '2024-05-01T10:30' }))).toBeNull()
  })
})

describe('startParams', () => {
  it('sends only the start mode for latest and earliest', () => {
    expect(startParams(form({ start: 'latest' }))).toEqual({ start: 'latest' })
    expect(startParams(form({ start: 'earliest' }))).toEqual({ start: 'earliest' })
  })

  it('sends the offset as a number for start=offset', () => {
    expect(startParams(form({ start: 'offset', offset: '42', partition: '1' }))).toEqual({
      start: 'offset',
      offset: 42,
      partition: 1,
    })
  })

  it('sends the timestamp as epoch milliseconds for start=timestamp', () => {
    expect(startParams(form({ start: 'timestamp', timestamp: '2024-05-01T10:30' }))).toEqual({
      start: 'timestamp',
      timestamp: Date.UTC(2024, 4, 1, 5, 0),
    })
  })

  it('sends the partition with any start mode, and none for all partitions', () => {
    expect(startParams(form({ start: 'latest', partition: '0' }))).toEqual({
      start: 'latest',
      partition: 0,
    })
    expect(startParams(form({ start: 'latest', partition: '' }))).not.toHaveProperty('partition')
  })

  it('drops inputs typed under another start mode', () => {
    const typed = { offset: '7', timestamp: '2024-05-01T10:30', partition: '0' }

    expect(startParams(form({ ...typed, start: 'latest' }))).toEqual({ start: 'latest', partition: 0 })
    expect(startParams(form({ ...typed, start: 'offset' }))).toEqual({
      start: 'offset',
      offset: 7,
      partition: 0,
    })
    expect(startParams(form({ ...typed, start: 'timestamp' }))).toEqual({
      start: 'timestamp',
      timestamp: Date.UTC(2024, 4, 1, 5, 0),
      partition: 0,
    })
  })
})
