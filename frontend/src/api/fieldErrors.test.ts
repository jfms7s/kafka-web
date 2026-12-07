import { describe, expect, it, vi } from 'vitest'
import { ApiError } from './client'
import { applyFieldError } from './fieldErrors'

describe('applyFieldError', () => {
  it('puts an error for a known field on that field', () => {
    const setErrors = vi.fn()
    const toast = vi.fn()
    const error = new ApiError(422, 'validation', 'Group id is taken', 'group_id')

    applyFieldError(error, ['group_id'], setErrors, toast)

    expect(setErrors).toHaveBeenCalledWith({ group_id: 'Group id is taken' })
    expect(toast).not.toHaveBeenCalled()
  })

  it('toasts an error for a field the form does not have', () => {
    const setErrors = vi.fn()
    const toast = vi.fn()
    const error = new ApiError(422, 'validation', 'start: bad value', 'start')

    applyFieldError(error, ['group_id', 'topic'], setErrors, toast)

    expect(toast).toHaveBeenCalledWith(error)
    expect(setErrors).not.toHaveBeenCalled()
  })

  it('toasts an error without a field, and anything that is not an ApiError', () => {
    const toast = vi.fn()
    const noField = new ApiError(409, 'group_exists', 'Group already exists')
    const network = new TypeError('Failed to fetch')

    applyFieldError(noField, ['group_id'], vi.fn(), toast)
    applyFieldError(network, ['group_id'], vi.fn(), toast)

    expect(toast.mock.calls).toEqual([[noField], [network]])
  })
})
