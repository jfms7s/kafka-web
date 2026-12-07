import { describe, expect, it } from 'vitest'
import { isProductionEnv, needsWritableConfirmation } from './writeProtection'

describe('isProductionEnv', () => {
  it.each(['prd', 'prod', 'production', ' PROD '])('treats %j as production', (env) => {
    expect(isProductionEnv(env)).toBe(true)
  })

  it.each(['stg', 'dev', 'preprod', ''])('does not treat %j as production', (env) => {
    expect(isProductionEnv(env)).toBe(false)
  })
})

// Same table as test_needs_writable_confirmation in backend/tests/unit/test_models.py.
describe('needsWritableConfirmation', () => {
  it.each([
    ['prd', true, 'prd', false, true], // (a) unlock on production
    ['prd', true, 'stg', false, true], // (a) unlock while leaving production
    ['stg', true, 'prod', false, true], // (a) and (b)
    ['stg', false, 'prod', false, true], // (b) a writable cluster moved to production
    ['prd', false, 'prod', false, false], // already writable on production
    ['prd', false, 'stg', false, false], // leaving production stays writable
    ['stg', true, 'stg', false, false], // no production on either side
    ['prd', true, 'prd', true, false], // the result is read-only
    ['stg', false, 'prod', true, false],
  ] as const)('saved %s read_only=%s, new %s read_only=%s -> %s', (savedEnv, savedRo, newEnv, newRo, needed) => {
    expect(
      needsWritableConfirmation({ env: savedEnv, read_only: savedRo }, { env: newEnv, read_only: newRo }),
    ).toBe(needed)
  })
})
