import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'
import type { WriteGuard } from '../api/hooks/writeGuard'
import { WriteButton, WriteGuarded } from './WriteGuarded'

const ALLOWED: WriteGuard = { allowed: true, loading: false, failed: false, reason: null }
const LOADING: WriteGuard = { allowed: false, loading: true, failed: false, reason: 'Checking…' }
const FAILED: WriteGuard = {
  allowed: false,
  loading: false,
  failed: true,
  reason: 'Could not load the cluster: boom',
}
const READ_ONLY: WriteGuard = {
  allowed: false,
  loading: false,
  failed: false,
  reason: 'This cluster is read-only.',
}

describe('WriteGuarded', () => {
  it('renders its children when writes are allowed', () => {
    render(<WriteGuarded guard={ALLOWED}><p>write form</p></WriteGuarded>)

    expect(screen.getByText('write form')).toBeInTheDocument()
  })

  it.each([
    ['loading', LOADING, 'Loading…'],
    ['failed', FAILED, 'Could not load the cluster: boom'],
    ['read-only', READ_ONLY, 'This cluster is read-only.'],
  ])('renders a note instead of its children when %s', (_case, guard, note) => {
    render(<WriteGuarded guard={guard}><p>write form</p></WriteGuarded>)

    expect(screen.queryByText('write form')).not.toBeInTheDocument()
    expect(screen.getByText(note)).toBeInTheDocument()
  })
})

describe('WriteButton', () => {
  it('is enabled and undescribed when writes are allowed', async () => {
    const onClick = vi.fn()
    render(<WriteButton guard={ALLOWED} onClick={onClick}>Delete</WriteButton>)

    const button = screen.getByRole('button', { name: 'Delete' })
    expect(button).toBeEnabled()
    expect(button).not.toHaveAttribute('aria-describedby')
    await userEvent.setup().click(button)
    expect(onClick).toHaveBeenCalledOnce()
  })

  it('stays disabled when the caller disables it on a writable cluster', () => {
    render(<WriteButton guard={ALLOWED} disabled>Delete</WriteButton>)

    expect(screen.getByRole('button', { name: 'Delete' })).toBeDisabled()
  })

  it('on a read-only cluster is disabled and shows the reason as its description', () => {
    render(<WriteButton guard={READ_ONLY}>Delete</WriteButton>)

    const button = screen.getByRole('button', { name: 'Delete' })
    expect(button).toBeDisabled()
    expect(screen.getByText('This cluster is read-only.')).toBeVisible()
    expect(button).toHaveAccessibleDescription('This cluster is read-only.')
  })

  it.each([
    ['loading', LOADING],
    ['failed', FAILED],
  ])('while %s is disabled with the reason only as its tooltip', (_case, guard) => {
    render(<WriteButton guard={guard}>Delete</WriteButton>)

    const button = screen.getByRole('button', { name: 'Delete' })
    expect(button).toBeDisabled()
    expect(button).toHaveAttribute('title', guard.reason)
    expect(button).not.toHaveAttribute('aria-describedby')
    expect(screen.queryByText(guard.reason!)).not.toBeInTheDocument()
  })

  it('cannot be re-enabled or re-described by the caller’s props', () => {
    render(
      <WriteButton
        guard={READ_ONLY}
        disabled={false}
        aria-describedby="elsewhere"
        title="go ahead"
      >
        Delete
      </WriteButton>,
    )

    const button = screen.getByRole('button', { name: 'Delete' })
    expect(button).toBeDisabled()
    expect(button).toHaveAttribute('title', 'This cluster is read-only.')
    expect(button).toHaveAccessibleDescription('This cluster is read-only.')
  })
})
