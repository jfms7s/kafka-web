import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { StrictMode, useState } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { ConfirmDialog } from './ConfirmDialog'

function setup(open = true) {
  const onConfirm = vi.fn()
  const onCancel = vi.fn()
  render(
    <ConfirmDialog
      open={open}
      title="Delete cluster"
      description="This removes the cluster."
      expected="stg-eu"
      confirmLabel="Delete"
      onConfirm={onConfirm}
      onCancel={onCancel}
    />,
  )
  return { onConfirm, onCancel, user: userEvent.setup() }
}

describe('ConfirmDialog', () => {
  it('renders nothing when closed', () => {
    setup(false)
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('shows the title, description and the expected text', () => {
    setup()
    expect(screen.getByRole('dialog', { name: 'Delete cluster' })).toBeInTheDocument()
    expect(screen.getByText('This removes the cluster.')).toBeInTheDocument()
    expect(screen.getByText('stg-eu')).toBeInTheDocument()
  })

  it('keeps confirm disabled initially and for wrong text', async () => {
    const { user } = setup()
    const confirm = screen.getByRole('button', { name: 'Delete' })
    expect(confirm).toBeDisabled()
    await user.type(screen.getByLabelText(/type .* to confirm/i), 'stg')
    expect(confirm).toBeDisabled()
  })

  it('enables confirm when the expected text is typed and calls onConfirm with it', async () => {
    const { user, onConfirm } = setup()
    await user.type(screen.getByLabelText(/type .* to confirm/i), 'stg-eu')
    const confirm = screen.getByRole('button', { name: 'Delete' })
    expect(confirm).toBeEnabled()
    await user.click(confirm)
    expect(onConfirm).toHaveBeenCalledWith('stg-eu')
  })

  it('calls onCancel from the Cancel button', async () => {
    const { user, onCancel, onConfirm } = setup()
    await user.click(screen.getByRole('button', { name: 'Cancel' }))
    expect(onCancel).toHaveBeenCalled()
    expect(onConfirm).not.toHaveBeenCalled()
  })

  it('keeps Tab and Shift+Tab inside the dialog', async () => {
    const { user } = setupWithOpener()
    await user.click(screen.getByRole('button', { name: 'Delete stg-eu' }))
    const input = screen.getByLabelText(/type .* to confirm/i)
    expect(input).toHaveFocus()
    await user.type(input, 'stg-eu')
    const confirm = screen.getByRole('button', { name: 'Delete' })

    await user.tab()
    expect(screen.getByRole('button', { name: 'Cancel' })).toHaveFocus()
    await user.tab()
    expect(confirm).toHaveFocus()
    await user.tab() // from the last control
    expect(input).toHaveFocus()
    await user.tab({ shift: true }) // from the first control
    expect(confirm).toHaveFocus()
  })

  it('skips a disabled confirm button when wrapping', async () => {
    const { user } = setupWithOpener()
    await user.click(screen.getByRole('button', { name: 'Delete stg-eu' }))
    const input = screen.getByLabelText(/type .* to confirm/i)
    await user.tab({ shift: true })
    expect(screen.getByRole('button', { name: 'Cancel' })).toHaveFocus()
    await user.tab()
    expect(input).toHaveFocus()
  })

  it('pulls Tab back into the dialog when focus has left it for the page', async () => {
    const { user } = setupWithOpener()
    await user.click(screen.getByRole('button', { name: 'Delete stg-eu' }))
    ;(document.activeElement as HTMLElement).blur()
    expect(document.body).toHaveFocus()

    await user.tab()
    expect(screen.getByLabelText(/type .* to confirm/i)).toHaveFocus()
    ;(document.activeElement as HTMLElement).blur()
    await user.tab({ shift: true })
    expect(screen.getByRole('button', { name: 'Cancel' })).toHaveFocus()
  })

  it('keeps Tab inside the dialog after a click on its text', async () => {
    const { user } = setupWithOpener()
    await user.click(screen.getByRole('button', { name: 'Delete stg-eu' }))
    await user.click(screen.getByText('This removes the cluster.'))
    expect(screen.getByRole('dialog')).toContainElement(document.activeElement as HTMLElement)

    await user.tab()
    expect(screen.getByLabelText(/type .* to confirm/i)).toHaveFocus()
  })

  it('still cancels on Escape after a click on its text', async () => {
    const { user } = setupWithOpener()
    await user.click(screen.getByRole('button', { name: 'Delete stg-eu' }))
    await user.click(screen.getByText('This removes the cluster.'))
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it.each([
    ['Cancel', false, (user: User) => user.click(screen.getByRole('button', { name: 'Cancel' }))],
    ['Escape', false, (user: User) => user.keyboard('{Escape}')],
    ['Cancel under StrictMode', true, (user: User) => user.click(screen.getByRole('button', { name: 'Cancel' }))],
    ['Escape under StrictMode', true, (user: User) => user.keyboard('{Escape}')],
  ])('gives focus back to the button that opened it on %s', async (_how, strict, close) => {
    const { user } = setupWithOpener(strict)
    const opener = screen.getByRole('button', { name: 'Delete stg-eu' })
    await user.click(opener)
    expect(opener).not.toHaveFocus()
    await close(user)
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(opener).toHaveFocus()
  })

  it('keeps focus on the input under StrictMode', async () => {
    const { user } = setupWithOpener(true)
    await user.click(screen.getByRole('button', { name: 'Delete stg-eu' }))
    expect(screen.getByLabelText(/type .* to confirm/i)).toHaveFocus()
  })
})

type User = ReturnType<typeof userEvent.setup>

/** A page with a button that opens the dialog and another control after it. */
function setupWithOpener(strict = false) {
  function Page() {
    const [open, setOpen] = useState(false)
    return (
      <>
        <button type="button" onClick={() => setOpen(true)}>
          Delete stg-eu
        </button>
        <a href="#elsewhere">Elsewhere</a>
        <ConfirmDialog
          open={open}
          title="Delete cluster"
          description="This removes the cluster."
          expected="stg-eu"
          confirmLabel="Delete"
          onConfirm={() => setOpen(false)}
          onCancel={() => setOpen(false)}
        />
      </>
    )
  }
  render(strict ? <StrictMode><Page /></StrictMode> : <Page />)
  return { user: userEvent.setup() }
}
