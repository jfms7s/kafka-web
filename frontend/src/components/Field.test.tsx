import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { Field } from './Field'

describe('Field', () => {
  it('names the control by its label and leaves it valid without an error', () => {
    render(<Field label="Count">{(props) => <input {...props} />}</Field>)

    const input = screen.getByRole('textbox', { name: 'Count' })
    expect(input).not.toHaveAttribute('aria-invalid')
    expect(input).not.toHaveAttribute('aria-describedby')
  })

  it('describes the control by its hint and error and marks it invalid', () => {
    render(
      <Field label="Partition" hint="Optional" error="Must be a number">
        {(props) => <input {...props} />}
      </Field>,
    )

    const input = screen.getByRole('textbox', { name: 'Partition' })
    expect(input).toHaveAttribute('aria-invalid', 'true')
    expect(input).toHaveAccessibleDescription('Optional Must be a number')
  })

  it('uses the given id for the control and its error', () => {
    render(
      <Field label="Name" id="f-name" error="Taken">
        {(props) => <input {...props} />}
      </Field>,
    )

    expect(screen.getByRole('textbox', { name: 'Name' })).toHaveAttribute('id', 'f-name')
    expect(screen.getByText('Taken')).toHaveAttribute('id', 'f-name-error')
  })
})
