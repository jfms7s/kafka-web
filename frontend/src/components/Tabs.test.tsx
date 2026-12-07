import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { Tabs } from './Tabs'

const TABS = [
  { id: 'one', label: 'One' },
  { id: 'two', label: 'Two' },
] as const

describe('Tabs', () => {
  it('points aria-controls only from the selected tab, at the rendered panel', () => {
    render(
      <Tabs tabs={TABS} active="two" onChange={() => {}} label="Sections">
        panel two
      </Tabs>,
    )

    const panel = screen.getByRole('tabpanel')
    expect(screen.getByRole('tab', { name: 'Two' })).toHaveAttribute('aria-controls', panel.id)
    expect(screen.getByRole('tab', { name: 'One' })).not.toHaveAttribute('aria-controls')
    expect(panel).toHaveAccessibleName('Two')
  })
})
