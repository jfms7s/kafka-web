import { render } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { focusableIn } from './focusable'

const labels = (root: ParentNode) => focusableIn(root).map((el) => el.dataset.label)

describe('focusableIn', () => {
  it('finds the controls Tab can reach, in document order', () => {
    const { container } = render(
      <>
        <a href="#x" data-label="link" />
        <button type="button" data-label="button" />
        <input data-label="input" />
        <select data-label="select" />
        <textarea data-label="textarea" />
        <span tabIndex={0} data-label="tabindex" />
        <div contentEditable suppressContentEditableWarning data-label="contenteditable" />
        <details>
          <summary data-label="summary">More</summary>
        </details>
        <audio controls data-label="audio" />
        <video controls data-label="video" />
      </>,
    )
    expect(labels(container)).toEqual([
      'link',
      'button',
      'input',
      'select',
      'textarea',
      'tabindex',
      'contenteditable',
      'summary',
      'audio',
      'video',
    ])
  })

  it('skips disabled controls, even with a tabindex, and ones taken out of the tab order', () => {
    const { container } = render(
      <>
        <a data-label="link without href" />
        <button type="button" disabled data-label="disabled button" />
        <button type="button" disabled tabIndex={0} data-label="disabled button with tabindex" />
        <input disabled tabIndex={0} data-label="disabled input with tabindex" />
        <input type="hidden" data-label="hidden input" />
        <button type="button" tabIndex={-1} data-label="button with tabindex -1" />
        <span tabIndex={-1} data-label="tabindex -1" />
        <div contentEditable={false} data-label="contenteditable false" />
        <audio data-label="audio without controls" />
        <video data-label="video without controls" />
      </>,
    )
    expect(labels(container)).toEqual([])
  })
})
