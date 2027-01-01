import { expect, test } from 'vitest'
import { percent } from './format'

test('percent is signed, except when it rounds to zero', () => {
  expect(percent(0.00324)).toBe('+0.32%')
  expect(percent(-0.0029)).toBe('\u22120.29%')
  expect(percent(-0.00001)).toBe('0.00%')
})
