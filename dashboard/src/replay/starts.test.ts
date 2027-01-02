import { expect, test } from 'vitest'
import { startChoices, suggestedStart } from './starts'

const M = 60_000

test('offers every minute, newest first, with the alerts in each', () => {
  expect(startChoices(M, 3 * M, [M, 2 * M - 1, 3 * M])).toEqual([
    { start: 3 * M, alerts: 1 }, { start: 2 * M, alerts: 0 }, { start: M, alerts: 2 },
  ])
})

test('suggests the newest minute with an alert', () => {
  expect(suggestedStart(startChoices(M, 3 * M, [M, 2 * M]))).toBe(2 * M)
  expect(suggestedStart(startChoices(M, 3 * M, []))).toBe(3 * M)
  expect(suggestedStart([])).toBeUndefined()
})
