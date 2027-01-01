import { expect, test } from 'vitest'
import { niceTicks, timeTicks } from './ticks'

test('price ticks are round, even, and cover the data', () => {
  expect(niceTicks(188.84, 189.21)).toEqual([188.8, 188.9, 189, 189.1, 189.2, 189.3])
  expect(niceTicks(419.2, 436.8)).toEqual([415, 420, 425, 430, 435, 440])
})

test('a flat line still gets a usable range', () => {
  const ticks = niceTicks(100, 100)
  expect(ticks.length).toBeGreaterThan(0)
  expect(ticks.every(Number.isFinite)).toBe(true)
})

test('time ticks fall on whole steps', () => {
  expect(timeTicks(61_500, 185_000, 60_000)).toEqual([120_000, 180_000])
})
