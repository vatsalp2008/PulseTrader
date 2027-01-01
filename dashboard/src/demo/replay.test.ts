import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { createMarketStore } from '../store/marketStore'
import { createReplay, type Recording } from './replay'

const START = Date.UTC(2026, 0, 1)
const at = (second: number) => new Date(START + second * 1000).toISOString()
const row = (second: number, size = '1s', symbol = 'AAPL') => [at(second), symbol, size, 100 + second, 10, 20, 0.5, 100 + second]
const health = (age: number) => ({ status: 'ok' as const, data_age_seconds: age, pipeline: null })
const anomaly = (second: number) => ({
  time: at(second), symbol: 'AAPL', alert_type: 'PRICE_SPIKE' as const, severity: 'HIGH' as const,
  z_score: 5, observed: 1, baseline: 1, description: '',
})

/** Ten seconds long. One window a second arrives, except between 4s and 8s. */
const recording: Recording = {
  started: at(0),
  length: 10_000,
  check: { trades: 1, windows: 1, malformed: 1 },
  steps: [{ at: 0, step: 'normal' }, { at: 4000, step: 'killed' }],
  columns: ['time', 'symbol', 'window_size', 'vwap', 'trade_count', 'volume', 'buy_ratio', 'avg_price'],
  symbols: [{ symbol: 'AAPL', last_price: 1, last_time: at(-1), reference_price: 1, reference_time: at(-1) }],
  metrics: [row(-400), row(-2), row(-1), row(-3000, '5s'), row(-60, '1m')],
  anomalies: [anomaly(-5)],
  health: health(1),
  messages: [
    { at: 1000, metrics: [row(1)] },
    { at: 2000, metrics: [row(2)] },
    { at: 3000, metrics: [row(3)], },
    { at: 3500, health: health(2) },
    { at: 8000, metrics: [row(4), row(5), row(6), row(7), row(0, '1m')] },
    { at: 8000, anomalies: [anomaly(6)] },
  ],
}

let stop = () => {}
beforeEach(() => { vi.useFakeTimers() })
afterEach(() => {
  stop()
  vi.useRealTimers()
})

async function playing(load = async () => recording) {
  const { source, useReplay } = createReplay(load)
  const store = createMarketStore(source)
  stop = store.getState().start()
  await vi.advanceTimersByTimeAsync(0)
  const seconds = () => store.getState().series.map((m) => (Date.parse(m.time) - START) / 1000)
  return { store, useReplay, seconds }
}

test('starts with the history the API would have returned', async () => {
  const { store, seconds } = await playing()
  expect(seconds()).toEqual([-2, -1]) // the chart shows 5 minutes of 1s windows
  expect(store.getState().volume).toHaveLength(1)
  expect(store.getState().anomalies).toHaveLength(1)
  store.getState().select({ range: '1h' })
  await vi.advanceTimersByTimeAsync(0)
  expect(seconds()).toEqual([-3000])
})

test('plays messages when they originally arrived', async () => {
  const { store, seconds } = await playing()
  await vi.advanceTimersByTimeAsync(2500)
  expect(seconds()).toEqual([-2, -1, 1, 2])
  await vi.advanceTimersByTimeAsync(5000) // in the outage
  expect(seconds()).toEqual([-2, -1, 1, 2, 3])
  expect(store.getState().health?.data_age_seconds).toBe(2)
  await vi.advanceTimersByTimeAsync(1000)
  expect(seconds()).toEqual([-2, -1, 1, 2, 3, 4, 5, 6, 7])
  expect(store.getState().anomalies).toHaveLength(2)
})

test('jumping ahead fills in what was skipped, and jumping back removes it', async () => {
  const { store, useReplay, seconds } = await playing()
  useReplay.getState().jump(9000)
  await vi.advanceTimersByTimeAsync(0)
  expect(seconds()).toEqual([-2, -1, 1, 2, 3, 4, 5, 6, 7])
  useReplay.getState().jump(1500)
  await vi.advanceTimersByTimeAsync(0)
  expect(seconds()).toEqual([-2, -1, 1])
  expect(store.getState().anomalies).toHaveLength(1)
  expect(store.getState().health?.data_age_seconds).toBe(1)
  await vi.advanceTimersByTimeAsync(1000)
  expect(seconds()).toEqual([-2, -1, 1, 2])
})

test('jumping into an outage shows how long it has lasted', async () => {
  const { store, useReplay } = await playing()
  useReplay.getState().jump(7000) // the last window arrived at 3s
  expect(Date.now() - store.getState().lastUpdate!).toBe(4000)
})

test('starts over at the end', async () => {
  const { useReplay, seconds } = await playing()
  await vi.advanceTimersByTimeAsync(9900)
  expect(useReplay.getState().seconds).toBe(9)
  await vi.advanceTimersByTimeAsync(300)
  expect(useReplay.getState().seconds).toBe(0)
  expect(seconds()).toEqual([-2, -1])
})

test('says so when the recording can’t be loaded', async () => {
  const { store } = await playing(async () => { throw new Error('the recording returned 404') })
  expect(store.getState().error).toBe('the recording returned 404')
})
