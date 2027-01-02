import { beforeEach, expect, test, vi } from 'vitest'
import type { FeedHandlers, MarketSource } from '../data/MarketSource'
import type { Anomaly, Metric, Range } from '../types'
import { createMarketStore, currentPrice } from './marketStore'

const at = (second: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, second)).toISOString()

const metric = (second: number, symbol = 'AAPL', vwap = 100, window_size: Metric['window_size'] = '1s'): Metric => ({
  time: at(second), symbol, window_size, vwap, trade_count: 1, volume: 1, buy_ratio: 0.5, avg_price: vwap,
})

const anomaly = (second: number): Anomaly => ({
  time: at(second), symbol: 'AAPL', alert_type: 'PRICE_SPIKE', severity: 'HIGH',
  z_score: 5, observed: 1, baseline: 1, description: '',
})

const summary = (symbol: string) => ({
  symbol, last_price: 1, last_time: at(0), reference_price: 1, reference_time: at(0),
})

let feed: FeedHandlers
let source: MarketSource & { metrics: ReturnType<typeof vi.fn> }

beforeEach(() => {
  source = {
    symbols: async () => [summary('AAPL'), summary('SPY')],
    metrics: vi.fn(async (_range: Range, _symbol?: string): Promise<Metric[]> => []),
    volume: async () => [],
    anomalies: async () => [anomaly(1)],
    health: async () => ({ status: 'ok', data_age_seconds: 4, pipeline: null }),
    subscribe: (handlers) => {
      feed = handlers
      return () => {}
    },
  }
})

const settle = () => new Promise((resolve) => setTimeout(resolve, 0))

async function connected() {
  const store = createMarketStore(source)
  store.getState().start()
  feed.onConnected(true)
  await settle()
  return store
}

test('history and live updates overlap without duplicates', async () => {
  source.metrics.mockImplementation(async () => [metric(1), metric(2)])
  const store = await connected()
  feed.onMetrics([metric(2), metric(3)])
  feed.onAnomalies([anomaly(1), anomaly(9)])
  expect(store.getState().series.map((m) => m.time)).toEqual([at(1), at(2), at(3)])
  expect(store.getState().recent.AAPL).toHaveLength(3)
  expect(store.getState().anomalies).toHaveLength(2)
})

test('a corrected window replaces the one shown', async () => {
  const store = await connected()
  feed.onMetrics([metric(1), metric(2)])
  feed.onMetrics([metric(1, 'AAPL', 101)])
  expect(store.getState().series.map((m) => m.vwap)).toEqual([101, 100])
  expect(store.getState().recent.AAPL?.map((m) => m.vwap)).toEqual([101, 100])
})

test('the price shown is the newest trade, unless live prices have stopped', async () => {
  const store = await connected()
  const shown = () => currentPrice(store.getState(), 'AAPL')
  expect(shown()).toBe(1)                                  // from the symbol list
  feed.onMetrics([metric(5, 'AAPL', 100)])
  expect(shown()).toBe(100)
  feed.onPrices({ entered: Date.parse(at(7)), prices: { AAPL: 102 } })
  expect(shown()).toBe(102)
  feed.onMetrics([metric(6, 'AAPL', 101)])                 // older than the trade
  expect(shown()).toBe(102)
  feed.onMetrics([metric(8, 'AAPL', 103)])
  expect(shown()).toBe(103)
  feed.onRewind(0)
  expect(shown()).toBe(1)
})

test('windows that arrive out of order are put in order', async () => {
  const store = await connected()
  feed.onMetrics([metric(3)])
  feed.onMetrics([metric(2)])
  expect(store.getState().series.map((m) => m.time)).toEqual([at(2), at(3)])
})

test('data older than the selected range is discarded', async () => {
  const store = await connected()
  store.getState().select({ range: '1m' })
  await settle()
  for (let s = 0; s < 200; s++) feed.onMetrics([metric(s)])
  expect(store.getState().series).toHaveLength(60)
  expect(store.getState().recent.AAPL).toHaveLength(60)
})

test('the chart only takes the selected symbol and window size', async () => {
  const store = await connected()
  feed.onMetrics([metric(5), metric(5, 'SPY'), metric(5, 'AAPL', 1, '5s')])
  expect(store.getState().series).toEqual([metric(5)])
  store.getState().select({ range: '1h' })
  await settle()
  expect(store.getState().series).toEqual([])
  feed.onMetrics([metric(6), metric(5, 'AAPL', 1, '5s')])
  expect(store.getState().series.map((m) => m.window_size)).toEqual(['5s'])
})

test('a slow response for an earlier selection is ignored', async () => {
  const store = await connected()
  let answerAapl!: (rows: Metric[]) => void
  source.metrics.mockImplementation((_range: Range, symbol?: string) =>
    symbol === 'AAPL'
      ? new Promise((resolve) => (answerAapl = resolve))
      : Promise.resolve([metric(1, 'SPY', 500)]),
  )
  store.getState().select({ symbol: 'AAPL' })
  store.getState().select({ symbol: 'SPY' })
  await settle()
  answerAapl([metric(1, 'AAPL', 100)])
  await settle()
  expect(store.getState().series.map((m) => m.symbol)).toEqual(['SPY'])
  expect(store.getState().seriesLoading).toBe(false)
})

test('reconnecting reloads history and keeps the selection', async () => {
  const store = await connected()
  store.getState().select({ symbol: 'SPY' })
  await settle()
  feed.onConnected(false)
  expect(store.getState().connected).toBe(false)
  source.metrics.mockImplementation(async (_range: Range, symbol?: string) => (symbol ? [metric(7, symbol)] : []))
  feed.onConnected(true)
  await settle()
  expect(store.getState().symbol).toBe('SPY')
  expect(store.getState().series).toEqual([metric(7, 'SPY')])
})

test('a failed request is reported and clears after recovery', async () => {
  source.metrics.mockRejectedValueOnce(new Error('/api/metrics returned 500'))
  const store = await connected()
  expect(store.getState().error).toContain('500')
  feed.onConnected(true)
  await settle()
  expect(store.getState().error).toBeNull()
})

test('live rows during a symbol change never mix with the previous symbol', async () => {
  const store = await connected()
  feed.onMetrics([metric(1)])
  let answer!: (rows: Metric[]) => void
  source.metrics.mockImplementation(() => new Promise((resolve) => (answer = resolve)))
  store.getState().select({ symbol: 'SPY' })
  feed.onMetrics([metric(3, 'SPY')])
  expect(store.getState().series).toEqual([metric(1)])
  answer([metric(2, 'SPY')])
  await settle()
  expect(store.getState().series).toEqual([metric(2, 'SPY'), metric(3, 'SPY')])
})

test('a failed load never leaves the previous symbol under the new name', async () => {
  const store = await connected()
  feed.onMetrics([metric(1)])
  source.metrics.mockRejectedValueOnce(new Error('down'))
  store.getState().select({ symbol: 'SPY' })
  await settle()
  expect(store.getState().series).toEqual([])
})

test('the heatmap keeps half an hour of 1-minute windows and ignores shorter ones', async () => {
  source.volume = async () => [metric(0, 'AAPL', 1, '1m'), metric(60, 'AAPL', 1, '1m')]
  const store = await connected()
  feed.onMetrics([metric(1800, 'SPY', 1, '1m'), metric(1800), metric(1800, 'AAPL', 1, '5s')])
  expect(store.getState().volume.map((m) => [m.symbol, m.time])).toEqual([['AAPL', at(60)], ['SPY', at(1800)]])
})

test('health reports replace each other', async () => {
  const store = await connected()
  expect(store.getState().health?.status).toBe('ok')
  feed.onHealth({ status: 'stale', data_age_seconds: 20, pipeline: null })
  expect(store.getState().health?.status).toBe('stale')
})

test('answers from before a rewind are ignored', async () => {
  const store = await connected()
  let answer!: (rows: Metric[]) => void
  source.metrics.mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)))
  feed.onConnected(true)                                   // asks for the newest history
  feed.onRewind(0)
  feed.onConnected(true)
  await settle()
  answer([metric(50)])
  await settle()
  expect(store.getState().recent).toEqual({})
  expect(store.getState().seriesLoading).toBe(false)
})
