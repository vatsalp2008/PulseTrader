import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import type { FeedHandlers } from '../data/MarketSource'
import type { Metric } from '../types'
import { backToLive, marketSource, setReplaySpeed, startReplay, useKafkaReplay } from './kafkaReplay'

class FakeSocket {
  static OPEN = 1
  static all: FakeSocket[] = []
  static to = (path: string) => FakeSocket.all.filter((s) => s.url.includes(path))
  readyState = 1
  sent: string[] = []
  onopen?: () => void
  onmessage?: (event: { data: string }) => void
  onclose?: () => void
  constructor(readonly url: string) {
    FakeSocket.all.push(this)
  }
  send(text: string) {
    this.sent.push(text)
  }
  close() {
    this.readyState = 3
    this.onclose?.()
  }
  receive(message: object) {
    this.onmessage?.({ data: JSON.stringify(message) })
  }
}

const START = Date.UTC(2026, 0, 1, 12, 0)
const metric = (second: number, symbol = 'AAPL', window_size: Metric['window_size'] = '1s') =>
  ({ time: new Date(START + second * 1000).toISOString(), symbol, window_size }) as Metric

let handlers: { [K in keyof FeedHandlers]: ReturnType<typeof vi.fn> }
let asked: string[]
let stop: () => void

beforeEach(() => {
  FakeSocket.all = []
  asked = []
  vi.stubGlobal('WebSocket', FakeSocket)
  vi.stubGlobal('window', { location: { href: 'http://localhost/' } })
  vi.stubGlobal('fetch', async (url: string) => {
    asked.push(url)
    return { ok: true, json: async () => [metric(-1)] }
  })
  handlers = {
    onPrices: vi.fn(), onMetrics: vi.fn(), onAnomalies: vi.fn(), onHealth: vi.fn(), onConnected: vi.fn(), onRewind: vi.fn(),
  }
  stop = marketSource.subscribe(handlers as unknown as FeedHandlers)
})
afterEach(() => {
  stop()
  backToLive()
  vi.unstubAllGlobals()
})

const replaySocket = () => FakeSocket.to('/ws/replay').at(-1)!

test('a replay takes over from the live feeds, and passes on what it receives', () => {
  startReplay(START, 2)
  expect(FakeSocket.to('/ws/metrics')[0]!.readyState).toBe(3)
  expect(handlers.onRewind).toHaveBeenCalledOnce()
  expect(new URL(replaySocket().url).searchParams.get('start')).toBe('2026-01-01T12:00:00.000Z')
  expect(new URL(replaySocket().url).searchParams.get('speed')).toBe('2')

  replaySocket().onopen!()
  expect(handlers.onConnected).toHaveBeenLastCalledWith(true)
  replaySocket().receive({ at: START + 3100, prices: { entered: 1, prices: {} }, metrics: [metric(0)], anomalies: [] })
  expect(handlers.onPrices).toHaveBeenCalledOnce()
  expect(handlers.onMetrics).toHaveBeenCalledWith([metric(0)])
  expect(useKafkaReplay.getState().at).toBe(START + 3000)
})

test('history is as it was at the start, followed by what has been replayed', async () => {
  startReplay(START, 1)
  replaySocket().receive({ at: START + 3100, metrics: [metric(0), metric(0, 'SPY'), metric(0, 'AAPL', '5s')] })
  expect(await marketSource.metrics('5m', 'AAPL')).toEqual([metric(-1), metric(0)])
  expect(new URL(asked[0]!, 'http://x').searchParams.get('at')).toBe('2026-01-01T12:00:00.000Z')
  expect(await marketSource.metrics('1h')).toEqual([metric(-1), metric(0, 'AAPL', '5s')])
})

test('the speed can change during a replay', () => {
  startReplay(START, 1)
  setReplaySpeed(5)
  expect(replaySocket().sent).toEqual(['{"speed":5}'])
  expect(useKafkaReplay.getState().speed).toBe(5)
})

test('reaching the present goes back to live', () => {
  startReplay(START, 5)
  const live = FakeSocket.to('/ws/metrics').length
  replaySocket().receive({ ended: true })
  expect(useKafkaReplay.getState().at).toBeNull()
  expect(FakeSocket.to('/ws/metrics')).toHaveLength(live + 1)
  expect(handlers.onRewind).toHaveBeenCalledTimes(2)
})

test('a replay that fails says why, and stays where it was', () => {
  startReplay(START, 1)
  replaySocket().receive({ error: 'Kafka has deleted the trades.' })
  replaySocket().close()
  expect(useKafkaReplay.getState()).toMatchObject({ at: START, error: 'Kafka has deleted the trades.' })

  startReplay(START, 1)
  expect(useKafkaReplay.getState().error).toBeNull()
  replaySocket().close()
  expect(useKafkaReplay.getState().error).toContain('lost')
})

test('leaving a replay is not a failure', () => {
  startReplay(START, 1)
  const socket = replaySocket()
  backToLive()
  expect(socket.readyState).toBe(3)
  expect(useKafkaReplay.getState()).toEqual({ at: null, speed: 1, error: null })
})
