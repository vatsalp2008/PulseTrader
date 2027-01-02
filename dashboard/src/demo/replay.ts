import { create } from 'zustand'
import type { FeedHandlers, MarketSource } from '../data/MarketSource'
import type { Anomaly, Health, Metric, Prices, SymbolSummary } from '../types'

/** Whether this is the online demo (`npm run build:demo`), which has no API. */
export const DEMO = import.meta.env.MODE === 'demo'

export type StepName = 'normal' | 'malformed' | 'killed' | 'restarted' | 'caught_up'
type Row = (string | number)[]

/** A session saved by demo/record.py. `at` and `length` are in ms from the start. */
export interface Recording {
  started: string
  length: number
  /** What the failure test counted while this was recorded. */
  check: { trades: number; windows: number; malformed: number }
  steps: { at: number; step: StepName }[]
  /** The order of values in each metrics row. */
  columns: (keyof Metric)[]
  // What the API returned at the start…
  symbols: SymbolSummary[]
  metrics: Row[]
  anomalies: Anomaly[]
  health: Health
  // …and what it sent after that.
  messages: { at: number; prices?: Prices; metrics?: Row[]; anomalies?: Anomaly[]; health?: Health }[]
}

interface ReplayState {
  recording: Recording | null
  /** Whole seconds since the start. */
  seconds: number
  jump(at: number): void
}

const LOOKBACK_MS = { '1m': 60_000, '5m': 300_000, '1h': 3_600_000 }
const TICK_MS = 200

/** Plays a recording in real time, on a loop, as if it were the live API. */
export function createReplay(load: () => Promise<Recording>) {
  let loading: Promise<Recording> | undefined
  const recorded = () => (loading ??= load())
  let origin = 0
  const position = () => performance.now() - origin

  const decode = ({ columns }: Recording, rows: Row[] = []) =>
    rows.map((row) => Object.fromEntries(columns.map((c, i) => [c, row[i]])) as unknown as Metric)

  /** What the API knew at this point of the recording. */
  const known = async () => {
    const r = await recorded()
    const at = position()
    const played = r.messages.filter((m) => m.at <= at)
    const now = Date.parse(r.started) + at
    const since = (lookback: number) => (row: { time: string }) => Date.parse(row.time) > now - lookback
    return {
      symbols: r.symbols,
      metrics: (size: Metric['window_size'], lookback: number) =>
        decode(r, [...r.metrics, ...played.flatMap((m) => m.metrics ?? [])])
          .filter((m) => m.window_size === size).filter(since(lookback)),
      anomalies: [...r.anomalies, ...played.flatMap((m) => m.anomalies ?? [])].filter(since(LOOKBACK_MS['1h'])),
      health: played.findLast((m) => m.health)?.health ?? r.health,
    }
  }

  const useReplay = create<ReplayState>()(() => ({ recording: null, seconds: 0, jump: () => {} }))

  const source: MarketSource = {
    symbols: async () => (await known()).symbols,
    metrics: async (range, symbol) =>
      (await known()).metrics(range === '1h' ? '5s' : '1s', LOOKBACK_MS[range])
        .filter((m) => !symbol || m.symbol === symbol),
    volume: async () => (await known()).metrics('1m', LOOKBACK_MS['1h']),
    anomalies: async () => (await known()).anomalies,
    health: async () => (await known()).health,

    subscribe(handlers: FeedHandlers) {
      let timer: ReturnType<typeof setInterval> | undefined
      let stopped = false

      const play = (r: Recording) => {
        let next = 0
        const jump = (at: number) => {
          origin = performance.now() - at
          next = r.messages.filter((m) => m.at <= at).length
          useReplay.setState({ seconds: Math.floor(at / 1000) })
          handlers.onRewind(at - (r.messages.findLast((m) => m.metrics && m.at <= at)?.at ?? 0))
          handlers.onConnected(true)
        }
        const tick = () => {
          const at = position()
          if (at >= r.length) return jump(0)
          for (let m = r.messages[next]; m && m.at <= at; m = r.messages[++next]) {
            if (m.prices) handlers.onPrices(m.prices)
            if (m.metrics) handlers.onMetrics(decode(r, m.metrics))
            if (m.anomalies) handlers.onAnomalies(m.anomalies)
            if (m.health) handlers.onHealth(m.health)
          }
          useReplay.setState({ seconds: Math.floor(at / 1000) })
        }
        useReplay.setState({ recording: r, jump })
        jump(0)
        timer = setInterval(tick, TICK_MS)
      }

      recorded().then(
        (r) => { if (!stopped) play(r) },
        // Loading the page's data will now fail too, and say why.
        () => { if (!stopped) handlers.onConnected(true) },
      )
      return () => {
        stopped = true
        clearInterval(timer)
      }
    },
  }
  return { source, useReplay }
}
