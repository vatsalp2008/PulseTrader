import { create } from 'zustand'
import type { MarketSource } from '../data/MarketSource'
import { recordedSource } from '../demo/recorded'
import { DEMO } from '../demo/replay'
import { marketSource } from '../replay/kafkaReplay'
import type { Anomaly, Health, Metric, Prices, Range, SymbolSummary } from '../types'

export const RANGE_MS: Record<Range, number> = { '1m': 60_000, '5m': 300_000, '1h': 3_600_000 }
const MAX_ANOMALIES = 200
export const HEATMAP_MS = 30 * 60_000

/** Longer ranges plot 5s windows to keep the point count reasonable. */
export const windowSize = (range: Range) => (range === '1h' ? '5s' : '1s')
export const ms = (row: { time: string }) => Date.parse(row.time)

const metricKey = (m: Metric) => `${m.time}|${m.symbol}|${m.window_size}`
export const anomalyKey = (a: Anomaly) => `${a.time}|${a.symbol}|${a.alert_type}`

/** Union of two lists without duplicates, oldest first. */
export function merge<T extends { time: string }>(a: T[], b: T[], key: (row: T) => string): T[] {
  const rows = new Map<string, T>()
  for (const row of [...a, ...b]) rows.set(key(row), row)
  return [...rows.values()].sort((x, y) => ms(x) - ms(y))
}

/** Rows within `span` of the newest one. Expects oldest first. */
export function latest<T extends { time: string }>(rows: T[], span: number): T[] {
  const newest = rows.at(-1)
  return newest ? rows.filter((row) => ms(row) > ms(newest) - span) : rows
}

/**
 * A symbol's price now: its newest trade, or the newest 1s average if the live
 * prices have stopped and that is more recent.
 */
export function currentPrice(
  { live, recent, summaries }: Pick<MarketState, 'live' | 'recent' | 'summaries'>, symbol: string,
): number | undefined {
  const last = recent[symbol]?.at(-1)
  const traded = live?.prices[symbol]
  if (traded !== undefined && (!last || live!.entered >= ms(last))) return traded
  return last?.avg_price ?? summaries[symbol]?.last_price
}

export interface MarketState {
  summaries: Record<string, SymbolSummary>
  /** Newest trade prices. */
  live: Prices | null
  /** Last minute of 1s windows per symbol, for the ticker. */
  recent: Record<string, Metric[]>
  symbol: string | null
  range: Range
  /** Windows for the selected symbol and range, for the chart. */
  series: Metric[]
  seriesLoading: boolean
  /** Last half hour of 1-minute windows for every symbol, for the heatmap. */
  volume: Metric[]
  /** Oldest first. */
  anomalies: Anomaly[]
  health: Health | null
  connected: boolean
  /** When live data last arrived, by this browser's clock. */
  lastUpdate: number | null
  error: string | null
  start(): () => void
  select(choice: { symbol?: string; range?: Range }): void
}

export function createMarketStore(source: MarketSource) {
  return create<MarketState>()((set, get) => {
    // Live rows that arrive while the chart is loading. Held back so they don't
    // mix with the previous selection, which stays on screen until then.
    let pending: Metric[] = []
    // Goes up on a rewind. Answers to questions from before it are ignored.
    let era = 0

    const addRecent = (rows: Metric[]) =>
      set(({ recent }) => {
        const next = { ...recent }
        for (const [symbol, added] of Object.entries(Object.groupBy(rows, (r) => r.symbol))) {
          const oneSecond = added!.filter((r) => r.window_size === '1s')
          if (oneSecond.length) {
            next[symbol] = latest(merge(next[symbol] ?? [], oneSecond, metricKey), RANGE_MS['1m'])
          }
        }
        return { recent: next }
      })

    const addSeries = (rows: Metric[]) =>
      set(({ series, symbol, range, seriesLoading }) => {
        const added = rows.filter((r) => r.symbol === symbol && r.window_size === windowSize(range))
        if (!added.length) return {}
        if (seriesLoading) {
          pending.push(...added)
          return {}
        }
        return { series: latest(merge(series, added, metricKey), RANGE_MS[range]) }
      })

    const addVolume = (rows: Metric[]) => {
      const added = rows.filter((r) => r.window_size === '1m')
      if (added.length) set(({ volume }) => ({ volume: latest(merge(volume, added, metricKey), HEATMAP_MS) }))
    }

    const addAnomalies = (rows: Anomaly[]) =>
      set(({ anomalies }) => ({
        anomalies: merge(anomalies, rows, anomalyKey).slice(-MAX_ANOMALIES),
      }))

    const fail = (error: unknown) =>
      set({ error: error instanceof Error ? error.message : String(error) })

    const loadSeries = async () => {
      const { symbol, range } = get()
      if (!symbol) return
      // Ignore an answer if the user has since picked something else.
      const asked = era
      const current = () => era === asked && get().symbol === symbol && get().range === range
      pending = []
      set({ seriesLoading: true })
      try {
        const rows = await source.metrics(range, symbol)
        if (!current()) return
        set({
          series: latest(merge(rows, pending, metricKey), RANGE_MS[range]),
          seriesLoading: false,
        })
      } catch (error) {
        if (current()) set({ series: [], seriesLoading: false })
        if (era === asked) fail(error)
      }
    }

    /** Runs on every (re)connect, so gaps from an outage get filled in. */
    const loadHistory = async () => {
      const asked = era
      try {
        const [summaries, recent, volume, anomalies, health] = await Promise.all([
          source.symbols(),
          source.metrics('1m'),
          source.volume(),
          source.anomalies(),
          source.health(),
        ])
        if (era !== asked) return
        set((state) => ({
          summaries: Object.fromEntries(summaries.map((s) => [s.symbol, s])),
          symbol: state.symbol ?? summaries[0]?.symbol ?? null,
          health,
          error: null,
        }))
        addRecent(recent)
        addVolume(volume)
        addAnomalies(anomalies)
        await loadSeries()
      } catch (error) {
        if (era === asked) fail(error)
      }
    }

    return {
      summaries: {},
      live: null,
      recent: {},
      symbol: null,
      range: '5m',
      series: [],
      seriesLoading: false,
      volume: [],
      anomalies: [],
      health: null,
      connected: false,
      lastUpdate: null,
      error: null,

      start: () =>
        source.subscribe({
          onPrices: (live) => set({ live }),
          onMetrics: (rows) => {
            set({ lastUpdate: Date.now() })
            addRecent(rows)
            addSeries(rows)
            addVolume(rows)
            // The pipeline started after the page did: fetch the symbol list.
            if (rows.some((r) => !(r.symbol in get().summaries))) void loadHistory()
          },
          onAnomalies: addAnomalies,
          onHealth: (health) => set({ health }),
          onRewind: (quietMs) => {
            era++
            set({
              live: null, recent: {}, series: [], seriesLoading: false, volume: [], anomalies: [],
              lastUpdate: Date.now() - quietMs,
            })
          },
          onConnected: (connected) => {
            set({ connected })
            if (connected) void loadHistory()
          },
        }),

      select: (choice) => {
        set(choice)
        void loadSeries()
      },
    }
  })
}

export const useMarket = createMarketStore(DEMO ? recordedSource : marketSource)
