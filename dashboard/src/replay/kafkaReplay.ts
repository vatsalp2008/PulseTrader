import { create } from 'zustand'
import { get, healthFeed, liveSource, socketUrl } from '../data/liveSource'
import type { MarketSource } from '../data/MarketSource'
import { switchable } from '../data/switchable'
import type { Anomaly, Metric, Prices } from '../types'

export type Speed = 1 | 2 | 5

/** The first and last minute a replay can start from. Null if Kafka has no complete minute. */
export type ReplayRange = { earliest: string; latest: string } | null
export const replayRange = () => get<ReplayRange>('/api/replay')

/** What the API sends for each 100 ms of trading, or once at the end. */
interface Message {
  at?: number
  prices?: Prices
  metrics?: Metric[]
  anomalies?: Anomaly[]
  ended?: true
  error?: string
}

interface ReplayState {
  /** The time being shown, in ms. Null when the dashboard is live. */
  at: number | null
  speed: Speed
  error: string | null
}

const LIVE: ReplayState = { at: null, speed: 1, error: null }
export const useKafkaReplay = create<ReplayState>()(() => LIVE)

/** The live API, except during a replay. */
const { source, switchTo } = switchable(liveSource)
export { source as marketSource }
let socket: WebSocket | undefined

export function startReplay(start: number, speed: Speed) {
  useKafkaReplay.setState({ at: start, speed, error: null })
  switchTo(replaySource(start, speed))
}

export function setReplaySpeed(speed: Speed) {
  useKafkaReplay.setState({ speed })
  if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ speed }))
}

export function backToLive() {
  useKafkaReplay.setState(LIVE)
  switchTo(liveSource)
}

/** What was known at the start comes from the database; everything after that from the replay. */
function replaySource(start: number, speed: Speed): MarketSource {
  const at = new Date(start).toISOString()
  const windows: Metric[] = []
  const alerts: Anomaly[] = []

  return {
    symbols: () => get('/api/symbols', { at }),
    async metrics(range, symbol) {
      const before = await get<Metric[]>('/api/metrics', { at, window: range, ...(symbol && { symbol }) })
      const size = range === '1h' ? '5s' : '1s'
      return before.concat(windows.filter((m) => m.window_size === size && (!symbol || m.symbol === symbol)))
    },
    async volume() {
      const before = await get<Metric[]>('/api/volume', { at, since: '1h' })
      return before.concat(windows.filter((m) => m.window_size === '1m'))
    },
    anomalies: async () => (await get<Anomaly[]>('/api/anomalies', { at, since: '1h' })).concat(alerts),
    health: liveSource.health, // the pipeline isn't being replayed

    subscribe(handlers) {
      const query = new URLSearchParams({ start: at, speed: String(speed) })
      const mine = (socket = new WebSocket(socketUrl(`/ws/replay?${query}`)))
      let over = false
      const stopHealth = healthFeed(handlers.onHealth)
      const fail = (error: string) => {
        over = true
        useKafkaReplay.setState({ error })
      }
      mine.onopen = () => {
        if (!over) handlers.onConnected(true)
      }
      mine.onmessage = (event) => {
        if (over) return
        const m = JSON.parse(event.data as string) as Message
        if (m.error) return fail(m.error)
        if (m.ended) return backToLive()
        if (m.prices) handlers.onPrices(m.prices)
        if (m.metrics) {
          windows.push(...m.metrics)
          handlers.onMetrics(m.metrics)
        }
        if (m.anomalies) {
          alerts.push(...m.anomalies)
          handlers.onAnomalies(m.anomalies)
        }
        // The banner shows whole seconds.
        const second = Math.floor(m.at! / 1000) * 1000
        if (second !== useKafkaReplay.getState().at) useKafkaReplay.setState({ at: second })
      }
      mine.onclose = () => {
        if (!over) fail('The connection to the API was lost.')
      }
      return () => {
        over = true
        stopHealth()
        mine.close()
      }
    },
  }
}
