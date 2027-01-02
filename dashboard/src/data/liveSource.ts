import type { MarketSource } from './MarketSource'
import { reconnectingSocket } from './reconnectingSocket'

async function get<T>(path: string, params: Record<string, string> = {}): Promise<T> {
  const response = await fetch(`${path}?${new URLSearchParams(params)}`)
  if (!response.ok) throw new Error(`${path} returned ${response.status}`)
  return response.json() as Promise<T>
}

function socketUrl(path: string): string {
  const url = new URL(path, window.location.href)
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
  return url.href
}

/** The running PulseTrader API. */
export const liveSource: MarketSource = {
  symbols: () => get('/api/symbols'),
  metrics: (range, symbol) => get('/api/metrics', { window: range, ...(symbol && { symbol }) }),
  volume: () => get('/api/volume', { since: '1h' }),
  anomalies: () => get('/api/anomalies', { since: '1h' }),
  health: () => get('/api/health'),

  subscribe({ onPrices, onMetrics, onAnomalies, onHealth, onConnected }) {
    // Connected means both market data channels are open.
    const open = { metrics: false, anomalies: false }
    let connected = false
    const track = (channel: keyof typeof open) => (isOpen: boolean) => {
      open[channel] = isOpen
      const now = open.metrics && open.anomalies
      if (now !== connected) onConnected((connected = now))
    }
    const stops = [
      reconnectingSocket(socketUrl('/ws/prices'), (d) => onPrices(JSON.parse(d)), () => {}),
      reconnectingSocket(socketUrl('/ws/metrics'), (d) => onMetrics(JSON.parse(d)), track('metrics')),
      reconnectingSocket(socketUrl('/ws/anomalies'), (d) => onAnomalies(JSON.parse(d)), track('anomalies')),
      reconnectingSocket(socketUrl('/ws/health'), (d) => onHealth(JSON.parse(d)), () => {}),
    ]
    return () => stops.forEach((stop) => stop())
  },
}
