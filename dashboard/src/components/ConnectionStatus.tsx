import { useEffect, useState } from 'react'
import { DEMO } from '../demo/replay'
import { useKafkaReplay } from '../replay/kafkaReplay'
import { useMarket } from '../store/marketStore'

const STALE_MS = 10_000

export type Feed = 'live' | 'waiting' | 'stale' | 'offline'

export function useFeed(): { feed: Feed; quietSeconds: number } {
  const connected = useMarket((s) => s.connected)
  const lastUpdate = useMarket((s) => s.lastUpdate)
  const [now, setNow] = useState(Date.now)
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(timer)
  }, [])
  const quiet = lastUpdate === null ? 0 : Math.max(0, now - lastUpdate)
  const feed = !connected ? 'offline' : lastUpdate === null ? 'waiting' : quiet > STALE_MS ? 'stale' : 'live'
  return { feed, quietSeconds: Math.round(quiet / 1000) }
}

export function ConnectionStatus({ feed, quietSeconds }: { feed: Feed; quietSeconds: number }) {
  const replaying = useKafkaReplay((s) => s.at !== null)
  const failed = useKafkaReplay((s) => s.error !== null)
  const { icon, color, text } = failed ? { icon: '✕', color: 'text-critical', text: 'Replay stopped' } : {
    live: replaying || DEMO
      ? { icon: '●', color: 'text-series-1', text: 'Replaying' }
      : { icon: '●', color: 'text-good', text: 'Live' },
    waiting: { icon: '○', color: 'text-ink-2', text: 'Waiting for data' },
    stale: { icon: '▲', color: 'text-warning', text: `Stale: no new data for ${quietSeconds}s` },
    offline: DEMO
      ? { icon: '○', color: 'text-ink-2', text: 'Loading the recording…' }
      : { icon: '✕', color: 'text-critical', text: 'Disconnected, reconnecting…' },
  }[feed]
  return (
    <p role="status" className="flex items-center gap-2 rounded-full border border-line bg-surface px-3 py-1 text-sm">
      <span aria-hidden className={color}>{icon}</span>
      {text}
    </p>
  )
}
