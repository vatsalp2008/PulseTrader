import { useEffect, useState } from 'react'
import { AnomalyFeed } from './components/AnomalyFeed'
import { ConnectionStatus, useFeed } from './components/ConnectionStatus'
import { PipelineHealth } from './components/PipelineHealth'
import { PriceTicker } from './components/PriceTicker'
import { VolumeHeatmap } from './components/VolumeHeatmap'
import { ChartControls, VWAPChart } from './components/VWAPChart'
import { DEMO } from './demo/replay'
import { ReplayBanner } from './demo/ReplayBanner'
import { useKafkaReplay } from './replay/kafkaReplay'
import { ReplayPanel } from './replay/ReplayPanel'
import { useMarket } from './store/marketStore'

export function App() {
  const start = useMarket((s) => s.start)
  const error = useMarket((s) => s.error)
  const { feed, quietSeconds } = useFeed()
  const replaying = useKafkaReplay((s) => s.at !== null)
  const [choosing, setChoosing] = useState(false)
  useEffect(() => start(), [start])

  // Old numbers shouldn't look current. The health panel stays bright while data
  // is stale, since that's when it's needed.
  const dim = (outdated: boolean) => `transition-opacity ${outdated ? 'opacity-60' : ''}`
  const old = dim(feed === 'stale' || feed === 'offline')
  const health = <div className={dim(feed === 'offline')}><PipelineHealth /></div>
  return (
    <div className="mx-auto max-w-[90rem] space-y-4 p-4 sm:p-6">
      <header className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold">PulseTrader</h1>
          <p className="text-sm text-ink-2">
            {DEMO ? 'A real-time streaming pipeline: Kafka, Flink, TimescaleDB'
              : replaying ? 'Simulated market data, worked out again from the trades in Kafka.'
              : 'Simulated market data. Prices are live; charts and alerts follow a few seconds behind.'}
          </p>
        </div>
        <div className="flex items-center gap-3">
          {!DEMO && !replaying && (
            <button
              type="button" aria-expanded={choosing} onClick={() => setChoosing(!choosing)}
              className="cursor-pointer rounded-md border border-line bg-surface px-3 py-1 text-sm hover:bg-hover"
            >
              Replay…
            </button>
          )}
          <ConnectionStatus feed={feed} quietSeconds={quietSeconds} />
        </div>
      </header>
      {DEMO ? <ReplayBanner /> : <ReplayPanel open={choosing} onClose={() => setChoosing(false)} />}
      {error && feed !== 'offline' && (
        <p role="alert" className="rounded-lg border border-line bg-surface px-4 py-2 text-sm">
          <span aria-hidden className="mr-2 text-critical">▲</span>
          Couldn’t load some data ({error}).
        </p>
      )}
      <main className="grid items-start gap-4 lg:grid-cols-[minmax(0,1fr)_26rem]">
        <div className={`min-w-0 space-y-4 ${old}`}>
          <PriceTicker />
          <ChartControls />
          <VWAPChart />
          <VolumeHeatmap />
        </div>
        <div className="min-w-0 space-y-4">
          {DEMO && health /* first, because the recording is about a failure */}
          <div className={old}><AnomalyFeed /></div>
          {!DEMO && health}
        </div>
      </main>
    </div>
  )
}
