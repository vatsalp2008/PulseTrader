import type { ReactNode } from 'react'
import { amount, count, duration, milliseconds, time } from '../format'
import { useKafkaReplay } from '../replay/kafkaReplay'
import { useMarket } from '../store/marketStore'
import type { Pipeline, Rejected, Stage, StageState } from '../types'
import { Card } from './Card'

const STATE: Record<StageState, { icon: string; color: string; label: string }> = {
  running: { icon: '●', color: 'text-good', label: 'Running' },
  starting: { icon: '◆', color: 'text-warning', label: 'Starting' },
  stalled: { icon: '✕', color: 'text-critical', label: 'Stalled' },
  stopped: { icon: '✕', color: 'text-critical', label: 'Stopped' },
  unknown: { icon: '○', color: 'text-ink-2', label: 'Unknown' },
}
/** Further behind than this is worth pointing out. */
const BEHIND_SECONDS = 10

const REASONS: Record<string, string> = {
  UNDECODABLE: 'Couldn’t be decoded',
  MISSING_FIELD: 'Missing field',
  INVALID_PRICE: 'Invalid price',
  INVALID_QUANTITY: 'Invalid quantity',
  INVALID_TIMESTAMP: 'Invalid timestamp',
}

export function PipelineHealth() {
  const title = useKafkaReplay((s) => (s.at === null ? 'Pipeline health' : 'Pipeline health now')) // never replayed
  const health = useMarket((s) => s.health)
  const pipeline = health?.pipeline
  if (!pipeline) {
    return (
      <Card title={title}>
        <p className="px-4 py-8 text-center text-sm text-ink-2">Waiting for the first report…</p>
      </Card>
    )
  }
  const { rejected } = pipeline
  // Delays are measured on arriving data, so they say nothing while none arrives.
  const delay = health.status === 'ok' ? pipeline.delay : null
  const priceDelay = health.status === 'ok' ? pipeline.price_delay : null
  const age = health.data_age_seconds
  return (
    <Card title={title} aside={<Overall stages={pipeline.stages} />}>
      <dl className="grid grid-cols-2 gap-3 border-t border-line px-4 py-3">
        <Stat label="Trades in" value={perSecond(pipeline.ingest_per_second)} />
        <Stat label="Rejected" value={rejected ? count(rejected.past_hour) : '–'} note="in the past hour" />
        <Stat
          label="Live price delay" value={priceDelay ? milliseconds(priceDelay.p50_ms) : '–'}
          note={priceDelay && `95% under ${milliseconds(priceDelay.p95_ms)}, 99% under ${milliseconds(priceDelay.p99_ms)}`}
        />
        <Stat
          label="Per-second results delay" value={delay ? duration(delay.p50) : '–'}
          note={
            delay ? `95% under ${duration(delay.p95)}, 99% under ${duration(delay.p99)}`
            : age !== null && `newest data is ${duration(age)} old`
          }
        />
      </dl>
      <StageTable stages={pipeline.stages} />
      <p className="border-t border-line px-4 py-2 text-xs text-ink-2">
        Waiting counts trades since a stage last saved its progress. Up to about 5 s is normal.
      </p>
      {rejected && rejected.past_hour > 0 && <RejectedDetails rejected={rejected} />}
    </Card>
  )
}

const perSecond = (n: number | null) => (n === null ? '–' : `${count(n)}/s`)

function Overall({ stages }: { stages: Pipeline['stages'] }) {
  const problem = (['stopped', 'stalled', 'unknown', 'starting'] as const).find((s) => stages.some((x) => x.state === s))
  const behind = stages.find((s) => (s.seconds_behind ?? 0) > BEHIND_SECONDS)
  const { icon, color } = STATE[problem ?? (behind ? 'starting' : 'running')]
  const text =
    problem === 'unknown' ? 'Can’t reach Flink'
    : problem ? `${stages.filter((s) => s.state === problem).map((s) => s.name).join(', ')} ${problem}`
    : behind ? `${behind.name} is catching up`
    : 'All running'
  return <span className="flex items-center gap-2"><span aria-hidden className={color}>{icon}</span>{text}</span>
}

function Stat({ label, value, note }: { label: string; value: string; note?: ReactNode }) {
  return (
    <div>
      <dt className="text-sm text-ink-2">{label}</dt>
      <dd className="text-lg font-semibold tabular-nums">{value}</dd>
      {note && <dd className="text-xs text-ink-2">{note}</dd>}
    </div>
  )
}

function StageTable({ stages }: { stages: Stage[] }) {
  const head = 'px-2 py-2 font-normal first:pl-4 last:pr-4'
  const cell = 'px-2 py-2 align-top first:pl-4 last:pr-4'
  return (
    <table className="w-full border-t border-line text-sm">
      <thead className="text-ink-2">
        <tr className="border-b border-line">
          <th scope="col" className={`${head} text-left`}>Stage</th>
          <th scope="col" className={`${head} text-left`}>Status</th>
          <th scope="col" className={`${head} text-right`}>Trades/s</th>
          <th scope="col" className={`${head} text-right`} >Waiting</th>
        </tr>
      </thead>
      <tbody>
        {stages.map((s) => {
          const { icon, color, label } = STATE[s.state]
          const late = (s.seconds_behind ?? 0) > BEHIND_SECONDS
          return (
            <tr key={s.name} className="border-b border-line last:border-0">
              <th scope="row" className={`${cell} text-left font-semibold`}>
                {s.name}
                <span className="block text-xs font-normal text-ink-2">{s.reads}</span>
              </th>
              <td className={cell}>
                <span className="flex items-center gap-1.5"><span aria-hidden className={color}>{icon}</span>{label}</span>
                <span className="block text-xs text-ink-2">{history(s)}</span>
              </td>
              <td className={`${cell} text-right tabular-nums`}>{s.trades_per_second === null ? '–' : count(s.trades_per_second)}</td>
              <td className={`${cell} text-right tabular-nums`}>
                {late && <span aria-hidden className="mr-1 text-warning">▲</span>}
                {s.waiting === null ? '–' : amount(s.waiting)}
                {s.seconds_behind !== null && (
                  <span className="block text-xs text-ink-2">{duration(s.seconds_behind)}</span>
                )}
              </td>
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}

/** When it last saved its progress, and whether it has had to restart. */
function history({ checkpoint_age_seconds: age, restarts }: Stage): string {
  return [
    age !== null && `saved ${duration(age)} ago`,
    !!restarts && `${restarts} restart${restarts === 1 ? '' : 's'}`,
  ].filter(Boolean).join(', ')
}

function RejectedDetails({ rejected }: { rejected: Rejected }) {
  return (
    <details className="border-t border-line text-sm">
      <summary className="cursor-pointer px-4 py-2 hover:bg-hover">Rejected messages</summary>
      <dl className="grid grid-cols-[1fr_auto] gap-x-4 gap-y-1 px-4 pb-3">
        {Object.entries(rejected.by_reason).map(([reason, n]) => (
          <div key={reason} className="contents">
            <dt className="text-ink-2">{REASONS[reason] ?? reason}</dt>
            <dd className="text-right tabular-nums">{count(n)}</dd>
          </div>
        ))}
      </dl>
      <h3 className="px-4 text-ink-2">Latest</h3>
      <ul className="px-4 pb-3">
        {rejected.latest.map((m) => (
          <li key={m.source} className="mt-2">
            <span className="text-ink-2 tabular-nums">{time(m.time)}</span> {m.detail}
            <span className="block text-xs text-ink-2">{m.source}</span>
          </li>
        ))}
      </ul>
    </details>
  )
}
