import { type FormEvent, useEffect, useMemo, useState } from 'react'
import { Choice } from '../components/Choice'
import { time, timeShort } from '../format'
import { ms, useMarket } from '../store/marketStore'
import {
  backToLive, type ReplayRange, replayRange, setReplaySpeed, type Speed, startReplay, useKafkaReplay,
} from './kafkaReplay'
import { startChoices, suggestedStart } from './starts'

const SPEEDS: { value: Speed; label: string }[] = [
  { value: 1, label: '1×' },
  { value: 2, label: '2×' },
  { value: 5, label: '5×' },
]
const BUTTON = 'cursor-pointer rounded-md border border-line bg-surface px-3 py-1.5 hover:bg-hover'

/** Opens the form, or shows the replay in progress. */
export function ReplayPanel({ open, onClose }: { open: boolean; onClose: () => void }) {
  const replaying = useKafkaReplay((s) => s.at !== null)
  return replaying ? <ReplayProgress /> : open ? <ReplayForm onClose={onClose} /> : null
}

function ReplayForm({ onClose }: { onClose: () => void }) {
  const anomalies = useMarket((s) => s.anomalies)
  const [range, setRange] = useState<ReplayRange>()
  const [error, setError] = useState<string>()
  const [picked, setPicked] = useState<number>()
  const [speed, setSpeed] = useState<Speed>(1)
  useEffect(() => {
    let closed = false
    replayRange().then(
      (r) => { if (!closed) setRange(r) },
      (e: Error) => { if (!closed) setError(e.message) },
    )
    return () => { closed = true }
  }, [])

  const choices = useMemo(
    () => (range ? startChoices(Date.parse(range.earliest), Date.parse(range.latest), anomalies.map(ms)) : []),
    [range, anomalies],
  )
  const start = picked ?? suggestedStart(choices)

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (start === undefined) return
    onClose()
    startReplay(start, speed)
  }
  return (
    <form onSubmit={submit} aria-label="Replay" className="rounded-lg border border-line bg-surface px-4 py-3 text-sm">
      <p>
        <b>Watch the market again.</b>{' '}
        <span className="text-ink-2">
          Kafka still holds the latest trades. A replay reads them again and works out every price, chart and alert afresh.
        </span>
      </p>
      <div className="mt-3 flex flex-wrap items-center gap-3">
        {error ? (
          <p role="alert"><span aria-hidden className="mr-2 text-critical">▲</span>Couldn’t ask what can be replayed ({error}).</p>
        ) : range === undefined ? (
          <p className="text-ink-2">Checking what Kafka holds…</p>
        ) : start === undefined ? (
          <p className="text-ink-2">Kafka doesn’t hold a complete minute of trades yet.</p>
        ) : (
          <>
            <label className="flex items-center gap-2">
              <span className="text-ink-2">Start at</span>
              <select
                autoFocus value={start} onChange={(e) => setPicked(Number(e.target.value))}
                className="rounded-md border border-line bg-surface px-2 py-1.5"
              >
                {choices.map((c) => (
                  <option key={c.start} value={c.start}>
                    {timeShort(c.start)}{c.alerts > 0 && ` (${c.alerts} ${c.alerts === 1 ? 'alert' : 'alerts'})`}
                  </option>
                ))}
              </select>
            </label>
            <Choice label="Speed" options={SPEEDS} value={speed} onChange={setSpeed} />
            <button type="submit" className={`${BUTTON} font-semibold`}>Start</button>
          </>
        )}
        <button type="button" onClick={onClose} className={BUTTON}>Cancel</button>
      </div>
    </form>
  )
}

function ReplayProgress() {
  const { at, speed, error } = useKafkaReplay()
  return (
    <section
      aria-label="Replay"
      className="sticky top-2 z-10 flex flex-wrap items-center gap-x-4 gap-y-2 rounded-lg border-2 border-series-1 bg-surface px-4 py-2 text-sm"
    >
      <p className="mr-auto">
        <b>Replaying, not live.</b>{' '}
        {error ? (
          <span role="alert"><span aria-hidden className="mr-1 text-critical">▲</span>Stopped at {time(at!)}. {error}</span>
        ) : (
          <span className="text-ink-2">Showing <span className="text-ink tabular-nums">{time(at!)}</span></span>
        )}
      </p>
      {!error && <Choice label="Speed" options={SPEEDS} value={speed} onChange={setReplaySpeed} />}
      <button type="button" onClick={backToLive} className={`${BUTTON} font-semibold`}>Back to live</button>
    </section>
  )
}
