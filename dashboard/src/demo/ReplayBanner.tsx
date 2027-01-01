import { count } from '../format'
import { useReplay } from './recorded'
import type { Recording, StepName } from './replay'

const SOURCE = 'https://github.com/vatsalp2008/PulseTrader'

const STEPS: Record<StepName, { title: string; text: (r: Recording) => string }> = {
  normal: {
    title: 'Normal running',
    text: () => 'Eight simulated stocks, 10,000 trades a second. Alerts appear when a price, trade size or trade rate is unusual.',
  },
  malformed: {
    title: 'Bad messages',
    text: () => 'Six malformed trades were just sent. They are set aside with a reason (see “Rejected”), and good trades keep flowing.',
  },
  killed: {
    title: 'Worker killed',
    text: () => 'The Flink worker running all three jobs was killed. Results stop, and new trades wait in Kafka.',
  },
  restarted: {
    title: 'Recovering',
    text: () => 'The worker is back. The jobs resume from their last checkpoint, then work through the backlog.',
  },
  caught_up: {
    title: 'Caught up',
    text: ({ check }) =>
      `The gap is filled in. A check of all ${count(check.trades)} trades sent during the failure found none lost and none counted twice.`,
  },
}

const clock = (seconds: number) => `${Math.floor(seconds / 60)}:${String(Math.floor(seconds % 60)).padStart(2, '0')}`
const day = (t: string) => new Date(t).toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' })

export function ReplayBanner() {
  const recording = useReplay((s) => s.recording)
  const seconds = useReplay((s) => s.seconds)
  const jump = useReplay((s) => s.jump)
  if (!recording) return null
  // Steps are shown to the second, so compare them that way too.
  const current = recording.steps.findLast((s) => Math.floor(s.at / 1000) <= seconds) ?? recording.steps[0]!
  return (
    <section aria-label="About this demo" className="rounded-lg border border-line bg-surface text-sm">
      <p className="px-4 pt-3 pb-2">
        <b>This is a recording, not live data.</b>{' '}
        <span className="text-ink-2">
          It was made on {day(recording.started)} from the real pipeline running on a laptop, and repeats
          every {clock(recording.length / 1000)}. The market itself is simulated.{' '}
          <a href={SOURCE} className="text-ink underline underline-offset-2">Code and design notes</a>
        </span>
      </p>
      <ol className="flex flex-wrap gap-1 px-3">
        {recording.steps.map((s) => (
          <li key={s.step}>
            <button
              type="button" aria-current={s === current ? 'step' : undefined} onClick={() => jump(s.at)}
              className={`cursor-pointer rounded px-2 py-1 ${s === current ? 'bg-hover font-semibold' : 'text-ink-2 hover:text-ink'}`}
            >
              <span className="mr-1.5 font-normal text-ink-2 tabular-nums">{clock(s.at / 1000)}</span>
              {STEPS[s.step].title}
            </button>
          </li>
        ))}
      </ol>
      <p className="flex gap-4 px-4 pt-1 pb-3">
        <span aria-live="polite" className="flex-1">{STEPS[current.step].text(recording)}</span>
        <span className="text-ink-2 tabular-nums">{clock(seconds)} / {clock(recording.length / 1000)}</span>
      </p>
    </section>
  )
}
