import { ALERTS, measured, strength, time } from '../format'
import { anomalyKey, useMarket } from '../store/marketStore'
import type { Severity } from '../types'
import { Card } from './Card'

const SEVERITY: Record<Severity, { icon: string; color: string; label: string }> = {
  HIGH: { icon: '▲', color: 'text-critical', label: 'High' },
  MEDIUM: { icon: '◆', color: 'text-warning', label: 'Medium' },
  LOW: { icon: '●', color: 'text-ink-2', label: 'Low' },
}

export function AnomalyFeed() {
  const anomalies = useMarket((s) => s.anomalies)
  return (
    <Card title="Anomalies" aside="Past hour, newest first" className="flex max-h-[44rem] flex-col">
      {anomalies.length === 0 && (
        <p className="px-4 py-8 text-center text-sm text-ink-2">No anomalies in the past hour.</p>
      )}
      <ol className="min-h-0 overflow-y-auto border-t border-line">
        {anomalies.toReversed().map((a) => {
          const severity = SEVERITY[a.severity]
          return (
            <li key={anomalyKey(a)} className="border-b border-line last:border-0">
              <details>
                <summary className="flex cursor-pointer items-center gap-3 px-4 py-2 text-sm hover:bg-hover">
                  <span className="text-ink-2 tabular-nums">{time(a.time)}</span>
                  <span className="w-12 font-semibold">{a.symbol}</span>
                  <span className="min-w-0 flex-1 truncate">{ALERTS[a.alert_type].name}</span>
                  <span className="tabular-nums">{strength(a)}</span>
                  <span className="flex items-center gap-1.5 sm:w-20">
                    <span aria-hidden className={severity.color}>{severity.icon}</span>
                    <span className="sr-only sm:not-sr-only">{severity.label}</span>
                  </span>
                </summary>
                <div className="px-4 pb-3 text-sm">
                  <p>{a.description}</p>
                  <dl className="mt-2 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
                    <dt className="text-ink-2">Observed</dt>
                    <dd className="tabular-nums">{measured(a.alert_type, a.observed)}</dd>
                    <dt className="text-ink-2">Usual</dt>
                    <dd className="tabular-nums">{measured(a.alert_type, a.baseline)}</dd>
                  </dl>
                </div>
              </details>
            </li>
          )
        })}
      </ol>
    </Card>
  )
}
