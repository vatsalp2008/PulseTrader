import { ALERTS, amount, percent, price } from '../format'
import { DEMO } from '../demo/replay'
import { currentPrice, ms, useMarket } from '../store/marketStore'
import { Card } from './Card'

/** How long after an alert a symbol is still marked as anomalous. */
const ACTIVE_MS = 15_000

const NUMBER = 'px-4 py-2 text-right tabular-nums'

/** Its own component, so that a new price doesn't redraw the whole table. */
function PriceCells({ symbol, reference }: { symbol: string; reference: number }) {
  const now = useMarket((s) => currentPrice(s, symbol)) ?? reference
  const change = now / reference - 1
  return (
    <>
      <td className={NUMBER}>{price(now)}</td>
      <td className={`${NUMBER} ${change >= 0 ? 'text-up' : 'text-down'}`}>
        <span aria-hidden className="mr-1 text-xs">{change >= 0 ? '▲' : '▼'}</span>
        {percent(change)}
      </td>
    </>
  )
}

export function PriceTicker() {
  const summaries = useMarket((s) => s.summaries)
  const recent = useMarket((s) => s.recent)
  const anomalies = useMarket((s) => s.anomalies)
  const selected = useMarket((s) => s.symbol)
  const select = useMarket((s) => s.select)

  const rows = Object.values(summaries).map((summary) => {
    const windows = recent[summary.symbol] ?? []
    const last = windows.at(-1)
    const volume = windows.reduce((sum, w) => sum + w.volume, 0)
    const now = last ? ms(last) : Date.parse(summary.last_time)
    return {
      symbol: summary.symbol,
      reference: summary.reference_price,
      vwap: volume ? windows.reduce((sum, w) => sum + w.vwap * w.volume, 0) / volume : null,
      volume,
      alert: anomalies.findLast((a) => a.symbol === summary.symbol && now - ms(a) < ACTIVE_MS),
    }
  })

  return (
    <Card title="Prices" aside="Change is over the past hour. VWAP and volume cover 1 minute.">
      <div className="overflow-x-auto">
        <table className="w-full text-sm whitespace-nowrap">
          <thead className="text-ink-2">
            <tr className="border-b border-line">
              <th scope="col" className="px-4 py-2 text-left font-normal">Symbol</th>
              <th scope="col" className="px-4 py-2 text-right font-normal">Price</th>
              <th scope="col" className="px-4 py-2 text-right font-normal">Change</th>
              <th scope="col" className="px-4 py-2 text-right font-normal">VWAP</th>
              <th scope="col" className="px-4 py-2 text-right font-normal">Volume</th>
              <th scope="col" className="w-44 px-4 py-2 text-left font-normal">Status</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr
                key={r.symbol}
                onClick={() => select({ symbol: r.symbol })}
                className={`cursor-pointer border-b border-line last:border-0 hover:bg-hover ${r.symbol === selected ? 'bg-hover' : ''}`}
              >
                <th scope="row" className="px-4 py-2 text-left">
                  <button type="button" aria-pressed={r.symbol === selected} className="cursor-pointer font-semibold">
                    {r.symbol}
                  </button>
                </th>
                <PriceCells symbol={r.symbol} reference={r.reference} />
                <td className={NUMBER}>{r.vwap === null ? '–' : price(r.vwap)}</td>
                <td className={NUMBER}>{amount(r.volume)}</td>
                <td className="px-4 py-2">
                  {r.alert ? (
                    <span className="flex items-center gap-2">
                      <span aria-hidden className="text-warning">▲</span>
                      {ALERTS[r.alert.alert_type].name}
                    </span>
                  ) : (
                    <span className="text-ink-2">Normal</span>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {rows.length === 0 && (
        <p className="px-4 py-8 text-center text-sm text-ink-2">
          {DEMO ? 'Loading…' : (
            <>No trades yet. Start the simulator and the Flink jobs with <code>make simulate</code> and <code>make jobs</code>.</>
          )}
        </p>
      )}
    </Card>
  )
}
