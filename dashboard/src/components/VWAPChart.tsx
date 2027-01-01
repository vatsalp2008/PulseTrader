import { useMemo, useState } from 'react'
import {
  CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, usePlotArea, XAxis, YAxis,
} from 'recharts'
import { ALERTS, amount, count, price, strength, time, timeShort } from '../format'
import { ms, RANGE_MS, useMarket, windowSize } from '../store/marketStore'
import { niceTicks, timeTicks } from '../ticks'
import type { Anomaly, Metric, Range } from '../types'
import { Card } from './Card'

const RANGES: { value: Range; label: string }[] = [
  { value: '1m', label: '1 min' },
  { value: '5m', label: '5 min' },
  { value: '1h', label: '1 hour' },
]
const TIME_STEP_MS: Record<Range, number> = { '1m': 10_000, '5m': 60_000, '1h': 600_000 }
const TICK = { fill: 'var(--ink-2)', fontSize: 12 }

type Point = Metric & { t: number; alerts: Anomaly[] }

export function ChartControls() {
  const symbols = useMarket((s) => s.summaries)
  const symbol = useMarket((s) => s.symbol)
  const range = useMarket((s) => s.range)
  const select = useMarket((s) => s.select)
  return (
    <div className="flex flex-wrap items-center gap-3 text-sm">
      <div role="group" aria-label="Time range" className="flex rounded-md border border-line bg-surface p-0.5">
        {RANGES.map(({ value, label }) => (
          <button
            key={value}
            type="button"
            aria-pressed={range === value}
            onClick={() => select({ range: value })}
            className={`cursor-pointer rounded px-3 py-1 ${range === value ? 'bg-hover font-semibold' : 'text-ink-2 hover:text-ink'}`}
          >
            {label}
          </button>
        ))}
      </div>
      <label className="flex items-center gap-2">
        <span className="text-ink-2">Symbol</span>
        <select
          value={symbol ?? ''}
          onChange={(e) => select({ symbol: e.target.value })}
          className="rounded-md border border-line bg-surface px-2 py-1.5"
        >
          {Object.keys(symbols).map((s) => <option key={s}>{s}</option>)}
        </select>
      </label>
    </div>
  )
}

export function VWAPChart() {
  const series = useMarket((s) => s.series)
  const loading = useMarket((s) => s.seriesLoading)
  const symbol = useMarket((s) => s.symbol)
  const range = useMarket((s) => s.range)
  const anomalies = useMarket((s) => s.anomalies)
  const [showTable, setShowTable] = useState(false)

  const end = series.length ? ms(series.at(-1)!) : 0
  const start = end - RANGE_MS[range]
  const size = windowSize(range) === '5s' ? 5_000 : 1_000

  const { points, alerts, prices } = useMemo(() => {
    const alerts = anomalies.filter((a) => a.symbol === symbol && ms(a) > start && ms(a) <= end)
    const points: Point[] = series.map((m) => {
      const t = ms(m)
      return { ...m, t, alerts: alerts.filter((a) => ms(a) >= t && ms(a) < t + size) }
    })
    return { points, alerts, prices: priceTicks(points.map((p) => p.vwap)) }
  }, [series, anomalies, symbol, start, end, size])

  const current = series.at(-1)
  return (
    <Card
      title={symbol ? `${symbol} VWAP` : 'VWAP'}
      aside={current && <>Latest <span className="font-semibold text-ink">{price(current.vwap)}</span></>}
    >
      <div className={`h-80 px-2 transition-opacity ${loading ? 'opacity-50' : ''}`}>
        {points.length > 0 ? (
          <ResponsiveContainer>
            <LineChart data={points} margin={{ top: 20, right: 16, bottom: 4, left: 4 }}>
              <CartesianGrid vertical={false} stroke="var(--grid)" />
              <XAxis
                dataKey="t" type="number" domain={[start, end]} scale="time" minTickGap={24}
                ticks={timeTicks(start, end, TIME_STEP_MS[range])}
                tickFormatter={range === '1h' ? timeShort : time}
                tick={TICK} tickLine={false} axisLine={{ stroke: 'var(--axis)' }}
              />
              <YAxis
                domain={[prices.at(0)!, prices.at(-1)!]} ticks={prices} interval={0} width={72} tickFormatter={price}
                tick={TICK} tickLine={false} axisLine={false}
              />
              {alerts.map((a) => (
                <ReferenceLine
                  key={`${a.time}${a.alert_type}`} x={ms(a)} stroke="var(--critical)" strokeWidth={1.5} strokeOpacity={0.55}
                  label={{ value: ALERTS[a.alert_type].letter, position: 'top', fill: 'var(--ink)', fontSize: 11, fontWeight: 600 }}
                />
              ))}
              <Tooltip
                isAnimationActive={false} cursor={false}
                content={({ active, payload }) =>
                  active && payload?.[0] ? <PointTooltip point={payload[0].payload as Point} /> : null}
              />
              <Line
                dataKey="vwap" type="linear" stroke="var(--series-1)" strokeWidth={2} strokeLinecap="round"
                strokeLinejoin="round" dot={false} isAnimationActive={false}
                activeDot={({ cx, cy }: { cx?: number; cy?: number }) => <ActivePoint x={cx} y={cy} />}
              />
            </LineChart>
          </ResponsiveContainer>
        ) : (
          <p className="grid h-full place-items-center text-sm text-ink-2">
            {loading ? 'Loading…' : 'No data in this range yet.'}
          </p>
        )}
      </div>
      <footer className="flex flex-wrap items-center justify-between gap-2 px-4 py-3 text-sm text-ink-2">
        <p className="flex flex-wrap items-center gap-x-3">
          <span className="flex items-center gap-2">
            <span aria-hidden className="inline-block h-3.5 w-0.5 bg-critical" />
            Anomaly:
          </span>
          {Object.values(ALERTS).map((a) => (
            <span key={a.letter}><b className="text-ink">{a.letter}</b> {a.name.toLowerCase()}</span>
          ))}
        </p>
        <button
          type="button" aria-expanded={showTable} onClick={() => setShowTable(!showTable)}
          className="cursor-pointer underline underline-offset-2 hover:text-ink"
        >
          {showTable ? 'Hide table' : 'Show as table'}
        </button>
      </footer>
      {showTable && <PointTable points={points} />}
    </Card>
  )
}

/** At least 0.05% tall, so tiny moves don't fill the whole height. */
function priceTicks(values: number[]): number[] {
  if (!values.length) return []
  const low = Math.min(...values)
  const high = Math.max(...values)
  const pad = Math.max(0, high * 0.0005 - (high - low)) / 2
  return niceTicks(low - pad, high + pad)
}

/**
 * Crosshair and dot for the point in the tooltip. Drawn together because
 * Recharts leaves its own crosshair behind when live data shifts the line.
 */
function ActivePoint({ x, y }: { x?: number; y?: number }) {
  const plot = usePlotArea()
  if (x === undefined || y === undefined || !plot) return null
  return (
    <g className="active-point" pointerEvents="none">
      <line x1={x} x2={x} y1={plot.y} y2={plot.y + plot.height} stroke="var(--axis)" />
      <circle cx={x} cy={y} r={5} fill="var(--series-1)" stroke="var(--surface)" strokeWidth={2} />
    </g>
  )
}

function PointTooltip({ point }: { point: Point }) {
  return (
    <div className="rounded-md border border-line bg-surface px-3 py-2 text-sm shadow-lg">
      <p className="text-ink-2">{time(point.t)}</p>
      <p className="flex items-center gap-2">
        <span aria-hidden className="inline-block h-0.5 w-3 bg-series-1" />
        <b>{price(point.vwap)}</b> <span className="text-ink-2">VWAP</span>
      </p>
      <p><b>{count(point.trade_count)}</b> <span className="text-ink-2">trades</span></p>
      <p><b>{amount(point.volume)}</b> <span className="text-ink-2">shares</span></p>
      {point.alerts.map((a) => (
        <p key={a.alert_type} className="flex items-center gap-2">
          <span aria-hidden className="text-critical">▲</span>
          <b>{strength(a)}</b> <span className="text-ink-2">{ALERTS[a.alert_type].name.toLowerCase()}</span>
        </p>
      ))}
    </div>
  )
}

function PointTable({ points }: { points: Point[] }) {
  const cell = 'px-4 py-1 text-right tabular-nums'
  return (
    <div className="max-h-64 overflow-auto border-t border-line">
      <table className="w-full text-sm">
        <thead className="sticky top-0 bg-surface text-ink-2">
          <tr>
            <th scope="col" className="px-4 py-2 text-left font-normal">Time</th>
            <th scope="col" className="px-4 py-2 text-right font-normal">VWAP</th>
            <th scope="col" className="px-4 py-2 text-right font-normal">Trades</th>
            <th scope="col" className="px-4 py-2 text-right font-normal">Shares</th>
            <th scope="col" className="px-4 py-2 text-left font-normal">Anomaly</th>
          </tr>
        </thead>
        <tbody>
          {points.toReversed().map((p) => (
            <tr key={p.t}>
              <td className="px-4 py-1 tabular-nums">{time(p.t)}</td>
              <td className={cell}>{price(p.vwap)}</td>
              <td className={cell}>{count(p.trade_count)}</td>
              <td className={cell}>{count(p.volume)}</td>
              <td className="px-4 py-1">{p.alerts.map((a) => ALERTS[a.alert_type].name).join(', ')}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
