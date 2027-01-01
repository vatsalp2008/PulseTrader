import { range } from 'd3-array'
import { scaleBand } from 'd3-scale'
import { type KeyboardEvent, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { ALERTS, amount, count, strength, timeShort } from '../format'
import { type Cell, heatColor, heatmapCells, MINUTE } from '../heatmap'
import { HEATMAP_MS, ms, useMarket } from '../store/marketStore'
import { timeTicks } from '../ticks'
import { Card } from './Card'

const ROW = 26
const LEFT = 56
const AXIS = 24
const GAP = 2

const surged = (cell: Cell) => cell.alerts.some((a) => a.alert_type === 'VOLUME_SURGE')
const times = (n: number) => `${n.toFixed(2)}×`

export function VolumeHeatmap() {
  const volume = useMarket((s) => s.volume)
  const anomalies = useMarket((s) => s.anomalies)
  const [showTable, setShowTable] = useState(false)
  const cells = useMemo(() => heatmapCells(volume, anomalies), [volume, anomalies])
  const symbols = [...new Set(cells.map((c) => c.symbol))].sort()
  const end = volume.length ? ms(volume.at(-1)!) : 0
  const minutes = range(end - HEATMAP_MS + MINUTE, end + MINUTE, MINUTE)

  return (
    <Card title="Volume" aside="Each minute compared with that symbol’s usual minute. Past 30 minutes.">
      {cells.length > 0 ? (
        <Grid cells={cells} symbols={symbols} minutes={minutes} />
      ) : (
        <p className="px-4 py-8 text-center text-sm text-ink-2">The first full minute will appear here.</p>
      )}
      <footer className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2 px-4 py-3 text-sm text-ink-2">
        <div className="flex flex-wrap items-center gap-x-5 gap-y-2">
          <span className="flex items-center gap-2">
            Half
            <span
              aria-hidden className="h-3 w-28 rounded-sm"
              style={{ background: 'linear-gradient(in oklab to right, var(--heat-low), var(--heat-mid), var(--heat-high))' }}
            />
            1.5× or more
          </span>
          <span className="flex items-center gap-2">
            <span aria-hidden className="size-3.5 rounded-sm border-2 border-critical bg-[var(--heat-mid)]" />
            Volume surge alert
          </span>
        </div>
        <button
          type="button" aria-expanded={showTable} onClick={() => setShowTable(!showTable)}
          className="cursor-pointer underline underline-offset-2 hover:text-ink"
        >
          {showTable ? 'Hide table' : 'Show as table'}
        </button>
      </footer>
      {showTable && <VolumeTable cells={cells} symbols={symbols} minutes={minutes} />}
    </Card>
  )
}

interface GridProps { cells: Cell[]; symbols: string[]; minutes: number[] }

function Grid({ cells, symbols, minutes }: GridProps) {
  const box = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(0)
  // By position, not by cell, so the tooltip follows when a new minute shifts the grid.
  const [active, setActive] = useState<{ row: number; column: number } | null>(null)
  useLayoutEffect(() => {
    const observer = new ResizeObserver(([entry]) => setWidth(entry!.contentRect.width))
    observer.observe(box.current!)
    return () => observer.disconnect()
  }, [])

  const x = scaleBand(minutes, [LEFT, Math.max(width, LEFT + 1)])
  const y = scaleBand(symbols, [0, symbols.length * ROW])
  const size = { width: Math.max(1, x.bandwidth() - GAP), height: y.bandwidth() - GAP }
  const shown = active && cells.find((c) => c.symbol === symbols[active.row] && c.t === minutes[active.column])

  const onKeyDown = (event: KeyboardEvent) => {
    const step = { ArrowLeft: [0, -1], ArrowRight: [0, 1], ArrowUp: [-1, 0], ArrowDown: [1, 0] }[event.key]
    if (event.key === 'Escape') setActive(null)
    if (!step) return
    event.preventDefault()
    const from = active ?? { row: 0, column: minutes.length - 1 }
    const clamp = (n: number, length: number) => Math.min(length - 1, Math.max(0, n))
    setActive(active
      ? { row: clamp(from.row + step[0]!, symbols.length), column: clamp(from.column + step[1]!, minutes.length) }
      : from)
  }

  return (
    <div className="px-4">
      <div ref={box} className="relative" onPointerLeave={() => setActive(null)}>
        <svg
          role="img" aria-label="Volume by symbol and minute. Use the arrow keys to read values, or the table below."
          tabIndex={0} onKeyDown={onKeyDown} onBlur={() => setActive(null)}
          width="100%" height={symbols.length * ROW + AXIS} className="block rounded-sm"
        >
          {symbols.map((s) => (
            <text key={s} x={0} y={y(s)! + ROW / 2} dominantBaseline="central" fontSize={12} fontWeight={600} fill="var(--ink)">{s}</text>
          ))}
          {cells.filter((c) => x(c.t) !== undefined).map((c) => {
            const inset = surged(c) ? 1 : 0
            const at = { row: symbols.indexOf(c.symbol), column: minutes.indexOf(c.t) }
            return (
              <rect
                key={`${c.symbol}${c.t}`} x={x(c.t)! + inset} y={y(c.symbol)! + inset} rx={2}
                width={Math.max(1, size.width - 2 * inset)} height={size.height - 2 * inset}
                fill={heatColor(c.ratio)} stroke={surged(c) ? 'var(--critical)' : 'none'} strokeWidth={2}
                onPointerEnter={() => setActive(at)} onPointerDown={() => setActive(at)}
              />
            )
          })}
          {shown && (
            <rect
              x={x(shown.t)! - 1} y={y(shown.symbol)! - 1} width={size.width + 2} height={size.height + 2} rx={3}
              fill="none" stroke="var(--ink)" strokeWidth={2} pointerEvents="none"
            />
          )}
          {timeTicks(minutes[0]!, minutes.at(-1)!, 5 * MINUTE).map((t) => (
            <text key={t} x={x(t)! + size.width / 2} y={symbols.length * ROW + 16} textAnchor="middle" fontSize={12} fill="var(--ink-2)">
              {timeShort(t)}
            </text>
          ))}
        </svg>
        {shown && <CellTooltip cell={shown} x={x(shown.t)! + size.width / 2} y={y(shown.symbol)!} width={width} />}
      </div>
    </div>
  )
}

const TOOLTIP_WIDTH = 190

function CellTooltip({ cell, x, y, width }: { cell: Cell; x: number; y: number; width: number }) {
  const left = Math.min(Math.max(0, x - TOOLTIP_WIDTH / 2), Math.max(0, width - TOOLTIP_WIDTH))
  return (
    <div
      role="status" style={{ left, top: y - 8, width: TOOLTIP_WIDTH }}
      className="pointer-events-none absolute z-10 -translate-y-full rounded-md border border-line bg-surface px-3 py-2 text-sm shadow-lg"
    >
      <p className="text-ink-2">{cell.symbol}, {timeShort(cell.t)}</p>
      <p><b>{amount(cell.volume)}</b> <span className="text-ink-2">shares</span></p>
      <p><b>{times(cell.ratio)}</b> <span className="text-ink-2">its usual minute</span></p>
      {cell.alerts.map((a) => (
        <p key={a.time + a.alert_type} className="flex items-center gap-2">
          <span aria-hidden className="text-critical">▲</span>
          <b>{strength(a)}</b> <span className="text-ink-2">{ALERTS[a.alert_type].name.toLowerCase()}</span>
        </p>
      ))}
    </div>
  )
}

function VolumeTable({ cells, symbols, minutes }: GridProps) {
  const byKey = new Map(cells.map((c) => [`${c.symbol}|${c.t}`, c]))
  return (
    <div className="max-h-64 overflow-auto border-t border-line">
      <table className="w-full text-sm whitespace-nowrap">
        <thead className="sticky top-0 bg-surface text-ink-2">
          <tr>
            <th scope="col" className="px-4 py-2 text-left font-normal">Minute</th>
            {symbols.map((s) => <th key={s} scope="col" className="px-3 py-2 text-right font-normal">{s}</th>)}
          </tr>
        </thead>
        <tbody>
          {minutes.toReversed().map((t) => (
            <tr key={t}>
              <td className="px-4 py-1 tabular-nums">{timeShort(t)}</td>
              {symbols.map((s) => {
                const cell = byKey.get(`${s}|${t}`)
                return (
                  <td key={s} className="px-3 py-1 text-right tabular-nums" title={cell && `${times(cell.ratio)} its usual minute`}>
                    {cell ? count(cell.volume) : '–'}
                    {cell && surged(cell) && <span className="text-critical"> ▲<span className="sr-only"> volume surge</span></span>}
                  </td>
                )
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
