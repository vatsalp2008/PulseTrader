import { median } from 'd3-array'
import { scaleLinear } from 'd3-scale'
import { ms } from './store/marketStore'
import type { Anomaly, Metric } from './types'

export const MINUTE = 60_000

export interface Cell {
  symbol: string
  t: number
  volume: number
  /** Volume as a multiple of this symbol's usual minute (its median). */
  ratio: number
  alerts: Anomaly[]
}

/** One cell per 1-minute window. Each symbol is compared only with itself. */
export function heatmapCells(windows: Metric[], anomalies: Anomaly[]): Cell[] {
  const bySymbol = Object.groupBy(windows, (w) => w.symbol)
  const alerts = Map.groupBy(anomalies, (a) => `${a.symbol}|${Math.floor(ms(a) / MINUTE) * MINUTE}`)
  return Object.entries(bySymbol).flatMap(([symbol, rows]) => {
    const usual = median(rows!, (w) => w.volume) || 1
    return rows!.map((w) => ({
      symbol, t: ms(w), volume: w.volume, ratio: w.volume / usual,
      alerts: alerts.get(`${symbol}|${ms(w)}`) ?? [],
    }))
  })
}

export const LOW = 0.5
export const HIGH = 1.5
const position = scaleLinear([LOW, HIGH], [-100, 100]).clamp(true)

/** Low to high through the usual color. Mixed in CSS so it follows light and dark mode. */
export function heatColor(ratio: number): string {
  const p = position(ratio)
  return `color-mix(in oklab, var(${p < 0 ? '--heat-low' : '--heat-high'}) ${Math.round(Math.abs(p))}%, var(--heat-mid))`
}
