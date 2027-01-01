import { expect, test } from 'vitest'
import { heatColor, heatmapCells } from './heatmap'
import type { Anomaly, Metric } from './types'

const at = (minute: number, second = 0) => new Date(Date.UTC(2026, 0, 1, 0, minute, second)).toISOString()
const minute = (m: number, symbol: string, volume: number): Metric => ({
  time: at(m), symbol, window_size: '1m', vwap: 1, trade_count: 1, volume, buy_ratio: 0.5, avg_price: 1,
})

test('each symbol is compared with its own usual volume', () => {
  const cells = heatmapCells([
    minute(0, 'SPY', 1000), minute(1, 'SPY', 1000), minute(2, 'SPY', 1500),
    minute(0, 'AMZN', 10), minute(1, 'AMZN', 10), minute(2, 'AMZN', 5),
  ], [])
  expect(cells.map((c) => c.ratio)).toEqual([1, 1, 1.5, 1, 1, 0.5])
})

test('an alert marks only its own symbol and minute', () => {
  const surge = { time: at(1, 59), symbol: 'SPY', alert_type: 'VOLUME_SURGE' } as Anomaly
  const cells = heatmapCells([minute(0, 'SPY', 1), minute(1, 'SPY', 1), minute(1, 'QQQ', 1)], [surge])
  expect(cells.map((c) => c.alerts.length)).toEqual([0, 1, 0])
})

test('color runs from low through usual to high and stops at the ends', () => {
  expect(heatColor(1)).toContain(' 0%, var(--heat-mid)')
  expect(heatColor(0.75)).toContain('--heat-low) 50%')
  expect(heatColor(9)).toBe(heatColor(1.5))
})
