import type { AlertType, Anomaly } from './types'

const money = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' })
const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 })
const whole = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 })
const clock = new Intl.DateTimeFormat('en-US', { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false })
const clockShort = new Intl.DateTimeFormat('en-US', { hour: '2-digit', minute: '2-digit', hour12: false })

export const price = (n: number) => money.format(n)
export const amount = (n: number) => compact.format(n)
export const count = (n: number) => whole.format(n)
export const time = (t: number | string) => clock.format(new Date(t))
export const timeShort = (t: number) => clockShort.format(t)
export const percent = (n: number) => {
  const digits = Math.abs(n * 100).toFixed(2)
  const sign = digits === '0.00' ? '' : n > 0 ? '+' : '\u2212'
  return `${sign}${digits}%`
}

export const ALERTS: Record<AlertType, { name: string; letter: string }> = {
  PRICE_SPIKE: { name: 'Price spike', letter: 'P' },
  VOLUME_SURGE: { name: 'Volume surge', letter: 'V' },
  TRADE_VELOCITY: { name: 'Trade velocity', letter: 'T' },
}

/** A short duration: 0.4 s, 12 s, 3 min. */
export const duration = (seconds: number) =>
  seconds < 9.95 ? `${seconds.toFixed(1)} s`
  : seconds < 90 ? `${Math.round(seconds)} s`
  : `${Math.round(seconds / 60)} min`

/** The same for very short ones: 18 ms, 1.2 s. */
export const milliseconds = (ms: number) => (ms < 1000 ? `${ms} ms` : duration(ms / 1000))

/** How unusual it was: sigmas, or for velocity a multiple of the usual rate. */
export const strength = (a: Anomaly) =>
  a.alert_type === 'TRADE_VELOCITY' ? `${a.z_score.toFixed(1)}\u00d7` : `${a.z_score.toFixed(1)}\u03c3`

/** An observed or baseline value in the units of its alert type. */
export const measured = (type: AlertType, n: number) =>
  type === 'PRICE_SPIKE' ? price(n)
  : type === 'VOLUME_SURGE' ? `${count(n)} shares/trade`
  : `${count(n)} trades/s`
