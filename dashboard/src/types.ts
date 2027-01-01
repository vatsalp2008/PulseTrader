/** Shapes returned by the API (see api/models.py). Times are ISO 8601 strings. */
export type Range = '1m' | '5m' | '1h'
export type AlertType = 'PRICE_SPIKE' | 'VOLUME_SURGE' | 'TRADE_VELOCITY'
export type Severity = 'LOW' | 'MEDIUM' | 'HIGH'

export interface Metric {
  time: string
  symbol: string
  window_size: '1s' | '5s'
  vwap: number
  trade_count: number
  volume: number
  buy_ratio: number
  avg_price: number
}

export interface Anomaly {
  time: string
  symbol: string
  alert_type: AlertType
  severity: Severity
  /** Sigmas from the baseline; for TRADE_VELOCITY, the multiple of the usual rate. */
  z_score: number
  observed: number
  baseline: number
  description: string
}

export interface SymbolSummary {
  symbol: string
  last_price: number
  last_time: string
  reference_price: number
  reference_time: string
}
