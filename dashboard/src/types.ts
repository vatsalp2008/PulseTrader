/** Shapes returned by the API (see api/models.py). Times are ISO 8601 strings. */
export type Range = '1m' | '5m' | '1h'
export type AlertType = 'PRICE_SPIKE' | 'VOLUME_SURGE' | 'TRADE_VELOCITY'
export type Severity = 'LOW' | 'MEDIUM' | 'HIGH'

export interface Metric {
  time: string
  symbol: string
  window_size: '1s' | '5s' | '1m'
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

/** The newest trade price of every symbol. */
export interface Prices {
  /** When the newest of them entered Kafka, in ms. */
  entered: number
  prices: Record<string, number>
}

export interface SymbolSummary {
  symbol: string
  last_price: number
  last_time: string
  reference_price: number
  reference_time: string
}

export type StageState = 'running' | 'starting' | 'stalled' | 'stopped' | 'unknown'

export interface Stage {
  name: string
  /** The Kafka topic it reads. */
  reads: string
  state: StageState
  trades_per_second: number | null
  /** Trades in Kafka it hasn't confirmed. Up to about 5s' worth is normal. */
  waiting: number | null
  seconds_behind: number | null
  restarts: number | null
  checkpoint_age_seconds: number | null
}

export interface Rejected {
  past_hour: number
  by_reason: Record<string, number>
  /** Newest first. */
  latest: { time: string; reason: string; detail: string; source: string }[]
}

/** A null part couldn't be read. */
export interface Pipeline {
  time: string
  ingest_per_second: number | null
  stages: Stage[]
  rejected: Rejected | null
  /** Seconds from the end of a 1s window until it was sent here. */
  delay: { p50: number; p95: number; p99: number; windows: number } | null
  /** Milliseconds from a trade entering Kafka until its price was sent here. */
  price_delay: { p50_ms: number; p95_ms: number; p99_ms: number; trades: number } | null
}

export interface Health {
  status: 'ok' | 'stale' | 'no_data'
  data_age_seconds: number | null
  pipeline: Pipeline | null
}
