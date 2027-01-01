import type { Anomaly, Health, Metric, Range, SymbolSummary } from '../types'

export interface FeedHandlers {
  onMetrics(rows: Metric[]): void
  onAnomalies(rows: Anomaly[]): void
  onHealth(health: Health): void
  onConnected(connected: boolean): void
}

/**
 * Where the dashboard's data comes from. The panels and store only know this
 * interface, so a recorded session can later stand in for the live API.
 */
export interface MarketSource {
  symbols(): Promise<SymbolSummary[]>
  metrics(range: Range, symbol?: string): Promise<Metric[]>
  /** 1-minute windows for every symbol. */
  volume(): Promise<Metric[]>
  anomalies(): Promise<Anomaly[]>
  health(): Promise<Health>
  /** Starts live updates. Returns a function that stops them. */
  subscribe(handlers: FeedHandlers): () => void
}
