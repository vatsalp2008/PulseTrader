import type { Anomaly, Metric, Range, SymbolSummary } from '../types'

export interface FeedHandlers {
  onMetrics(rows: Metric[]): void
  onAnomalies(rows: Anomaly[]): void
  onConnected(connected: boolean): void
}

/**
 * Where the dashboard's data comes from. The panels and store only know this
 * interface, so a recorded session can later stand in for the live API.
 */
export interface MarketSource {
  symbols(): Promise<SymbolSummary[]>
  metrics(range: Range, symbol?: string): Promise<Metric[]>
  anomalies(): Promise<Anomaly[]>
  /** Starts live updates. Returns a function that stops them. */
  subscribe(handlers: FeedHandlers): () => void
}
