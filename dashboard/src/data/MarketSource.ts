import type { Anomaly, Health, Metric, Prices, Range, SymbolSummary } from '../types'

export interface FeedHandlers {
  /** Several times a second, ahead of the metrics that will include these trades. */
  onPrices(prices: Prices): void
  onMetrics(rows: Metric[]): void
  onAnomalies(rows: Anomaly[]): void
  onHealth(health: Health): void
  onConnected(connected: boolean): void
  /**
   * The data now comes from another point in time, so everything received so far
   * is void. At that point, metrics had last arrived `quietMs` ago.
   */
  onRewind(quietMs: number): void
}

/**
 * Where the dashboard's data comes from. The panels and store only know this
 * interface, so a recorded session (src/demo) can stand in for the live API.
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
