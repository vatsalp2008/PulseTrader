import type { FeedHandlers, MarketSource } from './MarketSource'

/** A source that can be swapped for another while the dashboard is using it. */
export function switchable(first: MarketSource): { source: MarketSource; switchTo(next: MarketSource): void } {
  let current = first
  let handlers: FeedHandlers | undefined
  let stop = () => {}

  return {
    source: {
      symbols: () => current.symbols(),
      metrics: (range, symbol) => current.metrics(range, symbol),
      volume: () => current.volume(),
      anomalies: () => current.anomalies(),
      health: () => current.health(),
      subscribe(h) {
        handlers = h
        stop = current.subscribe(h)
        return () => {
          handlers = undefined
          stop()
        }
      },
    },
    switchTo(next) {
      current = next
      if (!handlers) return
      stop()
      handlers.onRewind(0)
      stop = next.subscribe(handlers)
    },
  }
}
