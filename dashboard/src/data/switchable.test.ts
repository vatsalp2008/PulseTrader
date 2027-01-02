import { expect, test, vi } from 'vitest'
import type { FeedHandlers, MarketSource } from './MarketSource'
import { switchable } from './switchable'

const fake = (symbol: string) => {
  const stop = vi.fn()
  const source = {
    symbols: async () => [symbol],
    subscribe: vi.fn((_handlers: FeedHandlers) => stop),
  } as unknown as MarketSource & { subscribe: ReturnType<typeof vi.fn> }
  return { source, stop }
}

test('switching stops the old source, clears its data and starts the new one', async () => {
  const [a, b] = [fake('A'), fake('B')]
  const { source, switchTo } = switchable(a.source)
  const handlers = { onRewind: vi.fn() } as unknown as FeedHandlers
  const stop = source.subscribe(handlers)
  switchTo(b.source)
  expect(a.stop).toHaveBeenCalledOnce()
  expect(handlers.onRewind).toHaveBeenCalledOnce()
  expect(b.source.subscribe).toHaveBeenCalledWith(handlers)
  expect(await source.symbols()).toEqual(['B'])
  stop()
  expect(b.stop).toHaveBeenCalledOnce()
})

test('switching before anyone listens only changes who is asked', async () => {
  const [a, b] = [fake('A'), fake('B')]
  const { source, switchTo } = switchable(a.source)
  switchTo(b.source)
  expect(b.source.subscribe).not.toHaveBeenCalled()
  expect(await source.symbols()).toEqual(['B'])
})
