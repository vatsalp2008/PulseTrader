import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { reconnectingSocket } from './reconnectingSocket'

class FakeSocket {
  static all: FakeSocket[] = []
  onopen?: () => void
  onmessage?: (event: { data: string }) => void
  onclose?: () => void
  constructor(readonly url: string) {
    FakeSocket.all.push(this)
  }
  close() {
    this.onclose?.()
  }
}

beforeEach(() => {
  FakeSocket.all = []
  vi.useFakeTimers()
  vi.stubGlobal('WebSocket', FakeSocket)
})
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

test('retries with growing delays, and resets once connected', () => {
  const onOpen = vi.fn()
  reconnectingSocket('ws://x', vi.fn(), onOpen)
  FakeSocket.all[0]!.close()
  vi.advanceTimersByTime(499)
  expect(FakeSocket.all).toHaveLength(1)
  vi.advanceTimersByTime(1)
  expect(FakeSocket.all).toHaveLength(2)
  FakeSocket.all[1]!.close()
  vi.advanceTimersByTime(999)
  expect(FakeSocket.all).toHaveLength(2)
  vi.advanceTimersByTime(1)
  FakeSocket.all[2]!.onopen!()
  expect(onOpen).toHaveBeenLastCalledWith(true)
  FakeSocket.all[2]!.close()
  vi.advanceTimersByTime(500)
  expect(FakeSocket.all).toHaveLength(4)
})

test('stopping closes the socket and never reconnects', () => {
  const onOpen = vi.fn()
  const stop = reconnectingSocket('ws://x', vi.fn(), onOpen)
  stop()
  vi.advanceTimersByTime(60_000)
  expect(FakeSocket.all).toHaveLength(1)
  expect(onOpen).not.toHaveBeenCalled()
})
