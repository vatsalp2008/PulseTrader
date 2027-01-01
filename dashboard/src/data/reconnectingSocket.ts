const FIRST_RETRY_MS = 500
const MAX_RETRY_MS = 8_000

/** A WebSocket that reconnects with backoff until the returned function is called. */
export function reconnectingSocket(
  url: string,
  onMessage: (data: string) => void,
  onOpen: (open: boolean) => void,
): () => void {
  let socket: WebSocket
  let timer: ReturnType<typeof setTimeout> | undefined
  let retryMs = FIRST_RETRY_MS
  let stopped = false

  const connect = () => {
    socket = new WebSocket(url)
    socket.onopen = () => {
      retryMs = FIRST_RETRY_MS
      if (!stopped) onOpen(true)
    }
    socket.onmessage = (event) => {
      if (!stopped) onMessage(event.data as string)
    }
    // A failed connection also fires `close`, so this covers every case.
    socket.onclose = () => {
      if (stopped) return
      onOpen(false)
      timer = setTimeout(connect, retryMs)
      retryMs = Math.min(retryMs * 2, MAX_RETRY_MS)
    }
  }

  connect()
  return () => {
    stopped = true
    clearTimeout(timer)
    socket.close()
  }
}
