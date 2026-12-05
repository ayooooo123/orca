import type { HyperDHTNodeAddress, HyperDHTStream } from 'hyperdht'
import { REMOTE_RUNTIME_MAX_INBOUND_FRAME_BYTES } from '../../../../../shared/remote-runtime/remote-runtime-memory-limits'
import { P2PFramedSocketAdapter } from './p2p-framed-socket-adapter'
import { P2PProtomuxSocketAdapter } from './p2p-protomux-socket-adapter'
import type { P2PSocketAdapter } from './p2p-socket-adapter-contract'

export type DetectedP2PAdapter = {
  adapter: P2PSocketAdapter
  deliverInitialChunk: () => void
}

export type DetectIncomingP2PStreamArgs = {
  conn: HyperDHTStream
  preAuthTimeoutMs: number
  isStopped: () => boolean
  getRelayHints: () => readonly HyperDHTNodeAddress[]
  onDetected: (createAdapter: (callbacks: {
    onMessage: (payload: string | Uint8Array) => void
    onPong: () => void
    onClosed: () => void
  }) => DetectedP2PAdapter) => void
  onSettled: () => void
}

/**
 * Peeks the first byte of a HyperDHT SecretStream to select Protomux ('orca/p2p/v1', 0x00)
 * or legacy 5-byte framing (0x01..0x05) with zero extra round-trips and full error-event safety.
 */
export function detectIncomingP2PStream(args: DetectIncomingP2PStreamArgs): () => void {
  const { conn } = args
  const swallowEarlyError = (): void => {}
  conn.on('error', swallowEarlyError)

  let settled = false
  const preAuthTimer = setTimeout(() => {
    if (!settled) {
      cleanup(false)
      if (!conn.destroyed) {
        conn.destroy()
      }
    }
  }, args.preAuthTimeoutMs)
  preAuthTimer.unref?.()

  const cleanup = (removeErrorSwallow: boolean): void => {
    if (settled) {
      return
    }
    settled = true
    clearTimeout(preAuthTimer)
    conn.off('data', onFirstChunk)
    conn.off('close', onEarlyClose)
    conn.off('end', onEarlyClose)
    if (removeErrorSwallow) {
      conn.off('error', swallowEarlyError)
    }
    args.onSettled()
  }

  const onEarlyClose = (): void => {
    cleanup(true)
  }

  const onFirstChunk = (raw: Uint8Array | Buffer): void => {
    const firstChunk = raw instanceof Uint8Array ? raw : Uint8Array.from(raw)
    if (firstChunk.byteLength === 0) {
      return
    }
    cleanup(false)
    if (args.isStopped()) {
      if (!conn.destroyed) {
        conn.destroy()
      }
      return
    }

    const isProtomux = firstChunk[0] === 0x00
    args.onDetected((callbacks) => {
      const adapterCallbacks = {
        maxInboundBytes: REMOTE_RUNTIME_MAX_INBOUND_FRAME_BYTES,
        ...callbacks
      }
      let adapter: P2PSocketAdapter
      let deliverInitialChunk: () => void

      if (isProtomux) {
        conn.pause()
        conn.unshift(firstChunk)
        adapter = new P2PProtomuxSocketAdapter(conn, {
          ...adapterCallbacks,
          getRelayHints: args.getRelayHints
        })
        deliverInitialChunk = () => {}
      } else {
        const legacy = new P2PFramedSocketAdapter(conn, adapterCallbacks)
        adapter = legacy
        deliverInitialChunk = () => legacy.pushInitialChunk(firstChunk)
      }

      // Keep a transport-level error listener so stream resets never go unhandled.
      adapter.on('error', () => {})
      conn.off('error', swallowEarlyError)
      return { adapter, deliverInitialChunk }
    })
  }

  conn.on('data', onFirstChunk)
  conn.once('close', onEarlyClose)
  conn.once('end', onEarlyClose)

  return () => {
    cleanup(false)
    if (!conn.destroyed) {
      conn.destroy()
    }
  }
}
