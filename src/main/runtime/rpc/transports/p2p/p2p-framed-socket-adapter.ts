import { EventEmitter } from 'node:events'
import type { Duplex } from 'node:stream'
import {
  P2PFrameDecoder,
  encodeP2PBinaryFrame,
  encodeP2PCloseFrame,
  encodeP2PPingFrame,
  encodeP2PPongFrame,
  encodeP2PTextFrame
} from '../../../../../shared/remote-runtime/p2p/p2p-stream-framing'

import type { P2PSocketAdapter } from './p2p-socket-adapter-contract'

const CLOSE_GRACE_MS = 1_000

export type P2PFramedSocketCallbacks = {
  maxInboundBytes: number
  onMessage: (payload: string | Uint8Array) => void
  onPong?: () => void
  onClosed: (code: number, reason: string) => void
}

/**
 * Wraps a HyperDHT Noise SecretStream with length-prefixed framing and exposes the narrow
 * WebSocket-compatible surface required by E2EEChannel, outbound backpressure, and binary routing.
 */
export class P2PFramedSocketAdapter extends EventEmitter implements P2PSocketAdapter {
  readonly OPEN = 1
  readyState = 1
  private pendingBufferedBytes = 0
  private closeTimer: ReturnType<typeof setTimeout> | null = null
  private closed = false
  private lastCloseCode = 1006
  private lastCloseReason = ''
  private readonly decoder: P2PFrameDecoder

  constructor(
    private readonly stream: Duplex,
    private readonly callbacks: P2PFramedSocketCallbacks
  ) {
    super()
    this.decoder = new P2PFrameDecoder({
      maxInboundBytes: callbacks.maxInboundBytes,
      onText: (text) => {
        if (!this.closed) {
          this.callbacks.onMessage(text)
        }
      },
      onBinary: (bytes) => {
        if (!this.closed) {
          this.callbacks.onMessage(bytes)
        }
      },
      onPing: (payload) => {
        if (this.readyState === this.OPEN && !this.closed) {
          this.writeFrame(encodeP2PPongFrame(payload))
        }
      },
      onPong: () => {
        this.callbacks.onPong?.()
      },
      onClose: (code, reason) => {
        this.lastCloseCode = code
        this.lastCloseReason = reason
        if (this.readyState === this.OPEN) {
          this.close(code, reason)
        } else {
          this.finalizeClosed(code, reason)
        }
      },
      onError: (code, reason) => {
        this.lastCloseCode = code
        this.lastCloseReason = reason
        this.close(code, reason)
        this.stream.destroy()
      }
    })

    stream.on('data', (chunk: Uint8Array | Buffer) => {
      this.decoder.push(chunk instanceof Uint8Array ? chunk : Uint8Array.from(chunk))
    })
    stream.on('end', () => {
      this.finalizeClosed(
        this.lastCloseCode === 1006 ? 1000 : this.lastCloseCode,
        this.lastCloseReason
      )
    })
    stream.on('close', () => {
      this.finalizeClosed(this.lastCloseCode, this.lastCloseReason)
    })
    stream.on('error', (error: Error) => {
      // Only forward 'error' when callers listen; EventEmitter throws unhandled 'error' events and crashes Electron main.
      if (this.listenerCount('error') > 0) {
        this.emit('error', error)
      }
      this.finalizeClosed(1006, error.message)
    })
  }

  pushInitialChunk(chunk: Uint8Array): void {
    if (!this.closed && chunk.byteLength > 0) {
      this.decoder.push(chunk)
    }
  }

  get bufferedAmount(): number {
    return Math.max(this.pendingBufferedBytes, this.stream.writableLength ?? 0)
  }

  send(data: string | Buffer | Uint8Array, options?: { binary?: boolean }): void {
    if (this.readyState !== this.OPEN || this.closed || this.stream.destroyed) {
      return
    }
    const isBinary = options?.binary === true || typeof data !== 'string'
    const frame = isBinary
      ? encodeP2PBinaryFrame(
          typeof data === 'string'
            ? Buffer.from(data, 'utf8')
            : data instanceof Uint8Array
              ? data
              : Uint8Array.from(data)
        )
      : encodeP2PTextFrame(data)
    this.writeFrame(frame)
  }

  sendPing(payload?: Uint8Array): void {
    if (this.readyState !== this.OPEN || this.closed || this.stream.destroyed) {
      return
    }
    this.writeFrame(encodeP2PPingFrame(payload))
  }

  close(code = 1000, reason = ''): void {
    if (this.closed || this.readyState >= 2) {
      return
    }
    this.readyState = 2
    this.lastCloseCode = code
    this.lastCloseReason = reason
    if (!this.stream.destroyed && this.stream.writable) {
      this.writeFrame(encodeP2PCloseFrame(code, reason))
      try {
        this.stream.end()
      } catch {
        this.stream.destroy()
      }
    } else {
      this.stream.destroy()
    }
    this.closeTimer = setTimeout(() => {
      this.closeTimer = null
      if (!this.stream.destroyed) {
        this.stream.destroy()
      }
      this.finalizeClosed(code, reason)
    }, CLOSE_GRACE_MS)
    this.closeTimer.unref?.()
  }

  terminate(): void {
    if (this.closeTimer) {
      clearTimeout(this.closeTimer)
      this.closeTimer = null
    }
    if (!this.stream.destroyed) {
      this.stream.destroy()
    }
    this.finalizeClosed(1006, 'terminated')
  }

  private writeFrame(frame: Uint8Array): void {
    const byteLength = frame.byteLength
    this.pendingBufferedBytes += byteLength
    try {
      this.stream.write(Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength), () => {
        this.pendingBufferedBytes = Math.max(0, this.pendingBufferedBytes - byteLength)
      })
    } catch {
      this.pendingBufferedBytes = Math.max(0, this.pendingBufferedBytes - byteLength)
    }
  }

  private finalizeClosed(code: number, reason: string): void {
    if (this.closed) {
      return
    }
    this.closed = true
    this.readyState = 3
    if (this.closeTimer) {
      clearTimeout(this.closeTimer)
      this.closeTimer = null
    }
    this.pendingBufferedBytes = 0
    this.emit('close', code, Buffer.from(reason, 'utf8'))
    this.callbacks.onClosed(code, reason)
  }
}
