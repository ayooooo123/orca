import { EventEmitter } from 'node:events'
import type { Duplex } from 'node:stream'
import c from 'compact-encoding'
import Protomux, { type ProtomuxChannel, type ProtomuxMessage } from 'protomux'
import {
  ORCA_P2P_PROTOMUX_PROTOCOL,
  ORCA_P2P_PROTOMUX_VERSION,
  P2P_PROTOMUX_MAX_CONTROL_BYTES,
  createBoundedBufferCodec,
  createBoundedStringCodec,
  createCloseMessageCodec,
  createRelayHintsCodec,
  type P2PCloseMessage,
  type P2PRelayHint
} from '../../../../../shared/remote-runtime/p2p/p2p-protomux-codecs'
import type { P2PFramedSocketCallbacks } from './p2p-framed-socket-adapter'
import type { P2PSocketAdapter } from './p2p-socket-adapter-contract'

const CLOSE_GRACE_MS = 1_000

export type P2PProtomuxSocketCallbacks = P2PFramedSocketCallbacks & {
  getRelayHints?: () => readonly P2PRelayHint[]
}

/**
 * Wraps a HyperDHT Noise SecretStream with Protomux channel multiplexing and bounded
 * compact-encoding binary codecs, exposing the WebSocket surface consumed by MobileSocketWiring.
 */
export class P2PProtomuxSocketAdapter extends EventEmitter implements P2PSocketAdapter {
  readonly OPEN = 1
  readyState = 1
  private closeTimer: ReturnType<typeof setTimeout> | null = null
  private closed = false
  private lastCloseCode = 1006
  private lastCloseReason = ''
  private readonly mux: Protomux
  private readonly channel: ProtomuxChannel
  private readonly textMsg: ProtomuxMessage<string>
  private readonly binaryMsg: ProtomuxMessage<Uint8Array>
  private readonly pingMsg: ProtomuxMessage<Uint8Array>
  private readonly pongMsg: ProtomuxMessage<Uint8Array>
  private readonly closeMsg: ProtomuxMessage<P2PCloseMessage>
  private readonly relayHintsMsg: ProtomuxMessage<readonly P2PRelayHint[]>

  constructor(
    private readonly stream: Duplex,
    private readonly callbacks: P2PProtomuxSocketCallbacks
  ) {
    super()
    this.mux = Protomux.from(stream)

    const channel = this.mux.createChannel({
      protocol: ORCA_P2P_PROTOMUX_PROTOCOL,
      unique: true,
      handshake: c.uint,
      onopen: () => {
        const hints = this.callbacks.getRelayHints?.()
        if (hints && hints.length > 0) {
          this.sendRelayHints(hints)
        }
      },
      onclose: () => {
        this.finalizeClosed(
          this.lastCloseCode === 1006 ? 1000 : this.lastCloseCode,
          this.lastCloseReason
        )
      },
      ondestroy: () => {
        this.finalizeClosed(this.lastCloseCode, this.lastCloseReason)
      }
    })
    if (!channel) {
      throw new Error('Failed to open Protomux channel')
    }
    this.channel = channel

    this.textMsg = channel.addMessage({
      encoding: createBoundedStringCodec(callbacks.maxInboundBytes),
      onmessage: (text) => {
        if (!this.closed) {
          this.callbacks.onMessage(text)
        }
      }
    })
    this.binaryMsg = channel.addMessage({
      encoding: createBoundedBufferCodec(callbacks.maxInboundBytes),
      onmessage: (bytes) => {
        if (!this.closed) {
          this.callbacks.onMessage(Uint8Array.from(bytes))
        }
      }
    })
    this.pingMsg = channel.addMessage({
      encoding: createBoundedBufferCodec(P2P_PROTOMUX_MAX_CONTROL_BYTES),
      onmessage: (payload) => {
        if (this.readyState === this.OPEN && !this.closed && !this.channel.closed) {
          this.pongMsg.send(payload)
        }
      }
    })
    this.pongMsg = channel.addMessage({
      encoding: createBoundedBufferCodec(P2P_PROTOMUX_MAX_CONTROL_BYTES),
      onmessage: () => {
        this.callbacks.onPong?.()
      }
    })
    this.closeMsg = channel.addMessage({
      encoding: createCloseMessageCodec(),
      onmessage: ({ code, reason }) => {
        this.lastCloseCode = code
        this.lastCloseReason = reason
        if (this.readyState === this.OPEN) {
          this.close(code, reason)
        } else {
          this.finalizeClosed(code, reason)
        }
      }
    })
    this.relayHintsMsg = channel.addMessage({
      encoding: createRelayHintsCodec(),
      onmessage: () => {
        // Server pushes relay hints to clients; ignore client-sent hints.
      }
    })

    channel.open(ORCA_P2P_PROTOMUX_VERSION)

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
      if (this.listenerCount('error') > 0) {
        this.emit('error', error)
      }
      this.finalizeClosed(1006, error.message)
    })
  }

  get bufferedAmount(): number {
    return this.stream.writableLength ?? 0
  }

  send(data: string | Buffer | Uint8Array, options?: { binary?: boolean }): void {
    if (
      this.readyState !== this.OPEN ||
      this.closed ||
      this.channel.closed ||
      this.stream.destroyed
    ) {
      return
    }
    const isBinary = options?.binary === true || typeof data !== 'string'
    try {
      if (isBinary) {
        const bytes =
          typeof data === 'string'
            ? Buffer.from(data, 'utf8')
            : data instanceof Uint8Array
              ? data
              : Uint8Array.from(data)
        this.binaryMsg.send(bytes)
      } else {
        this.textMsg.send(data)
      }
    } catch {
      this.terminate()
    }
  }

  sendPing(payload: Uint8Array = new Uint8Array(0)): void {
    if (
      this.readyState !== this.OPEN ||
      this.closed ||
      this.channel.closed ||
      this.stream.destroyed
    ) {
      return
    }
    const bounded =
      payload.byteLength > P2P_PROTOMUX_MAX_CONTROL_BYTES
        ? payload.subarray(0, P2P_PROTOMUX_MAX_CONTROL_BYTES)
        : payload
    try {
      this.pingMsg.send(bounded)
    } catch {
      this.terminate()
    }
  }

  sendRelayHints(hints: readonly P2PRelayHint[]): void {
    if (
      hints.length === 0 ||
      this.readyState !== this.OPEN ||
      this.closed ||
      this.channel.closed ||
      this.stream.destroyed
    ) {
      return
    }
    try {
      this.relayHintsMsg.send(hints)
    } catch {
      // Best-effort hint push.
    }
  }

  close(code = 1000, reason = ''): void {
    if (this.closed || this.readyState >= 2) {
      return
    }
    this.readyState = 2
    this.lastCloseCode = code
    this.lastCloseReason = reason
    if (!this.stream.destroyed && !this.channel.closed) {
      try {
        this.closeMsg.send({ code, reason })
        this.channel.close()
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
    this.emit('close', code, Buffer.from(reason, 'utf8'))
    this.callbacks.onClosed(code, reason)
  }
}
