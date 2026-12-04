import type HyperDHT from 'hyperdht'
import type { HyperDHTServer, HyperDHTStream } from 'hyperdht'
import type { WebSocket } from 'ws'
import { REMOTE_RUNTIME_MAX_INBOUND_FRAME_BYTES } from '../../../../../shared/remote-runtime/remote-runtime-memory-limits'
import type {
  MobileSocketTransport,
  MobileSocketTransportMetadata
} from '../../mobile/mobile-socket-wiring'
import type { P2PKeypair } from '../../server/pairing/p2p-keypair'
import type { RpcTransport } from '../../transport'
import { P2PFramedSocketAdapter } from './p2p-framed-socket-adapter'

const DEFAULT_MAX_CONNECTIONS = 64
const DEFAULT_PRE_AUTH_TIMEOUT_MS = 10_000
const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000
const MAX_MISSED_HEARTBEATS = 3
const STOP_TIMEOUT_MS = 5_000

type TrackedConnection = {
  adapter: P2PFramedSocketAdapter
  metadata: MobileSocketTransportMetadata
  preAuthTimer: ReturnType<typeof setTimeout> | null
  lastActivityAt: number
  missedHeartbeats: number
}

export type HyperDHTTransportOptions = {
  keypair: P2PKeypair
  bootstrap?: readonly string[]
  maxConnections?: number
  preAuthTimeoutMs?: number
  heartbeatIntervalMs?: number
  sourceGuard?: { admit: () => boolean }
}

/**
 * Holepunch HyperDHT server transport for zero-config NAT-traversed mobile connections.
 * Attaches directly to MobileSocketWiring so Orca E2EE v2, auth, revocation, and RPC work unchanged.
 */
export class HyperDHTTransport implements RpcTransport, MobileSocketTransport {
  private readonly keypair: P2PKeypair
  private readonly bootstrap: readonly string[] | undefined
  private readonly maxConnections: number
  private readonly preAuthTimeoutMs: number
  private readonly heartbeatIntervalMs: number
  private readonly sourceGuard: { admit: () => boolean } | undefined

  private dht: HyperDHT | null = null
  private server: HyperDHTServer | null = null
  private listening = false
  private stopped = false
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null

  private messageHandler:
    | ((message: string | Uint8Array, reply: (response: string) => void, ws: WebSocket) => void)
    | null = null
  private closeHandler:
    | ((clientId: string | null, ws: WebSocket, hasOtherConnections: boolean) => void)
    | null = null

  private readonly connections = new Map<WebSocket, TrackedConnection>()
  private readonly clientIds = new Map<WebSocket, string>()

  constructor(options: HyperDHTTransportOptions) {
    this.keypair = options.keypair
    this.bootstrap = options.bootstrap
    this.maxConnections = options.maxConnections ?? DEFAULT_MAX_CONNECTIONS
    this.preAuthTimeoutMs = options.preAuthTimeoutMs ?? DEFAULT_PRE_AUTH_TIMEOUT_MS
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS
    this.sourceGuard = options.sourceGuard
  }

  get isListening(): boolean {
    return this.listening && !this.stopped
  }

  get peerPublicKeyB64(): string {
    return this.keypair.publicKeyB64
  }

  onMessage(
    handler: (
      message: string | Uint8Array,
      reply: (response: string) => void,
      ws: WebSocket
    ) => void
  ): void {
    this.messageHandler = handler
  }

  onConnectionClose(
    handler: (clientId: string | null, ws: WebSocket, hasOtherConnections: boolean) => void
  ): void {
    this.closeHandler = handler
  }

  setClientId(ws: WebSocket, clientId: string): void {
    const tracked = this.connections.get(ws)
    if (!tracked) {
      return
    }
    this.clientIds.set(ws, clientId)
    if (tracked.preAuthTimer) {
      clearTimeout(tracked.preAuthTimer)
      tracked.preAuthTimer = null
    }
  }

  terminateClientConnections(clientId: string): number {
    let terminated = 0
    for (const [ws, boundId] of Array.from(this.clientIds.entries())) {
      if (boundId === clientId) {
        this.connections.get(ws)?.adapter.terminate()
        terminated++
      }
    }
    return terminated
  }

  metadataFor(ws: WebSocket): MobileSocketTransportMetadata {
    return (
      this.connections.get(ws)?.metadata ?? {
        transport: 'p2p',
        remotePeerKeyHex: '',
        localPeerKeyB64: this.keypair.publicKeyB64
      }
    )
  }

  refresh(): void {
    try {
      this.dht?.refresh()
    } catch {
      // Best-effort DHT routing table refresh on resume/network change.
    }
  }

  async start(): Promise<void> {
    if (this.listening || this.stopped) {
      return
    }
    const { default: HyperDHTCtor } = await import('hyperdht')
    const dht = new HyperDHTCtor(this.bootstrap ? { bootstrap: this.bootstrap } : undefined)
    const server = dht.createServer(
      {
        firewall: () => this.shouldRejectIncoming()
      },
      (conn) => this.handleIncomingStream(conn)
    )
    try {
      await server.listen({
        publicKey: Buffer.from(this.keypair.publicKey),
        secretKey: Buffer.from(this.keypair.secretKey)
      })
    } catch (error) {
      await server.close().catch(() => {})
      await dht.destroy().catch(() => {})
      throw error
    }
    this.dht = dht
    this.server = server
    this.listening = true
    this.startHeartbeat()
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return
    }
    this.stopped = true
    this.listening = false
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer)
      this.heartbeatTimer = null
    }
    for (const tracked of Array.from(this.connections.values())) {
      if (tracked.preAuthTimer) {
        clearTimeout(tracked.preAuthTimer)
        tracked.preAuthTimer = null
      }
      tracked.adapter.terminate()
    }
    this.connections.clear()
    this.clientIds.clear()
    const server = this.server
    const dht = this.dht
    this.server = null
    this.dht = null
    await Promise.race([
      (async () => {
        await server?.close().catch(() => {})
        await dht?.destroy().catch(() => {})
      })(),
      new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, STOP_TIMEOUT_MS)
        timer.unref?.()
      })
    ])
  }

  private shouldRejectIncoming(): boolean {
    if (this.stopped) {
      return true
    }
    if (this.connections.size >= this.maxConnections) {
      return true
    }
    if (this.sourceGuard && !this.sourceGuard.admit()) {
      return true
    }
    return false
  }

  private handleIncomingStream(conn: HyperDHTStream): void {
    if (this.shouldRejectIncoming()) {
      conn.destroy()
      return
    }
    const remotePeerKeyHex = conn.remotePublicKey
      ? Buffer.from(conn.remotePublicKey).toString('hex')
      : ''
    const metadata: MobileSocketTransportMetadata = {
      transport: 'p2p',
      remotePeerKeyHex,
      localPeerKeyB64: this.keypair.publicKeyB64
    }

    let tracked!: TrackedConnection
    let wsHandle!: WebSocket
    const adapter = new P2PFramedSocketAdapter(conn, {
      maxInboundBytes: REMOTE_RUNTIME_MAX_INBOUND_FRAME_BYTES,
      onMessage: (payload) => {
        tracked.lastActivityAt = Date.now()
        tracked.missedHeartbeats = 0
        this.messageHandler?.(payload, (response) => adapter.send(response), wsHandle)
      },
      onPong: () => {
        tracked.lastActivityAt = Date.now()
        tracked.missedHeartbeats = 0
      },
      onClosed: () => {
        this.finalizeConnection(wsHandle)
      }
    })

    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: P2PFramedSocketAdapter implements the WebSocket send/close/readyState surface consumed by MobileSocketWiring and serves as the map key.
    wsHandle = adapter as unknown as WebSocket
    const preAuthTimer = setTimeout(() => {
      if (!this.clientIds.has(wsHandle)) {
        adapter.close(4002, 'Pre-auth timeout')
        adapter.terminate()
      }
    }, this.preAuthTimeoutMs)
    preAuthTimer.unref?.()

    tracked = {
      adapter,
      metadata,
      preAuthTimer,
      lastActivityAt: Date.now(),
      missedHeartbeats: 0
    }
    this.connections.set(wsHandle, tracked)
  }

  private finalizeConnection(wsHandle: WebSocket): void {
    const tracked = this.connections.get(wsHandle)
    if (!tracked) {
      return
    }
    if (tracked.preAuthTimer) {
      clearTimeout(tracked.preAuthTimer)
      tracked.preAuthTimer = null
    }
    this.connections.delete(wsHandle)
    const clientId = this.clientIds.get(wsHandle) ?? null
    this.clientIds.delete(wsHandle)
    const hasOtherConnections =
      clientId !== null &&
      Array.from(this.clientIds.values()).some((otherId) => otherId === clientId)
    this.closeHandler?.(clientId, wsHandle, hasOtherConnections)
  }

  private startHeartbeat(): void {
    if (this.heartbeatIntervalMs <= 0) {
      return
    }
    this.heartbeatTimer = setInterval(() => {
      const now = Date.now()
      for (const tracked of Array.from(this.connections.values())) {
        if (now - tracked.lastActivityAt < this.heartbeatIntervalMs) {
          continue
        }
        tracked.missedHeartbeats++
        if (tracked.missedHeartbeats > MAX_MISSED_HEARTBEATS) {
          tracked.adapter.terminate()
          continue
        }
        tracked.adapter.sendPing()
      }
    }, this.heartbeatIntervalMs)
    this.heartbeatTimer.unref?.()
  }
}
