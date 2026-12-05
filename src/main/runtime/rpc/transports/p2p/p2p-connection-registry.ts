import type { WebSocket } from 'ws'
import type { MobileSocketTransportMetadata } from '../../mobile/mobile-socket-wiring'
import type { P2PSocketAdapter } from './p2p-socket-adapter-contract'

const MAX_MISSED_HEARTBEATS = 3

type TrackedConnection = {
  adapter: P2PSocketAdapter
  metadata: MobileSocketTransportMetadata
  preAuthTimer: ReturnType<typeof setTimeout> | null
  lastActivityAt: number
  missedHeartbeats: number
}

export class P2PConnectionRegistry {
  private readonly connections = new Map<WebSocket, TrackedConnection>()
  private readonly clientIds = new Map<WebSocket, string>()
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null

  constructor(
    private readonly preAuthTimeoutMs: number,
    private readonly heartbeatIntervalMs: number,
    private readonly localPeerKeyB64: string
  ) {}

  get size(): number {
    return this.connections.size
  }

  register(adapter: P2PSocketAdapter, metadata: MobileSocketTransportMetadata): WebSocket {
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: P2PSocketAdapter implements the WebSocket send/close/readyState surface consumed by MobileSocketWiring and serves as the map key.
    const wsHandle = adapter as unknown as WebSocket
    const preAuthTimer = setTimeout(() => {
      if (!this.clientIds.has(wsHandle)) {
        adapter.close(4002, 'Pre-auth timeout')
        adapter.terminate()
      }
    }, this.preAuthTimeoutMs)
    preAuthTimer.unref?.()
    this.connections.set(wsHandle, {
      adapter,
      metadata,
      preAuthTimer,
      lastActivityAt: Date.now(),
      missedHeartbeats: 0
    })
    return wsHandle
  }

  noteActivity(ws: WebSocket): void {
    const tracked = this.connections.get(ws)
    if (tracked) {
      tracked.lastActivityAt = Date.now()
      tracked.missedHeartbeats = 0
    }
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
        localPeerKeyB64: this.localPeerKeyB64
      }
    )
  }

  finalize(ws: WebSocket): { clientId: string | null; hasOtherConnections: boolean } | null {
    const tracked = this.connections.get(ws)
    if (!tracked) {
      return null
    }
    if (tracked.preAuthTimer) {
      clearTimeout(tracked.preAuthTimer)
      tracked.preAuthTimer = null
    }
    this.connections.delete(ws)
    const clientId = this.clientIds.get(ws) ?? null
    this.clientIds.delete(ws)
    const hasOtherConnections =
      clientId !== null &&
      Array.from(this.clientIds.values()).some((otherId) => otherId === clientId)
    return { clientId, hasOtherConnections }
  }

  startHeartbeat(): void {
    if (this.heartbeatIntervalMs <= 0 || this.heartbeatTimer) {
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

  stopAll(): void {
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
  }
}
