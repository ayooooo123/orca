import type HyperDHT from 'hyperdht'
import type { HyperDHTNodeAddress, HyperDHTServer, HyperDHTStream } from 'hyperdht'
import type { WebSocket } from 'ws'
import type {
  MobileSocketTransport,
  MobileSocketTransportMetadata
} from '../../mobile/mobile-socket-wiring'
import type { P2PKeypair } from '../../server/pairing/p2p-keypair'
import type { RpcTransport } from '../../transport'
import { P2PConnectionRegistry } from './p2p-connection-registry'
import { parseRelayThroughKey, readCachedDhtNodes, writeCachedDhtNodes } from './p2p-dht-cache'
import { detectIncomingP2PStream } from './p2p-incoming-stream-detector'

const DEFAULT_MAX_CONNECTIONS = 64
const DEFAULT_PRE_AUTH_TIMEOUT_MS = 10_000
const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000
const STOP_TIMEOUT_MS = 5_000
const DHT_CACHE_LIMIT = 64

export type HyperDHTTransportOptions = {
  keypair: P2PKeypair
  bootstrap?: readonly string[]
  userDataPath?: string
  relayThrough?: Uint8Array | null
  maxConnections?: number
  preAuthTimeoutMs?: number
  heartbeatIntervalMs?: number
  sourceGuard?: { admit: () => boolean }
}

/**
 * Holepunch HyperDHT server transport for zero-config NAT-traversed mobile connections.
 * Auto-detects Protomux ('orca/p2p/v1') or legacy 5-byte framing per stream and attaches directly
 * to MobileSocketWiring so Orca E2EE v2, auth, revocation, and RPC work unchanged.
 */
export class HyperDHTTransport implements RpcTransport, MobileSocketTransport {
  private readonly keypair: P2PKeypair
  private readonly bootstrap: readonly string[] | undefined
  private readonly userDataPath: string | undefined
  private readonly relayThrough: Uint8Array | null
  private readonly maxConnections: number
  private readonly preAuthTimeoutMs: number
  private readonly sourceGuard: { admit: () => boolean } | undefined
  private readonly registry: P2PConnectionRegistry

  private dht: HyperDHT | null = null
  private server: HyperDHTServer | null = null
  private listening = false
  private stopped = false
  private suspended = false
  private powerTransition: Promise<void> = Promise.resolve()
  private readonly pendingDetections = new Set<() => void>()

  private messageHandler:
    | ((message: string | Uint8Array, reply: (response: string) => void, ws: WebSocket) => void)
    | null = null
  private closeHandler:
    | ((clientId: string | null, ws: WebSocket, hasOtherConnections: boolean) => void)
    | null = null

  constructor(options: HyperDHTTransportOptions) {
    this.keypair = options.keypair
    this.bootstrap = options.bootstrap
    this.userDataPath = options.userDataPath
    this.relayThrough =
      options.relayThrough !== undefined
        ? options.relayThrough
        : parseRelayThroughKey(process.env.ORCA_P2P_RELAY_THROUGH)
    this.maxConnections = options.maxConnections ?? DEFAULT_MAX_CONNECTIONS
    this.preAuthTimeoutMs = options.preAuthTimeoutMs ?? DEFAULT_PRE_AUTH_TIMEOUT_MS
    this.sourceGuard = options.sourceGuard
    this.registry = new P2PConnectionRegistry(
      this.preAuthTimeoutMs,
      options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS,
      this.keypair.publicKeyB64
    )
  }

  get isListening(): boolean {
    return this.listening && !this.stopped
  }

  get peerPublicKeyB64(): string {
    return this.keypair.publicKeyB64
  }

  get relayAddresses(): readonly HyperDHTNodeAddress[] {
    return this.server?.relayAddresses ?? []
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
    this.registry.setClientId(ws, clientId)
  }

  terminateClientConnections(clientId: string): number {
    return this.registry.terminateClientConnections(clientId)
  }

  metadataFor(ws: WebSocket): MobileSocketTransportMetadata {
    return this.registry.metadataFor(ws)
  }

  refresh(): void {
    try {
      this.dht?.refresh()
    } catch {
      // Best-effort DHT routing table refresh.
    }
  }

  suspend(): Promise<void> {
    this.powerTransition = this.powerTransition
      .then(async () => {
        if (this.stopped || this.suspended || !this.dht) {
          return
        }
        this.suspended = true
        await this.persistDhtNodes()
        if (typeof this.dht.suspend === 'function') {
          await this.dht.suspend()
        }
      })
      .catch((error) => {
        console.warn('[p2p] HyperDHT suspend failed:', error instanceof Error ? error.message : error)
      })
    return this.powerTransition
  }

  resume(): Promise<void> {
    this.powerTransition = this.powerTransition
      .then(async () => {
        if (this.stopped || !this.dht) {
          return
        }
        const wasSuspended = this.suspended
        this.suspended = false
        if (wasSuspended && typeof this.dht.resume === 'function') {
          await this.dht.resume()
        } else {
          this.refresh()
        }
      })
      .catch((error) => {
        console.warn('[p2p] HyperDHT resume failed:', error instanceof Error ? error.message : error)
      })
    return this.powerTransition
  }

  async start(): Promise<void> {
    if (this.listening || this.stopped) {
      return
    }
    const cachedNodes =
      !this.bootstrap && this.userDataPath ? await readCachedDhtNodes(this.userDataPath) : []
    if (this.stopped) {
      return
    }
    const { default: HyperDHTCtor } = await import('hyperdht')
    const dhtOptions = {
      ...(this.bootstrap ? { bootstrap: this.bootstrap } : {}),
      ...(cachedNodes.length > 0 ? { nodes: cachedNodes } : {})
    }
    const dht = new HyperDHTCtor(Object.keys(dhtOptions).length > 0 ? dhtOptions : undefined)
    dht.on?.('error', (error) => {
      console.warn('[p2p] HyperDHT error:', error.message)
    })
    const server = dht.createServer(
      {
        reusableSocket: true,
        ...(this.relayThrough ? { relayThrough: this.relayThrough } : {}),
        firewall: () => this.shouldRejectIncoming()
      },
      (conn) => this.handleIncomingStream(conn)
    )
    server.on?.('error', (error) => {
      console.warn('[p2p] HyperDHT server error:', error.message)
    })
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
    this.registry.startHeartbeat()
    if (!this.bootstrap && this.userDataPath) {
      void dht
        .ready()
        .then(() => this.persistDhtNodes())
        .catch(() => {})
    }
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return
    }
    this.stopped = true
    this.listening = false
    for (const cancelPending of Array.from(this.pendingDetections)) {
      cancelPending()
    }
    this.pendingDetections.clear()
    this.registry.stopAll()
    await this.persistDhtNodes()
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

  private async persistDhtNodes(): Promise<void> {
    if (this.bootstrap || !this.userDataPath || !this.dht) {
      return
    }
    try {
      await writeCachedDhtNodes(this.userDataPath, this.dht.toArray({ limit: DHT_CACHE_LIMIT }))
    } catch {
      // Best-effort cache write.
    }
  }

  private shouldRejectIncoming(): boolean {
    if (this.stopped || this.registry.size + this.pendingDetections.size >= this.maxConnections) {
      return true
    }
    return this.sourceGuard !== undefined && !this.sourceGuard.admit()
  }

  private handleIncomingStream(conn: HyperDHTStream): void {
    if (this.shouldRejectIncoming()) {
      conn.on('error', () => {})
      conn.destroy()
      return
    }
    const metadata: MobileSocketTransportMetadata = {
      transport: 'p2p',
      remotePeerKeyHex: conn.remotePublicKey
        ? Buffer.from(conn.remotePublicKey).toString('hex')
        : '',
      localPeerKeyB64: this.keypair.publicKeyB64
    }
    let cancelPending: () => void = () => {}
    cancelPending = detectIncomingP2PStream({
      conn,
      preAuthTimeoutMs: this.preAuthTimeoutMs,
      isStopped: () => this.stopped,
      getRelayHints: () => this.relayAddresses,
      onSettled: () => {
        this.pendingDetections.delete(cancelPending)
      },
      onDetected: (createAdapter) => {
        let wsHandle!: WebSocket
        const { adapter, deliverInitialChunk } = createAdapter({
          onMessage: (payload) => {
            this.registry.noteActivity(wsHandle)
            this.messageHandler?.(payload, (response) => adapter.send(response), wsHandle)
          },
          onPong: () => this.registry.noteActivity(wsHandle),
          onClosed: () => {
            const finalized = this.registry.finalize(wsHandle)
            if (finalized) {
              this.closeHandler?.(finalized.clientId, wsHandle, finalized.hasOtherConnections)
            }
          }
        })
        wsHandle = this.registry.register(adapter, metadata)
        deliverInitialChunk()
      }
    })
    this.pendingDetections.add(cancelPending)
  }
}
