import { stat } from 'node:fs/promises'
import { basename, join } from 'node:path'
import type { RuntimeTransportMetadata } from '../../../../shared/remote-runtime/bootstrap/runtime-bootstrap'
import type { RpcTransport } from '../transport'
import { UnixSocketTransport } from '../transports/unix-socket-transport'
import {
  PinnedPortUnavailableError,
  WebSocketTransport
} from '../transports/websocket/ws-transport'
import {
  clearWsFallbackPort,
  readWsFallbackPort,
  wsFallbackPortLadder,
  writeWsFallbackPort
} from '../transports/websocket/ws-fallback-port-store'
import type { DeviceRegistry } from './pairing/device-registry'
import type { E2EEKeypair } from './pairing/e2ee-keypair'
import { hasPairedP2PMobileDevice, startRuntimeP2PTransport } from './runtime-rpc-p2p-lifecycle'
import type { HyperDHTTransport } from '../transports/p2p/hyperdht-transport'
import { UnpairedDeviceAuthThrottle } from '../mobile/unpaired-device-auth-throttle'
import type { MobileSocketWiring } from '../mobile/mobile-socket-wiring'
import { createRuntimeMobileSocketWiring } from './runtime-rpc-mobile-wiring'
import { createServeNetworkSourceGuard } from './serve-network-source-policy'
import { RuntimeRpcWebSocketDispatch } from './runtime-rpc-websocket-dispatch'
import {
  formatWsEndpoint,
  WS_BIND_HOST_ALL_INTERFACES,
  WS_BIND_HOST_LOOPBACK
} from './runtime-rpc-pairing-types'
import {
  createRuntimeTransportMetadata,
  runtimeSocketDirs,
  sweepOrphanedRuntimeSockets
} from './runtime-rpc-socket-metadata'
import {
  daemonSocketDirIsTrusted,
  ensureDaemonSocketDir
} from '../../../daemon/endpoint/publication/daemon-socket-endpoint-path'
import { errorMessage } from '../../../../shared/errors/error-message'
import {
  loadHostDescriptor,
  publishHostDescriptor
} from '../../hosts/platform-probe/host-descriptor'

export class RuntimeRpcLifecycle extends RuntimeRpcWebSocketDispatch {
  async start(): Promise<void> {
    if (this.activeTransports.length > 0) {
      return
    }

    const transportMeta = createRuntimeTransportMetadata(
      this.userDataPath,
      this.pid,
      this.platform,
      this.runtime.getRuntimeId()
    )

    // Verify a relocated dir's owner before anything lists or unlinks inside it.
    if (transportMeta.kind === 'unix') {
      ensureDaemonSocketDir(transportMeta.endpoint)
    }

    // Sweep sockets orphaned by SIGKILL/OOM; Windows pipes leave no files.
    if (this.platform !== 'win32') {
      for (const dir of runtimeSocketDirs(this.userDataPath)) {
        if (
          dir === this.userDataPath ||
          ((await stat(dir).then(
            () => true,
            () => false
          )) &&
            daemonSocketDirIsTrusted(join(dir, basename(transportMeta.endpoint))))
        ) {
          sweepOrphanedRuntimeSockets(dir, this.pid)
        }
      }
    }

    const socketTransport = new UnixSocketTransport({
      endpoint: transportMeta.endpoint,
      kind: transportMeta.kind as 'unix' | 'named-pipe',
      keepaliveIntervalMs: this.keepaliveIntervalMs
    })

    // Always reply on unexpected throws so clients and dispatch controllers cannot be stranded.
    socketTransport.onMessage((msg, reply, context) => {
      void this.trackClientRequest(() => this.handleMessage(msg, context))
        .then((response) => {
          reply(JSON.stringify(response))
        })
        .catch((error) => {
          const message = errorMessage(error)
          // Recover request id best-effort so clients can correlate failure.
          let id = 'unknown'
          try {
            const parsed = JSON.parse(msg) as { id?: unknown }
            if (typeof parsed.id === 'string' && parsed.id.length > 0) {
              id = parsed.id
            }
          } catch {}
          reply(JSON.stringify(this.buildError(id, 'internal_error', message)))
        })
    })

    await socketTransport.start()

    const activeTransports: RpcTransport[] = [socketTransport]
    const transportsMeta: RuntimeTransportMetadata[] = [transportMeta]

    // Per-device tokens/E2EE avoid React Native's inability to pin self-signed TLS certificates.
    if (this.enableWebSocket) {
      // Flush deferred lastSeen before replacement registry reads disk.
      this.deviceRegistry?.flushPendingLastSeen()
      const pairingIdentity = this.initializePairingIdentity()
      if (!pairingIdentity.ok) {
        this.deviceRegistry = null
        this.e2eeKeypair = null
        this.pairingInitializationFailure = pairingIdentity.failure
      } else {
        this.deviceRegistry = pairingIdentity.deviceRegistry
        this.deviceRegistry.setOnPairedDevicesChanged(() => this.announcePairedDevicesChanged())
        // Servers that came into contact before the phone list was readable are checked now.
        this.queueRelayPhonesChanged()
        this.e2eeKeypair = pairingIdentity.e2eeKeypair
        this.p2pKeypair = pairingIdentity.p2pKeypair
        this.pairingInitializationFailure = null
        this.hostDescriptor = await loadHostDescriptor(this.userDataPath)
        publishHostDescriptor(this.runtime.getRuntimeId(), this.hostDescriptor)
        try {
          const host = this.resolveInitialWebSocketBindHost()
          this.webSocketSourceGuard = createServeNetworkSourceGuard({
            options: this.serveNetworkSources,
            bindHost: host,
            userDataPath: this.userDataPath,
            devices: pairingIdentity.deviceRegistry.listDevices()
          })
          const { transport, endpoint } = await this.startWebSocketTransport({
            host,
            port: this.wsPort,
            preferPinnedPort: this.preferPinnedWsPort,
            requirePinnedPort: this.requirePinnedWsPort,
            // Persist fallback ports for paired endpoints (STA-1511); explicit zero remains random for E2E.
            ...(this.wsPort !== 0 ? { fallbackPort: readWsFallbackPort(this.userDataPath) } : {})
          })
          if (this.wsPort !== 0 && transport.resolvedPort !== this.wsPort) {
            writeWsFallbackPort(this.userDataPath, transport.resolvedPort)
          } else if (transport.persistedFallbackFailed) {
            clearWsFallbackPort(this.userDataPath)
          }
          activeTransports.push(transport)
          transportsMeta.push({ kind: 'websocket', endpoint })
          if (
            this.enableP2P &&
            this.p2pKeypair &&
            hasPairedP2PMobileDevice(pairingIdentity.deviceRegistry)
          ) {
            void this.ensureP2PTransportStarted().catch((p2pError) => {
              console.warn('[runtime] Failed to start Holepunch P2P transport:', p2pError)
            })
          }
        } catch (error) {
          // WS is supplementary; keep Unix transport serving if it fails.
          console.error('[runtime] Failed to start WebSocket transport:', error)
          this.mobileSocketWiring?.dispose()
          this.mobileSocketWiring = null
          if (error instanceof PinnedPortUnavailableError) {
            await socketTransport.stop().catch(() => {})
            throw error
          }
        }
      }
    }

    // Set live endpoint/token before metadata publication.
    this.activeTransports = activeTransports
    this.transports = transportsMeta

    try {
      this.writeMetadata()
    } catch (error) {
      // Without metadata CLI cannot discover runtime; close transports rather than serve invisibly.
      this.activeTransports = []
      this.transports = []
      await Promise.all(activeTransports.map((t) => t.stop().catch(() => {}))).catch(() => {})
      throw error
    }

    this.watchMetadataOwnership()
  }

  // Default to loopback until explicit network pairing or a connected network-reach grant; local-only browser grants must never trigger reconnect exposure (STA-2370).
  protected resolveInitialWebSocketBindHost(): string {
    if (this.pinnedBindHost) {
      return this.pinnedBindHost
    }
    if (this.exposeNetworkByDefault) {
      return WS_BIND_HOST_ALL_INTERFACES
    }
    const hasConnectedNetworkDevice =
      this.deviceRegistry
        ?.listDevices()
        .some((device) => device.lastSeenAt > 0 && device.pairingReach !== 'this-computer') ?? false
    return hasConnectedNetworkDevice ? WS_BIND_HOST_ALL_INTERFACES : WS_BIND_HOST_LOOPBACK
  }

  // Share WS construction/wiring between startup and pairing-time rebind.
  protected async startWebSocketTransport(options: {
    host: string
    port: number
    preferPinnedPort: boolean
    requirePinnedPort?: boolean
    fallbackPort?: number
  }): Promise<{ transport: WebSocketTransport; endpoint: string }> {
    const deviceRegistry = this.deviceRegistry
    const e2eeKeypair = this.e2eeKeypair
    if (!deviceRegistry || !e2eeKeypair) {
      throw new Error('WebSocket transport requires an initialized pairing identity')
    }
    const wsTransport = new WebSocketTransport({
      host: options.host,
      port: options.port,
      staticRoot: this.webClientRoot,
      ...this.webSocketSourceGuardOption(),
      ...(options.fallbackPort !== undefined ? { fallbackPort: options.fallbackPort } : {}),
      ...(options.preferPinnedPort ? { preferPinnedPort: true } : {}),
      ...(options.requirePinnedPort ? { requirePinnedPort: true } : {}),
      fallbackLadder: wsFallbackPortLadder(this.wsPort)
    })
    const mobileSocketWiring = this.ensureMobileSocketWiring(deviceRegistry, e2eeKeypair)
    this.detachWebSocketWiring = mobileSocketWiring.attachTransport(wsTransport, (ws) =>
      wsTransport.peerSourceOf(ws)
    )

    try {
      await wsTransport.start()
    } catch (error) {
      // Detach listeners that failed to bind so session wiring never retains dead revocation targets.
      this.detachWebSocketWiring?.()
      this.detachWebSocketWiring = null
      throw error
    }
    this.wsBoundHost = options.host
    return {
      transport: wsTransport,
      endpoint: formatWsEndpoint(options.host, wsTransport.resolvedPort)
    }
  }

  // Direct/relay sockets share session wiring captured by brokers; swap transports within it during rebind or relay identity/binary/revocation state is lost.
  protected ensureMobileSocketWiring(
    deviceRegistry: DeviceRegistry,
    e2eeKeypair: E2EEKeypair
  ): MobileSocketWiring {
    if (this.mobileSocketWiring) {
      return this.mobileSocketWiring
    }
    // Allow one re-pair notification per session, including across rebinds.
    this.unpairedDeviceAuthThrottle = new UnpairedDeviceAuthThrottle({
      onTrigger: () => this.onUnpairedDeviceAuthFailure?.()
    })
    const connectionLog = this.startClientConnectionLog()
    const mobileSocketWiring = createRuntimeMobileSocketWiring({
      runtime: this.runtime,
      deviceRegistry,
      e2eeKeypair,
      onRecordConnection: (event, socket) => connectionLog.record(event, socket),
      onAuthenticatedDirectSource: (sourceClass) =>
        this.authenticatedSourceRecorder.note(sourceClass),
      onDemandStateChanged: () => this.mobileRelayPairingProvider?.onDemandStateChanged?.(),
      onClosePhoneConnection: (connectionId) =>
        this.mobileDesktopRelay?.closePhoneConnection(connectionId),
      onDeleteBinaryConnection: (connectionId) =>
        this.binaryMessageRouter.deleteConnection(connectionId),
      onForgetDeclaredDesktopClient: (connectionId) =>
        this.declaredDesktopClients.forget(connectionId),
      onUnpairedAuthFailure: () => this.unpairedDeviceAuthThrottle?.recordFailure(),
      trackSocketRequest: this.trackSocketRequest.bind(this),
      handleWebSocketMessage: this.handleWebSocketMessage.bind(this),
      handleWebSocketBinaryMessage: this.handleWebSocketBinaryMessage.bind(this),
      noteRemoteRuntimeClientReady: this.noteRemoteRuntimeClientReady.bind(this),
      abortWebSocketDispatches: this.abortWebSocketDispatches.bind(this)
    })
    this.mobileSocketWiring = mobileSocketWiring
    return mobileSocketWiring
  }

  getP2PPublicKey(): string | null {
    return this.p2pKeypair?.publicKeyB64 ?? null
  }

  protected ensureP2PTransportStarted(): Promise<HyperDHTTransport | null> {
    if (!this.enableP2P || !this.p2pKeypair || this.stopping) {
      return Promise.resolve(null)
    }
    if (this.p2pTransport?.isListening) {
      return Promise.resolve(this.p2pTransport)
    }
    if (this.p2pStartPromise) {
      return this.p2pStartPromise
    }
    const { deviceRegistry, e2eeKeypair, p2pKeypair } = this
    if (!deviceRegistry || !e2eeKeypair) {
      return Promise.resolve(null)
    }
    const startPromise = startRuntimeP2PTransport({
      keypair: p2pKeypair,
      bootstrap: this.p2pBootstrap,
      userDataPath: this.userDataPath,
      isCandidateFenced: () => this.candidateFenced,
      isStopping: () => this.stopping,
      mobileSocketWiring: this.ensureMobileSocketWiring(deviceRegistry, e2eeKeypair)
    })
      .then((started) => {
        if (!started) {
          return null
        }
        this.detachP2PWiring = started.detach
        this.p2pTransport = started.transport
        this.activeTransports.push(started.transport)
        return started.transport
      })
      .finally(() => {
        if (this.p2pStartPromise === startPromise) {
          this.p2pStartPromise = null
        }
      })
    this.p2pStartPromise = startPromise
    return startPromise
  }
}
