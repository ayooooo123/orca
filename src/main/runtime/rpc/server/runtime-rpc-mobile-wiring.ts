import type { WebSocket } from 'ws'
import { AGENT_LAUNCH_RUNTIME_CAPABILITY } from '../../../../shared/agent-launch/contracts/agent-launch-runtime-capability'
import { ORCA_LAYOUT_OWNER_IS_MAIN } from '../../../../shared/workspace-layout/layout-owner-switch'
import { placeUnshownLiveTerminalsBestEffort } from '../../terminal/adoption/unshown-live-terminal-placement'
import type { OrcaRuntimeService } from '../../orca-runtime'
import { MobileSocketWiring, type AuthenticatedMobileSocket } from '../mobile/mobile-socket-wiring'
import type { RpcBinarySender } from '../transports/rpc-binary-sender'
import type { DirectSocketSource, WebSocketTransport } from '../transports/websocket/ws-transport'
import type { DeviceRegistry } from './pairing/device-registry'
import type { E2EEKeypair } from './pairing/e2ee-keypair'

export function createRuntimeMobileSocketWiring(args: {
  runtime: OrcaRuntimeService
  deviceRegistry: DeviceRegistry
  e2eeKeypair: E2EEKeypair
  onRecordConnection: (
    event: 'connected' | 'disconnected',
    socket: AuthenticatedMobileSocket
  ) => void
  onAuthenticatedDirectSource: (sourceClass: DirectSocketSource['sourceClass']) => void
  onDemandStateChanged: () => void
  onClosePhoneConnection: (connectionId: string) => void
  onDeleteBinaryConnection: (connectionId: string) => void
  onForgetDeclaredDesktopClient: (connectionId: string) => void
  onUnpairedAuthFailure: () => void
  trackSocketRequest: (
    socket: AuthenticatedMobileSocket,
    plaintext: string,
    reply: (response: string) => void,
    run: () => Promise<void>
  ) => Promise<void>
  handleWebSocketMessage: (
    plaintext: string,
    reply: (response: string) => void,
    sendBinary: RpcBinarySender,
    wsTransport: WebSocketTransport | undefined,
    ws: WebSocket,
    deviceToken: string | null,
    socket: AuthenticatedMobileSocket
  ) => Promise<void>
  handleWebSocketBinaryMessage: (bytes: Uint8Array<ArrayBufferLike>, ws: WebSocket) => void
  noteRemoteRuntimeClientReady: (socket: AuthenticatedMobileSocket) => void
  abortWebSocketDispatches: (ws: WebSocket) => void
}): MobileSocketWiring {
  return new MobileSocketWiring({
    deviceRegistry: args.deviceRegistry,
    e2eeKeypair: args.e2eeKeypair,
    onText: (socket, plaintext, reply, sendBinary) => {
      void args.trackSocketRequest(socket, plaintext, reply, () =>
        args.handleWebSocketMessage(
          plaintext,
          reply,
          sendBinary,
          undefined,
          socket.ws,
          socket.device.deviceToken ?? null,
          socket
        )
      )
    },
    onBinary: (socket, bytes) => {
      args.handleWebSocketBinaryMessage(bytes, socket.ws)
    },
    onReady: (socket) => {
      args.onRecordConnection('connected', socket)
      if (socket.transport.transport === 'direct') {
        args.onAuthenticatedDirectSource(socket.transport.sourceClass)
      }
      args.onDemandStateChanged()
      if (socket.clientCapabilities.includes(AGENT_LAUNCH_RUNTIME_CAPABILITY)) {
        args.runtime.noteAgentLaunchClientReady?.()
      }
      // Publish every live host terminal as a tab on attach.
      if (ORCA_LAYOUT_OWNER_IS_MAIN) {
        void placeUnshownLiveTerminalsBestEffort(args.runtime)
      }
      // Update capabilities once per socket; only phones send their own later update.
      if (socket.device.scope === 'runtime') {
        args.noteRemoteRuntimeClientReady(socket)
        args.runtime.sidebarFacts?.noteRuntimeClient(socket.connectionId, socket.clientCapabilities)
      }
    },
    onClose: (socket, hasOtherConnections) => {
      if (!socket) {
        return
      }
      args.abortWebSocketDispatches(socket.ws)
      args.onClosePhoneConnection(socket.connectionId)
      // Stream cleanup is socket-scoped; disconnect state spans all transports for that device.
      args.runtime.cleanupSubscriptionsForConnection(socket.connectionId)
      // Optional: runtime stand-ins without staged saves must still close cleanly.
      void args.runtime.stagedFileSaves?.abortConnection(socket.connectionId)
      args.onDeleteBinaryConnection(socket.connectionId)
      args.onForgetDeclaredDesktopClient(socket.connectionId)
      args.onRecordConnection('disconnected', socket)
      if (!hasOtherConnections) {
        args.runtime.onClientDisconnected(socket.device.clientId)
      }
    },
    // Relay handles authorization upstream; direct and P2P failures prompt local re-pairing.
    onUnpairedDeviceAuthFailure: (metadata) => {
      if (metadata.transport === 'direct' || metadata.transport === 'p2p') {
        args.onUnpairedAuthFailure()
      }
    }
  })
}
