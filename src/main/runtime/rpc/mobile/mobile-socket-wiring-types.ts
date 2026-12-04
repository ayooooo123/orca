import type { WebSocket } from 'ws'
import type { RuntimeCapability } from '../../../../shared/remote-runtime/protocol/protocol-version'
import type { RuntimeClientCapabilities } from '../callers/runtime-client-capabilities'
import type { E2EEAuthenticatedDevice } from '../server/mobile-e2ee-authenticated-device'
import type { DirectSocketSource } from '../transports/websocket/ws-transport'

export type MobileSocketPayload = string | Uint8Array<ArrayBufferLike>

export type MobileSocketTransportMetadata =
  | DirectSocketSource
  | {
      transport: 'relay'
      relayHostId: string
      relayDeviceId: string
      basisConnId: string
      credentialKind: 'invite' | 'resume'
    }
  | {
      transport: 'p2p'
      remotePeerKeyHex: string
      localPeerKeyB64: string
    }

export type MobileSocketTransport = {
  onMessage(
    handler: (
      message: MobileSocketPayload,
      reply: (response: string) => void,
      ws: WebSocket
    ) => void
  ): void
  onConnectionClose(
    handler: (clientId: string | null, ws: WebSocket, hasOtherConnections: boolean) => void
  ): void
  setClientId(ws: WebSocket, clientId: string): void
  terminateClientConnections(clientId: string): number
}

export type AuthenticatedMobileSocket = {
  ws: WebSocket
  connectionId: string
  device: E2EEAuthenticatedDevice
  // Why: a device-key registration proves possession over this exact connection.
  transcriptHashB64: string | null
  clientCapabilities: readonly RuntimeCapability[]
  capabilitySource?: RuntimeClientCapabilities
  transport: MobileSocketTransportMetadata
}
