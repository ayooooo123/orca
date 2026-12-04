import { latchHostToE2EEV2 } from '../encryption/e2ee-v2-host-latch'
import { MobileE2EEV2ClientSession } from '../encryption/mobile-e2ee-v2-client-session'
import {
  MobileE2EEAuthenticationError,
  MobileE2EEV2PhysicalChannel
} from '../encryption/mobile-e2ee-v2-physical-channel'
import { websocketPayloadToUint8 } from '../encryption/websocket-payload-bytes'
import { bareP2PBridge } from './bare-p2p-bridge'
import type { P2PBridge, P2PBridgeSocket } from './bare-p2p-bridge-types'

export type MobileP2PE2eeLinkOptions = {
  peerPublicKeyB64: string
  deviceToken: string
  desktopPublicKeyB64: string
  onAuthenticated: () => void
  onText: (plaintext: string) => void
  onBinary: (plaintext: Uint8Array) => void
  onOpen?: () => void
  onError: (error: Error) => void
  bridge?: P2PBridge
}

/**
 * Runs Orca E2EE v2 directly over a Holepunch HyperDHT Noise+UDX framed stream.
 * Binds `p2pPeerKeyB64` into the E2EE v2 transcript so the outer Noise identity and inner E2EE session are cryptographically tied.
 */
export class MobileP2PE2eeLink {
  private readonly options: MobileP2PE2eeLinkOptions
  private readonly socket: P2PBridgeSocket
  private readonly channel: MobileE2EEV2PhysicalChannel
  private closed = false

  constructor(options: MobileP2PE2eeLinkOptions) {
    this.options = options
    const session = MobileE2EEV2ClientSession.create({
      desktopPublicKeyB64: options.desktopPublicKeyB64,
      transport: 'p2p',
      p2pPeerKeyB64: options.peerPublicKeyB64
    })
    const bridge = options.bridge ?? bareP2PBridge
    let channelRef: MobileE2EEV2PhysicalChannel | null = null
    this.socket = bridge.dial(options.peerPublicKeyB64, {
      onOpen: () => {
        if (this.closed) {
          return
        }
        this.options.onOpen?.()
        channelRef?.start()
      },
      onText: (text) => {
        if (!this.closed) {
          void channelRef?.handleMessage(text)
        }
      },
      onBinary: (bytes) => {
        if (!this.closed) {
          void channelRef?.handleMessage(bytes)
        }
      },
      onError: (message) => {
        this.fail(new Error(message))
      },
      onClose: (code, reason) => {
        if (code === 4001) {
          this.fail(new MobileE2EEAuthenticationError())
          return
        }
        this.fail(new Error(reason ? `P2P closed (${code}): ${reason}` : `P2P closed (${code})`))
      }
    })
    this.channel = new MobileE2EEV2PhysicalChannel({
      session,
      socket: this.socket,
      deviceToken: options.deviceToken,
      decodeBinary: websocketPayloadToUint8,
      onAuthenticated: () => {
        latchHostToE2EEV2(options.desktopPublicKeyB64)
        options.onAuthenticated()
      },
      onText: options.onText,
      onBinary: options.onBinary,
      onError: (error) => this.fail(error)
    })
    channelRef = this.channel
  }

  sendText(plaintext: string): boolean {
    return !this.closed && this.channel.sendText(plaintext)
  }

  sendBinary(plaintext: Uint8Array): boolean {
    return !this.closed && this.channel.sendBinary(plaintext)
  }

  close(): void {
    if (this.closed) {
      return
    }
    this.closed = true
    this.channel.dispose()
    this.socket.close(1000, 'client closed')
  }

  private fail(error: Error): void {
    if (this.closed) {
      return
    }
    this.closed = true
    this.channel.dispose()
    this.socket.destroy()
    this.options.onError(error)
  }
}
