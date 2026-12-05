import type { MobileE2EEV2Socket } from '../encryption/mobile-e2ee-v2-physical-channel'

export type P2PSocketEventHandlers = {
  onOpen: () => void
  onText: (text: string) => void
  onBinary: (bytes: Uint8Array) => void
  onClose: (code: number, reason: string) => void
  onError: (message: string) => void
}

export type P2PBridgeSocket = MobileE2EEV2Socket & {
  close: (code?: number, reason?: string) => void
  destroy: () => void
}

export type P2PBridge = {
  isAvailable: () => boolean
  warmup?: () => void
  dial: (peerPublicKeyB64: string, handlers: P2PSocketEventHandlers) => P2PBridgeSocket
  notifyNetworkChanged: () => void
  suspend?: () => void
  resume?: () => void
}
