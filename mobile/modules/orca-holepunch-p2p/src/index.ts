import { requireOptionalNativeModule } from 'expo-modules-core'

export type NativeP2PEvent = {
  type: 'open' | 'text' | 'binary' | 'close' | 'error'
  connId: number
  data?: string
  code?: number
  reason?: string
}

export type NativeHolepunchP2PModule = {
  isAvailable(): boolean
  dial(connId: number, peerPublicKeyB64: string): void
  sendText(connId: number, text: string): void
  sendBinaryBase64(connId: number, base64: string): void
  close(connId: number, code: number, reason: string): void
  destroy(connId: number): void
  networkChanged(): void
  addListener(
    eventName: 'onP2pEvent',
    listener: (event: NativeP2PEvent) => void
  ): { remove(): void }
}

export const OrcaHolepunchP2p =
  requireOptionalNativeModule<NativeHolepunchP2PModule>('OrcaHolepunchP2p')
