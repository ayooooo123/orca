import type { EventEmitter } from 'node:events'
import type { P2PRelayHint } from '../../../../../shared/remote-runtime/p2p/p2p-protomux-codecs'

export type P2PSocketAdapter = EventEmitter & {
  readonly OPEN: number
  readyState: number
  readonly bufferedAmount: number
  send(data: string | Buffer | Uint8Array, options?: { binary?: boolean }): void
  sendPing(payload?: Uint8Array): void
  sendRelayHints?(hints: readonly P2PRelayHint[]): void
  close(code?: number, reason?: string): void
  terminate(): void
}
