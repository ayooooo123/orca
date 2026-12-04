declare module 'hyperdht' {
  import type { Duplex } from 'node:stream'

  export type HyperDHTKeyPair = {
    publicKey: Uint8Array
    secretKey: Uint8Array
  }

  export type HyperDHTStream = Duplex & {
    remotePublicKey?: Uint8Array
  }

  export type HyperDHTServer = {
    listen(keyPair: {
      publicKey: Buffer | Uint8Array
      secretKey: Buffer | Uint8Array
    }): Promise<void>
    close(): Promise<void>
  }

  export default class HyperDHT {
    constructor(options?: { bootstrap?: readonly string[]; ephemeral?: boolean; port?: number })
    static keyPair(seed?: Uint8Array | Buffer): HyperDHTKeyPair
    ready(): Promise<void>
    address(): { host: string; family: number; port: number }
    createServer(
      options: {
        firewall?: (
          remotePublicKey: Uint8Array,
          remoteHandshakePayload: unknown,
          addr: unknown
        ) => boolean
      },
      onConnection: (conn: HyperDHTStream) => void
    ): HyperDHTServer
    connect(remotePublicKey: Uint8Array | Buffer): HyperDHTStream
    refresh(): void
    destroy(): Promise<void>
  }
}
