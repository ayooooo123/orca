declare module 'compact-encoding' {
  export type CompactEncodingState = {
    buffer: Uint8Array | null
    start: number
    end: number
  }

  export type CompactEncodingCodec<T> = {
    preencode(state: CompactEncodingState, value: T): void
    encode(state: CompactEncodingState, value: T): void
    decode(state: CompactEncodingState): T
  }

  export const uint: CompactEncodingCodec<number>
  export const uint16: CompactEncodingCodec<number>
  export const string: CompactEncodingCodec<string>
  export const buffer: CompactEncodingCodec<Uint8Array>
  export const raw: CompactEncodingCodec<Uint8Array>
}

declare module 'protomux' {
  import type { CompactEncodingCodec } from 'compact-encoding'
  import type { Duplex } from 'node:stream'

  export type ProtomuxMessage<T> = {
    send(value: T): void
  }

  export type ProtomuxChannelMessageSpec<T> = {
    encoding: CompactEncodingCodec<T>
    onmessage?: (value: T) => void
  }

  export type ProtomuxChannel = {
    opened: boolean
    closed: boolean
    destroyed: boolean
    messages: ProtomuxMessage<unknown>[]
    open(handshake?: unknown): void
    close(): void
    addMessage<T>(spec: ProtomuxChannelMessageSpec<T>): ProtomuxMessage<T>
  }

  export default class Protomux {
    stream: Duplex
    static from(stream: Duplex): Protomux
    createChannel(options: {
      protocol: string
      id?: Uint8Array | null
      unique?: boolean
      handshake?: CompactEncodingCodec<unknown> | null
      onopen?: (handshake: unknown) => void
      onclose?: () => void
      ondestroy?: () => void
    }): ProtomuxChannel | null
    pair(
      options: { protocol: string; id?: Uint8Array | null },
      notify: (id: Uint8Array | null) => void
    ): void
    cork(): void
    uncork(): void
    destroy(error?: Error): void
  }
}
