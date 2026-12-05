import type { CompactEncodingCodec, CompactEncodingState } from 'compact-encoding'
import c from 'compact-encoding'

export const ORCA_P2P_PROTOMUX_PROTOCOL = 'orca/p2p/v1'
export const ORCA_P2P_PROTOMUX_VERSION = 1

export const P2P_PROTOMUX_MAX_CONTROL_BYTES = 16
export const P2P_PROTOMUX_MAX_CLOSE_REASON_BYTES = 123
export const P2P_PROTOMUX_MAX_RELAY_HINTS = 16
export const P2P_PROTOMUX_MAX_HOST_BYTES = 128

export type P2PCloseMessage = {
  code: number
  reason: string
}

export type P2PRelayHint = {
  host: string
  port: number
}

const TEXT_ENCODER = new TextEncoder()
const TEXT_DECODER = new TextDecoder()

export function createBoundedBufferCodec(maxBytes: number): CompactEncodingCodec<Uint8Array> {
  return {
    preencode(state: CompactEncodingState, value: Uint8Array): void {
      c.buffer.preencode(state, value)
    },
    encode(state: CompactEncodingState, value: Uint8Array): void {
      c.buffer.encode(state, value)
    },
    decode(state: CompactEncodingState): Uint8Array {
      const length = c.uint.decode(state)
      if (length > maxBytes) {
        throw new Error('P2P frame exceeds maximum size')
      }
      const start = state.start
      const end = start + length
      if (!state.buffer || end > state.end) {
        throw new Error('Truncated P2P binary frame')
      }
      state.start = end
      return state.buffer.subarray(start, end)
    }
  }
}

export function createBoundedStringCodec(maxBytes: number): CompactEncodingCodec<string> {
  const bufferCodec = createBoundedBufferCodec(maxBytes)
  return {
    preencode(state: CompactEncodingState, value: string): void {
      const bytes = TEXT_ENCODER.encode(value)
      bufferCodec.preencode(state, bytes)
    },
    encode(state: CompactEncodingState, value: string): void {
      const bytes = TEXT_ENCODER.encode(value)
      bufferCodec.encode(state, bytes)
    },
    decode(state: CompactEncodingState): string {
      return TEXT_DECODER.decode(bufferCodec.decode(state))
    }
  }
}

function clipCloseReasonBytes(reason: string): Uint8Array {
  const bytes = TEXT_ENCODER.encode(reason)
  return bytes.byteLength > P2P_PROTOMUX_MAX_CLOSE_REASON_BYTES
    ? bytes.subarray(0, P2P_PROTOMUX_MAX_CLOSE_REASON_BYTES)
    : bytes
}

export function createCloseMessageCodec(): CompactEncodingCodec<P2PCloseMessage> {
  const reasonBytesCodec = createBoundedBufferCodec(P2P_PROTOMUX_MAX_CLOSE_REASON_BYTES)
  return {
    preencode(state: CompactEncodingState, value: P2PCloseMessage): void {
      c.uint16.preencode(state, value.code)
      reasonBytesCodec.preencode(state, clipCloseReasonBytes(value.reason))
    },
    encode(state: CompactEncodingState, value: P2PCloseMessage): void {
      const normalizedCode =
        Number.isInteger(value.code) && value.code >= 0 && value.code <= 0xffff ? value.code : 1000
      c.uint16.encode(state, normalizedCode)
      reasonBytesCodec.encode(state, clipCloseReasonBytes(value.reason))
    },
    decode(state: CompactEncodingState): P2PCloseMessage {
      const code = c.uint16.decode(state)
      const reason = TEXT_DECODER.decode(reasonBytesCodec.decode(state))
      return { code, reason }
    }
  }
}

export function createRelayHintsCodec(): CompactEncodingCodec<readonly P2PRelayHint[]> {
  const hostCodec = createBoundedStringCodec(P2P_PROTOMUX_MAX_HOST_BYTES)
  return {
    preencode(state: CompactEncodingState, value: readonly P2PRelayHint[]): void {
      const count = Math.min(value.length, P2P_PROTOMUX_MAX_RELAY_HINTS)
      c.uint.preencode(state, count)
      for (let i = 0; i < count; i++) {
        hostCodec.preencode(state, value[i]!.host)
        c.uint16.preencode(state, value[i]!.port)
      }
    },
    encode(state: CompactEncodingState, value: readonly P2PRelayHint[]): void {
      const count = Math.min(value.length, P2P_PROTOMUX_MAX_RELAY_HINTS)
      c.uint.encode(state, count)
      for (let i = 0; i < count; i++) {
        hostCodec.encode(state, value[i]!.host)
        c.uint16.encode(state, value[i]!.port)
      }
    },
    decode(state: CompactEncodingState): P2PRelayHint[] {
      const count = c.uint.decode(state)
      if (count > P2P_PROTOMUX_MAX_RELAY_HINTS) {
        throw new Error('P2P relay hints count exceeds limit')
      }
      const out: P2PRelayHint[] = []
      for (let i = 0; i < count; i++) {
        const host = hostCodec.decode(state)
        const port = c.uint16.decode(state)
        if (host.length > 0 && port > 0 && port <= 0xffff) {
          out.push({ host, port })
        }
      }
      return out
    }
  }
}
