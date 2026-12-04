// Zero-dependency length-prefixed framing codec over a reliable duplex byte stream (HyperDHT SecretStream).
// Runs identically in Node/Electron, Bare worklets, React Native/Hermes, and web builds.

export const P2P_FRAME_HEADER_BYTES = 5
export const P2P_MAX_CONTROL_PAYLOAD_BYTES = 16
export const P2P_MAX_CLOSE_PAYLOAD_BYTES = 125

export const P2P_FRAME_TYPE = {
  TEXT: 0x01,
  BINARY: 0x02,
  PING: 0x03,
  PONG: 0x04,
  CLOSE: 0x05
} as const

export type P2PFrameType = (typeof P2P_FRAME_TYPE)[keyof typeof P2P_FRAME_TYPE]

const TEXT_ENCODER = new TextEncoder()
const TEXT_DECODER = new TextDecoder()

export function encodeP2PFrame(type: P2PFrameType, payload: Uint8Array): Uint8Array {
  const out = new Uint8Array(P2P_FRAME_HEADER_BYTES + payload.byteLength)
  out[0] = type
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength)
  view.setUint32(1, payload.byteLength, false)
  if (payload.byteLength > 0) {
    out.set(payload, P2P_FRAME_HEADER_BYTES)
  }
  return out
}

export function encodeP2PTextFrame(text: string): Uint8Array {
  return encodeP2PFrame(P2P_FRAME_TYPE.TEXT, TEXT_ENCODER.encode(text))
}

export function encodeP2PBinaryFrame(bytes: Uint8Array): Uint8Array {
  return encodeP2PFrame(P2P_FRAME_TYPE.BINARY, bytes)
}

export function encodeP2PPingFrame(payload: Uint8Array = new Uint8Array(0)): Uint8Array {
  const bounded =
    payload.byteLength > P2P_MAX_CONTROL_PAYLOAD_BYTES
      ? payload.subarray(0, P2P_MAX_CONTROL_PAYLOAD_BYTES)
      : payload
  return encodeP2PFrame(P2P_FRAME_TYPE.PING, bounded)
}

export function encodeP2PPongFrame(payload: Uint8Array = new Uint8Array(0)): Uint8Array {
  const bounded =
    payload.byteLength > P2P_MAX_CONTROL_PAYLOAD_BYTES
      ? payload.subarray(0, P2P_MAX_CONTROL_PAYLOAD_BYTES)
      : payload
  return encodeP2PFrame(P2P_FRAME_TYPE.PONG, bounded)
}

export function encodeP2PCloseFrame(code = 1000, reason = ''): Uint8Array {
  const normalizedCode = Number.isInteger(code) && code >= 0 && code <= 0xffff ? code : 1000
  const reasonBytes = TEXT_ENCODER.encode(reason)
  const maxReasonBytes = P2P_MAX_CLOSE_PAYLOAD_BYTES - 2
  const clippedReason =
    reasonBytes.byteLength > maxReasonBytes ? reasonBytes.subarray(0, maxReasonBytes) : reasonBytes
  const payload = new Uint8Array(2 + clippedReason.byteLength)
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength)
  view.setUint16(0, normalizedCode, false)
  if (clippedReason.byteLength > 0) {
    payload.set(clippedReason, 2)
  }
  return encodeP2PFrame(P2P_FRAME_TYPE.CLOSE, payload)
}

export function decodeP2PClosePayload(payload: Uint8Array): { code: number; reason: string } {
  if (payload.byteLength < 2) {
    return { code: 1005, reason: '' }
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength)
  const code = view.getUint16(0, false)
  const reason = payload.byteLength > 2 ? TEXT_DECODER.decode(payload.subarray(2)) : ''
  return { code, reason }
}

export type P2PFrameDecoderHandlers = {
  maxInboundBytes: number
  onText: (text: string) => void
  onBinary: (bytes: Uint8Array) => void
  onPing?: (payload: Uint8Array) => void
  onPong?: (payload: Uint8Array) => void
  onClose?: (code: number, reason: string) => void
  onError: (code: number, reason: string) => void
}

export class P2PFrameDecoder {
  private readonly header = new Uint8Array(P2P_FRAME_HEADER_BYTES)
  private headerOffset = 0
  private frameType: number | null = null
  private payload: Uint8Array | null = null
  private payloadOffset = 0
  private failed = false

  constructor(private readonly handlers: P2PFrameDecoderHandlers) {}

  push(chunk: Uint8Array): void {
    if (this.failed || chunk.byteLength === 0) {
      return
    }
    let offset = 0
    while (offset < chunk.byteLength && !this.failed) {
      if (this.frameType === null) {
        const needed = P2P_FRAME_HEADER_BYTES - this.headerOffset
        const take = Math.min(needed, chunk.byteLength - offset)
        this.header.set(chunk.subarray(offset, offset + take), this.headerOffset)
        this.headerOffset += take
        offset += take
        if (this.headerOffset < P2P_FRAME_HEADER_BYTES) {
          return
        }
        const type = this.header[0]!
        const view = new DataView(
          this.header.buffer,
          this.header.byteOffset,
          this.header.byteLength
        )
        const length = view.getUint32(1, false)
        const limit = this.limitForFrameType(type)
        if (limit === null) {
          this.fail(1002, `Unknown P2P frame type: ${type}`)
          return
        }
        if (length > limit) {
          this.fail(1009, 'Message too big')
          return
        }
        if (type === P2P_FRAME_TYPE.CLOSE && length < 2) {
          this.fail(1002, 'Invalid P2P close frame')
          return
        }
        this.frameType = type
        this.payload = new Uint8Array(length)
        this.payloadOffset = 0
        this.headerOffset = 0
        if (length === 0) {
          this.emitCompleteFrame()
        }
        continue
      }

      const target = this.payload!
      const remaining = target.byteLength - this.payloadOffset
      const take = Math.min(remaining, chunk.byteLength - offset)
      target.set(chunk.subarray(offset, offset + take), this.payloadOffset)
      this.payloadOffset += take
      offset += take
      if (this.payloadOffset === target.byteLength) {
        this.emitCompleteFrame()
      }
    }
  }

  private limitForFrameType(type: number): number | null {
    switch (type) {
      case P2P_FRAME_TYPE.TEXT:
      case P2P_FRAME_TYPE.BINARY:
        return this.handlers.maxInboundBytes
      case P2P_FRAME_TYPE.PING:
      case P2P_FRAME_TYPE.PONG:
        return P2P_MAX_CONTROL_PAYLOAD_BYTES
      case P2P_FRAME_TYPE.CLOSE:
        return P2P_MAX_CLOSE_PAYLOAD_BYTES
      default:
        return null
    }
  }

  private emitCompleteFrame(): void {
    const type = this.frameType!
    const payload = this.payload!
    this.frameType = null
    this.payload = null
    this.payloadOffset = 0

    switch (type) {
      case P2P_FRAME_TYPE.TEXT:
        this.handlers.onText(TEXT_DECODER.decode(payload))
        return
      case P2P_FRAME_TYPE.BINARY:
        this.handlers.onBinary(payload)
        return
      case P2P_FRAME_TYPE.PING:
        this.handlers.onPing?.(payload)
        return
      case P2P_FRAME_TYPE.PONG:
        this.handlers.onPong?.(payload)
        return
      case P2P_FRAME_TYPE.CLOSE: {
        const { code, reason } = decodeP2PClosePayload(payload)
        this.handlers.onClose?.(code, reason)
        return
      }
      default:
        this.fail(1002, `Unexpected P2P frame type: ${type}`)
    }
  }

  private fail(code: number, reason: string): void {
    this.failed = true
    this.frameType = null
    this.payload = null
    this.headerOffset = 0
    this.payloadOffset = 0
    this.handlers.onError(code, reason)
  }
}
