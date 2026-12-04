/* global Bare, BareKit */
const b4a = require('b4a')
const HyperDHT = require('hyperdht')

const IPC_HEADER_BYTES = 9
const P2P_HEADER_BYTES = 5
const MAX_INBOUND_FRAME_BYTES = 8 * 1024 * 1024 + 64
const MAX_CONTROL_PAYLOAD_BYTES = 16
const MAX_CLOSE_PAYLOAD_BYTES = 125

const OP_DIAL = 0x01
const OP_SEND_TEXT = 0x02
const OP_SEND_BINARY = 0x03
const OP_CLOSE = 0x04
const OP_DESTROY = 0x05
const OP_NETWORK_CHANGED = 0x06

const EVT_OPEN = 0x11
const EVT_TEXT = 0x12
const EVT_BINARY = 0x13
const EVT_CLOSE = 0x14
const EVT_ERROR = 0x15

const FRAME_TEXT = 0x01
const FRAME_BINARY = 0x02
const FRAME_PING = 0x03
const FRAME_PONG = 0x04
const FRAME_CLOSE = 0x05

const ipc = (typeof Bare !== 'undefined' && Bare.IPC) || BareKit.IPC
const dht = new HyperDHT()
const connections = new Map()

function sendIpc(op, connId, payload) {
  const body = payload ? b4a.from(payload) : b4a.alloc(0)
  const frame = b4a.allocUnsafe(IPC_HEADER_BYTES + body.byteLength)
  frame[0] = op
  b4a.writeUInt32BE(frame, connId >>> 0, 1)
  b4a.writeUInt32BE(frame, body.byteLength >>> 0, 5)
  if (body.byteLength > 0) {
    b4a.copy(body, frame, IPC_HEADER_BYTES)
  }
  ipc.write(frame)
}

function encodeP2PFrame(type, payload) {
  const body = payload ? b4a.from(payload) : b4a.alloc(0)
  const out = b4a.allocUnsafe(P2P_HEADER_BYTES + body.byteLength)
  out[0] = type
  b4a.writeUInt32BE(out, body.byteLength >>> 0, 1)
  if (body.byteLength > 0) {
    b4a.copy(body, out, P2P_HEADER_BYTES)
  }
  return out
}

function encodeClosePayload(code, reasonBytes) {
  const clipped =
    reasonBytes.byteLength > MAX_CLOSE_PAYLOAD_BYTES - 2
      ? reasonBytes.subarray(0, MAX_CLOSE_PAYLOAD_BYTES - 2)
      : reasonBytes
  const payload = b4a.allocUnsafe(2 + clipped.byteLength)
  payload[0] = (code >>> 8) & 0xff
  payload[1] = code & 0xff
  if (clipped.byteLength > 0) {
    b4a.copy(clipped, payload, 2)
  }
  return payload
}

function createFrameDecoder(handlers) {
  const header = b4a.alloc(P2P_HEADER_BYTES)
  let headerOffset = 0
  let frameType = null
  let payload = null
  let payloadOffset = 0
  let failed = false

  function limitFor(type) {
    if (type === FRAME_TEXT || type === FRAME_BINARY) {
      return MAX_INBOUND_FRAME_BYTES
    }
    if (type === FRAME_PING || type === FRAME_PONG) {
      return MAX_CONTROL_PAYLOAD_BYTES
    }
    if (type === FRAME_CLOSE) {
      return MAX_CLOSE_PAYLOAD_BYTES
    }
    return null
  }

  function emitComplete() {
    const type = frameType
    const body = payload
    frameType = null
    payload = null
    payloadOffset = 0
    if (type === FRAME_TEXT) {
      handlers.onText(body)
    } else if (type === FRAME_BINARY) {
      handlers.onBinary(body)
    } else if (type === FRAME_PING) {
      handlers.onPing(body)
    } else if (type === FRAME_CLOSE) {
      handlers.onClose(body)
    }
  }

  return function push(chunk) {
    if (failed || !chunk || chunk.byteLength === 0) {
      return
    }
    let offset = 0
    while (offset < chunk.byteLength && !failed) {
      if (frameType === null) {
        const take = Math.min(P2P_HEADER_BYTES - headerOffset, chunk.byteLength - offset)
        b4a.copy(chunk, header, headerOffset, offset, offset + take)
        headerOffset += take
        offset += take
        if (headerOffset < P2P_HEADER_BYTES) {
          return
        }
        const type = header[0]
        const len = b4a.readUInt32BE(header, 1)
        const limit = limitFor(type)
        if (limit === null || len > limit || (type === FRAME_CLOSE && len < 2)) {
          failed = true
          handlers.onError(len > (limit || 0) ? 1009 : 1002, 'P2P framing error')
          return
        }
        frameType = type
        payload = b4a.allocUnsafe(len)
        payloadOffset = 0
        headerOffset = 0
        if (len === 0) {
          emitComplete()
        }
        continue
      }
      const take = Math.min(payload.byteLength - payloadOffset, chunk.byteLength - offset)
      b4a.copy(chunk, payload, payloadOffset, offset, offset + take)
      payloadOffset += take
      offset += take
      if (payloadOffset === payload.byteLength) {
        emitComplete()
      }
    }
  }
}

function handleDial(connId, peerKeyBytes) {
  if (peerKeyBytes.byteLength !== 32) {
    sendIpc(EVT_ERROR, connId, b4a.from('Invalid 32-byte peer key'))
    sendIpc(EVT_CLOSE, connId, encodeClosePayload(1002, b4a.from('Invalid peer key')))
    return
  }
  const stream = dht.connect(peerKeyBytes)
  const state = { stream, closed: false, lastClosePayload: null }
  connections.set(connId, state)

  function finish(closePayload) {
    if (state.closed) {
      return
    }
    state.closed = true
    connections.delete(connId)
    sendIpc(
      EVT_CLOSE,
      connId,
      closePayload || state.lastClosePayload || encodeClosePayload(1006, b4a.alloc(0))
    )
  }

  const pushFrame = createFrameDecoder({
    onText: (body) => {
      if (!state.closed) {
        sendIpc(EVT_TEXT, connId, body)
      }
    },
    onBinary: (body) => {
      if (!state.closed) {
        sendIpc(EVT_BINARY, connId, body)
      }
    },
    onPing: (body) => {
      if (!state.closed && !stream.destroyed) {
        stream.write(encodeP2PFrame(FRAME_PONG, body))
      }
    },
    onClose: (body) => {
      state.lastClosePayload = body
      if (!stream.destroyed) {
        try {
          stream.end()
        } catch {}
      }
      finish(body)
    },
    onError: (code, reason) => {
      const payload = encodeClosePayload(code, b4a.from(reason))
      state.lastClosePayload = payload
      stream.destroy()
      finish(payload)
    }
  })

  stream.on('open', () => {
    if (!state.closed) {
      sendIpc(EVT_OPEN, connId, b4a.alloc(0))
    }
  })
  stream.on('data', (chunk) => {
    pushFrame(b4a.from(chunk))
  })
  stream.on('error', (err) => {
    if (!state.closed) {
      sendIpc(EVT_ERROR, connId, b4a.from((err && err.message) || 'HyperDHT stream error'))
    }
  })
  stream.on('close', () => {
    finish()
  })
}

let ipcBuf = b4a.alloc(0)
ipc.on('data', (chunk) => {
  ipcBuf = ipcBuf.byteLength > 0 ? b4a.concat([ipcBuf, b4a.from(chunk)]) : b4a.from(chunk)
  let offset = 0
  while (ipcBuf.byteLength - offset >= IPC_HEADER_BYTES) {
    const op = ipcBuf[offset]
    const connId = b4a.readUInt32BE(ipcBuf, offset + 1)
    const len = b4a.readUInt32BE(ipcBuf, offset + 5)
    if (ipcBuf.byteLength - offset < IPC_HEADER_BYTES + len) {
      break
    }
    const payload = ipcBuf.subarray(offset + IPC_HEADER_BYTES, offset + IPC_HEADER_BYTES + len)
    offset += IPC_HEADER_BYTES + len
    dispatchCommand(op, connId, payload)
  }
  ipcBuf = offset > 0 ? ipcBuf.subarray(offset) : ipcBuf
})

function dispatchCommand(op, connId, payload) {
  if (op === OP_DIAL) {
    handleDial(connId, payload)
    return
  }
  if (op === OP_NETWORK_CHANGED) {
    try {
      dht.refresh()
    } catch {}
    return
  }
  const state = connections.get(connId)
  if (!state || state.closed) {
    return
  }
  if (op === OP_SEND_TEXT) {
    state.stream.write(encodeP2PFrame(FRAME_TEXT, payload))
  } else if (op === OP_SEND_BINARY) {
    state.stream.write(encodeP2PFrame(FRAME_BINARY, payload))
  } else if (op === OP_CLOSE) {
    state.closed = true
    connections.delete(connId)
    try {
      state.stream.write(encodeP2PFrame(FRAME_CLOSE, payload))
      state.stream.end()
    } catch {
      state.stream.destroy()
    }
  } else if (op === OP_DESTROY) {
    state.closed = true
    connections.delete(connId)
    state.stream.destroy()
  }
}
