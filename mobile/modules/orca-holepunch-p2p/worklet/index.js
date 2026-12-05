/* global Bare, BareKit */
const fs = require('fs')
const path = require('path')
const b4a = require('b4a')
const c = require('compact-encoding')
const HyperDHT = require('hyperdht')
const Protomux = require('protomux')

const IPC_HEADER_BYTES = 9
const MAX_INBOUND_FRAME_BYTES = 8 * 1024 * 1024 + 64
const MAX_CONTROL_PAYLOAD_BYTES = 16
const MAX_CLOSE_REASON_BYTES = 123
const MAX_RELAY_HINTS = 16
const MAX_HOST_BYTES = 128
const MAX_CACHED_DHT_NODES = 64
const MAX_CACHED_PEERS = 32

const PROTOMUX_PROTOCOL = 'orca/p2p/v1'
const PROTOMUX_VERSION = 1

const OP_DIAL = 0x01
const OP_SEND_TEXT = 0x02
const OP_SEND_BINARY = 0x03
const OP_CLOSE = 0x04
const OP_DESTROY = 0x05
const OP_NETWORK_CHANGED = 0x06
const OP_WARMUP = 0x07
const OP_SUSPEND = 0x08
const OP_RESUME = 0x09
const OP_SET_RELAY_THROUGH = 0x0a

const EVT_OPEN = 0x11
const EVT_TEXT = 0x12
const EVT_BINARY = 0x13
const EVT_CLOSE = 0x14
const EVT_ERROR = 0x15

const storageDir =
  typeof Bare !== 'undefined' && Array.isArray(Bare.argv) && typeof Bare.argv[0] === 'string'
    ? Bare.argv[0]
    : null
const dhtCachePath = storageDir ? path.join(storageDir, 'orca-p2p-dht-nodes.json') : null
const peerRelaysPath = storageDir ? path.join(storageDir, 'orca-p2p-peer-relays.json') : null

function isValidAddr(entry) {
  return (
    entry &&
    typeof entry === 'object' &&
    typeof entry.host === 'string' &&
    entry.host.length > 0 &&
    entry.host.length <= MAX_HOST_BYTES &&
    typeof entry.port === 'number' &&
    Number.isInteger(entry.port) &&
    entry.port > 0 &&
    entry.port <= 65535
  )
}

function sanitizeAddrs(list, limit) {
  if (!Array.isArray(list)) {
    return []
  }
  const seen = new Set()
  const out = []
  for (const item of list) {
    if (!isValidAddr(item)) {
      continue
    }
    const key = `${item.host}:${item.port}`
    if (seen.has(key)) {
      continue
    }
    seen.add(key)
    out.push({ host: item.host, port: item.port })
    if (out.length >= limit) {
      break
    }
  }
  return out
}

function readJsonFileSafe(filePath) {
  if (!filePath) {
    return null
  }
  try {
    return JSON.parse(fs.readFileSync(filePath, 'utf8'))
  } catch {
    return null
  }
}

function writeJsonFileSafe(filePath, value) {
  if (!filePath) {
    return
  }
  try {
    const tmp = `${filePath}.tmp`
    fs.writeFileSync(tmp, JSON.stringify(value), 'utf8')
    fs.renameSync(tmp, filePath)
  } catch {
    // Best-effort cache persistence.
  }
}

function loadCachedNodes() {
  const parsed = readJsonFileSafe(dhtCachePath)
  if (!parsed || parsed.v !== 1) {
    return []
  }
  return sanitizeAddrs(parsed.nodes, MAX_CACHED_DHT_NODES)
}

function loadPeerRelays() {
  const map = new Map()
  const parsed = readJsonFileSafe(peerRelaysPath)
  if (!parsed || parsed.v !== 1 || !parsed.peers || typeof parsed.peers !== 'object') {
    return map
  }
  for (const [peerHex, addrs] of Object.entries(parsed.peers)) {
    if (!/^[0-9a-f]{64}$/i.test(peerHex)) {
      continue
    }
    const clean = sanitizeAddrs(addrs, MAX_RELAY_HINTS)
    if (clean.length > 0) {
      map.set(peerHex.toLowerCase(), clean)
    }
    if (map.size >= MAX_CACHED_PEERS) {
      break
    }
  }
  return map
}

const peerRelays = loadPeerRelays()
let relayThroughKey = null
let dhtSuspended = false
let lifecycleChain = Promise.resolve()

const ipc = (typeof Bare !== 'undefined' && Bare.IPC) || BareKit.IPC
const initialNodes = loadCachedNodes()
const dht = new HyperDHT(initialNodes.length > 0 ? { nodes: initialNodes } : undefined)
dht.on('error', () => {})
const connections = new Map()
const pendingDials = new Set()
const cancelledDials = new Set()

function saveDhtNodes() {
  try {
    const nodes = sanitizeAddrs(dht.toArray({ limit: MAX_CACHED_DHT_NODES }), MAX_CACHED_DHT_NODES)
    if (nodes.length > 0) {
      writeJsonFileSafe(dhtCachePath, { v: 1, nodes })
    }
  } catch {}
}

function savePeerRelays(peerHex, hints) {
  const clean = sanitizeAddrs(hints, MAX_RELAY_HINTS)
  if (clean.length === 0) {
    return
  }
  const key = peerHex.toLowerCase()
  const existing = peerRelays.get(key)
  if (existing && JSON.stringify(existing) === JSON.stringify(clean)) {
    return
  }
  peerRelays.delete(key)
  peerRelays.set(key, clean)
  while (peerRelays.size > MAX_CACHED_PEERS) {
    const oldest = peerRelays.keys().next().value
    peerRelays.delete(oldest)
  }
  const peers = {}
  for (const [k, v] of peerRelays.entries()) {
    peers[k] = v
  }
  writeJsonFileSafe(peerRelaysPath, { v: 1, peers })
}

dht
  .ready()
  .then(() => saveDhtNodes())
  .catch(() => {})

function createBoundedBufferCodec(maxBytes) {
  return {
    preencode(state, value) {
      c.buffer.preencode(state, value)
    },
    encode(state, value) {
      c.buffer.encode(state, value)
    },
    decode(state) {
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

function createBoundedStringCodec(maxBytes) {
  const bufCodec = createBoundedBufferCodec(maxBytes)
  return {
    preencode(state, value) {
      bufCodec.preencode(state, b4a.from(value, 'utf8'))
    },
    encode(state, value) {
      bufCodec.encode(state, b4a.from(value, 'utf8'))
    },
    decode(state) {
      return b4a.toString(bufCodec.decode(state), 'utf8')
    }
  }
}

function clipReasonBytes(reason) {
  const bytes = b4a.from(reason || '', 'utf8')
  return bytes.byteLength > MAX_CLOSE_REASON_BYTES
    ? bytes.subarray(0, MAX_CLOSE_REASON_BYTES)
    : bytes
}

const textCodec = createBoundedStringCodec(MAX_INBOUND_FRAME_BYTES)
const binaryCodec = createBoundedBufferCodec(MAX_INBOUND_FRAME_BYTES)
const controlCodec = createBoundedBufferCodec(MAX_CONTROL_PAYLOAD_BYTES)
const closeReasonCodec = createBoundedBufferCodec(MAX_CLOSE_REASON_BYTES)
const hostCodec = createBoundedStringCodec(MAX_HOST_BYTES)

const closeCodec = {
  preencode(state, value) {
    c.uint16.preencode(state, value.code)
    closeReasonCodec.preencode(state, clipReasonBytes(value.reason))
  },
  encode(state, value) {
    const code =
      Number.isInteger(value.code) && value.code >= 0 && value.code <= 0xffff ? value.code : 1000
    c.uint16.encode(state, code)
    closeReasonCodec.encode(state, clipReasonBytes(value.reason))
  },
  decode(state) {
    const code = c.uint16.decode(state)
    const reason = b4a.toString(closeReasonCodec.decode(state), 'utf8')
    return { code, reason }
  }
}

const relayHintsCodec = {
  preencode(state, value) {
    const count = Math.min(value.length, MAX_RELAY_HINTS)
    c.uint.preencode(state, count)
    for (let i = 0; i < count; i++) {
      hostCodec.preencode(state, value[i].host)
      c.uint16.preencode(state, value[i].port)
    }
  },
  encode(state, value) {
    const count = Math.min(value.length, MAX_RELAY_HINTS)
    c.uint.encode(state, count)
    for (let i = 0; i < count; i++) {
      hostCodec.encode(state, value[i].host)
      c.uint16.encode(state, value[i].port)
    }
  },
  decode(state) {
    const count = c.uint.decode(state)
    if (count > MAX_RELAY_HINTS) {
      throw new Error('P2P relay hints count exceeds limit')
    }
    const out = []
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

function encodeClosePayload(code, reason) {
  const reasonBytes = clipReasonBytes(reason)
  const payload = b4a.allocUnsafe(2 + reasonBytes.byteLength)
  payload[0] = (code >>> 8) & 0xff
  payload[1] = code & 0xff
  if (reasonBytes.byteLength > 0) {
    b4a.copy(reasonBytes, payload, 2)
  }
  return payload
}

function decodeClosePayload(payload) {
  if (!payload || payload.byteLength < 2) {
    return { code: 1000, reason: '' }
  }
  const code = ((payload[0] << 8) | payload[1]) & 0xffff
  const reason = payload.byteLength > 2 ? b4a.toString(payload.subarray(2), 'utf8') : ''
  return { code, reason }
}

function runLifecycle(task) {
  lifecycleChain = lifecycleChain.then(task, task).catch(() => {})
  return lifecycleChain
}

function handleDial(connId, peerKeyBytes) {
  if (peerKeyBytes.byteLength !== 32) {
    sendIpc(EVT_ERROR, connId, b4a.from('Invalid 32-byte peer key'))
    sendIpc(EVT_CLOSE, connId, encodeClosePayload(1002, 'Invalid peer key'))
    return
  }
  const peerHex = b4a.toString(peerKeyBytes, 'hex')
  const cachedRelays = peerRelays.get(peerHex)
  const connectOpts = {
    reusableSocket: true,
    fastOpen: true,
    localConnection: true,
    ...(cachedRelays && cachedRelays.length > 0 ? { relayAddresses: cachedRelays } : {}),
    ...(relayThroughKey ? { relayThrough: relayThroughKey } : {})
  }

  const startConnect = () => {
    pendingDials.delete(connId)
    if (cancelledDials.delete(connId)) {
      return
    }
    const stream = dht.connect(peerKeyBytes, connectOpts)
    const state = {
      stream,
      channel: null,
      textMsg: null,
      binaryMsg: null,
      closeMsg: null,
      closed: false,
      lastClosePayload: null
    }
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
        closePayload || state.lastClosePayload || encodeClosePayload(1006, '')
      )
    }

    const mux = Protomux.from(stream)
    const channel = mux.createChannel({
      protocol: PROTOMUX_PROTOCOL,
      unique: true,
      handshake: c.uint,
      onclose: () => {
        finish(state.lastClosePayload || encodeClosePayload(1000, ''))
      },
      ondestroy: () => {
        finish()
      }
    })
    if (!channel) {
      stream.destroy()
      finish(encodeClosePayload(1006, 'Protomux channel unavailable'))
      return
    }
    state.channel = channel

    state.textMsg = channel.addMessage({
      encoding: textCodec,
      onmessage: (text) => {
        if (!state.closed) {
          sendIpc(EVT_TEXT, connId, b4a.from(text, 'utf8'))
        }
      }
    })
    state.binaryMsg = channel.addMessage({
      encoding: binaryCodec,
      onmessage: (bytes) => {
        if (!state.closed) {
          sendIpc(EVT_BINARY, connId, bytes)
        }
      }
    })
    let pongMsg = null
    channel.addMessage({
      encoding: controlCodec,
      onmessage: (payload) => {
        if (!state.closed && !channel.closed && !stream.destroyed && pongMsg) {
          try {
            pongMsg.send(payload)
          } catch {}
        }
      }
    })
    pongMsg = channel.addMessage({
      encoding: controlCodec,
      onmessage: () => {}
    })
    state.closeMsg = channel.addMessage({
      encoding: closeCodec,
      onmessage: ({ code, reason }) => {
        const encoded = encodeClosePayload(code, reason)
        state.lastClosePayload = encoded
        try {
          channel.close()
          stream.end()
        } catch {
          stream.destroy()
        }
        finish(encoded)
      }
    })
    channel.addMessage({
      encoding: relayHintsCodec,
      onmessage: (hints) => {
        savePeerRelays(peerHex, hints)
      }
    })

    // Queue Protomux channel open immediately so it pipelines with the first E2EE hello frame.
    channel.open(PROTOMUX_VERSION)

    stream.on('open', () => {
      saveDhtNodes()
      if (!state.closed) {
        sendIpc(EVT_OPEN, connId, b4a.alloc(0))
      }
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

  if (dhtSuspended) {
    pendingDials.add(connId)
    void runLifecycle(async () => {
      if (dhtSuspended && typeof dht.resume === 'function') {
        dhtSuspended = false
        await dht.resume()
      }
    }).then(() => {
      startConnect()
    })
    return
  }
  startConnect()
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
  if (op === OP_WARMUP) {
    return
  }
  if (op === OP_SET_RELAY_THROUGH) {
    relayThroughKey = payload.byteLength === 32 ? b4a.from(payload) : null
    return
  }
  if (op === OP_SUSPEND) {
    void runLifecycle(async () => {
      saveDhtNodes()
      if (!dhtSuspended && typeof dht.suspend === 'function') {
        dhtSuspended = true
        await dht.suspend()
      }
    })
    return
  }
  if (op === OP_RESUME) {
    void runLifecycle(async () => {
      if (dhtSuspended && typeof dht.resume === 'function') {
        dhtSuspended = false
        await dht.resume()
      } else {
        try {
          dht.refresh()
        } catch {}
      }
    })
    return
  }
  if (op === OP_NETWORK_CHANGED) {
    void runLifecycle(async () => {
      saveDhtNodes()
      if (typeof dht.suspend === 'function' && typeof dht.resume === 'function') {
        if (!dhtSuspended) {
          dhtSuspended = true
          await dht.suspend()
        }
        dhtSuspended = false
        await dht.resume()
      } else {
        try {
          dht.refresh()
        } catch {}
      }
    })
    return
  }
  if (op === OP_DIAL) {
    handleDial(connId, payload)
    return
  }
  const state = connections.get(connId)
  if (!state || state.closed) {
    if ((op === OP_CLOSE || op === OP_DESTROY) && pendingDials.has(connId)) {
      cancelledDials.add(connId)
    }
    return
  }
  if (op === OP_SEND_TEXT) {
    try {
      state.textMsg.send(b4a.toString(payload, 'utf8'))
    } catch {
      state.stream.destroy()
    }
  } else if (op === OP_SEND_BINARY) {
    try {
      state.binaryMsg.send(b4a.from(payload))
    } catch {
      state.stream.destroy()
    }
  } else if (op === OP_CLOSE) {
    state.closed = true
    connections.delete(connId)
    try {
      const { code, reason } = decodeClosePayload(payload)
      state.closeMsg.send({ code, reason })
      state.channel.close()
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
