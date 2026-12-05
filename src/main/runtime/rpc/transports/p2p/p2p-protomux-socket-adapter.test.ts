import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Duplex } from 'node:stream'
import c from 'compact-encoding'
import Protomux from 'protomux'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  ORCA_P2P_PROTOMUX_PROTOCOL,
  ORCA_P2P_PROTOMUX_VERSION,
  P2P_PROTOMUX_MAX_CONTROL_BYTES,
  createBoundedBufferCodec,
  createBoundedStringCodec,
  createCloseMessageCodec,
  createRelayHintsCodec,
  type P2PRelayHint
} from '../../../../../shared/remote-runtime/p2p/p2p-protomux-codecs'
import { parseRelayThroughKey, readCachedDhtNodes, writeCachedDhtNodes } from './p2p-dht-cache'
import { P2PProtomuxSocketAdapter } from './p2p-protomux-socket-adapter'

function createInMemoryDuplexPair(): [Duplex, Duplex] {
  let a: Duplex
  let b: Duplex
  a = new Duplex({
    read() {},
    write(chunk, _enc, cb) {
      b.push(chunk)
      cb()
    },
    final(cb) {
      b.push(null)
      cb()
    }
  })
  b = new Duplex({
    read() {},
    write(chunk, _enc, cb) {
      a.push(chunk)
      cb()
    },
    final(cb) {
      a.push(null)
      cb()
    }
  })
  return [a, b]
}

describe('P2PProtomuxSocketAdapter and DHT cache', () => {
  const tempDirs: string[] = []

  afterEach(() => {
    while (tempDirs.length > 0) {
      rmSync(tempDirs.pop()!, { recursive: true, force: true })
    }
  })

  it('exchanges text, binary, ping/pong, close, and relay hints over Protomux', async () => {
    const [clientStream, serverStream] = createInMemoryDuplexPair()
    const receivedServer: (string | Uint8Array)[] = []
    const onPong = vi.fn()
    const onClosed = vi.fn()

    const expectedHints: P2PRelayHint[] = [
      { host: '203.0.113.10', port: 49737 },
      { host: '198.51.100.4', port: 51234 }
    ]

    const serverAdapter = new P2PProtomuxSocketAdapter(serverStream, {
      maxInboundBytes: 1024,
      onMessage: (payload) => {
        receivedServer.push(payload)
        if (typeof payload === 'string') {
          serverAdapter.send(`ack:${payload}`)
        } else {
          serverAdapter.send(Uint8Array.from([0xca, 0xfe]), { binary: true })
        }
      },
      onPong,
      onClosed,
      getRelayHints: () => expectedHints
    })

    const clientMux = Protomux.from(clientStream)
    const clientChannel = clientMux.createChannel({
      protocol: ORCA_P2P_PROTOMUX_PROTOCOL,
      unique: true,
      handshake: c.uint
    })!
    const receivedTexts: string[] = []
    const receivedBinaries: Uint8Array[] = []
    const receivedHints: P2PRelayHint[][] = []
    const receivedCloses: { code: number; reason: string }[] = []

    const textMsg = clientChannel.addMessage({
      encoding: createBoundedStringCodec(1024),
      onmessage: (t) => receivedTexts.push(t)
    })
    const binaryMsg = clientChannel.addMessage({
      encoding: createBoundedBufferCodec(1024),
      onmessage: (b) => receivedBinaries.push(Uint8Array.from(b))
    })
    let pongMsg!: ReturnType<typeof clientChannel.addMessage<Uint8Array>>
    const pingMsg = clientChannel.addMessage({
      encoding: createBoundedBufferCodec(P2P_PROTOMUX_MAX_CONTROL_BYTES),
      onmessage: (p) => pongMsg.send(p)
    })
    pongMsg = clientChannel.addMessage({
      encoding: createBoundedBufferCodec(P2P_PROTOMUX_MAX_CONTROL_BYTES),
      onmessage: () => {}
    })
    const closeMsg = clientChannel.addMessage({
      encoding: createCloseMessageCodec(),
      onmessage: (msg) => receivedCloses.push(msg)
    })
    clientChannel.addMessage({
      encoding: createRelayHintsCodec(),
      onmessage: (hints) => receivedHints.push([...hints])
    })
    clientChannel.open(ORCA_P2P_PROTOMUX_VERSION)

    textMsg.send('hello')
    binaryMsg.send(Uint8Array.from([1, 2, 3]))
    pingMsg.send(Uint8Array.from([9]))
    serverAdapter.sendPing(Uint8Array.from([7]))

    await new Promise((r) => setTimeout(r, 30))

    expect(receivedServer[0]).toBe('hello')
    expect(Array.from(receivedServer[1] as Uint8Array)).toEqual([1, 2, 3])
    expect(receivedTexts).toEqual(['ack:hello'])
    expect(receivedBinaries.map((b) => Array.from(b))).toEqual([[0xca, 0xfe]])
    expect(receivedHints).toEqual([expectedHints])
    expect(onPong).toHaveBeenCalledTimes(1)

    closeMsg.send({ code: 4001, reason: 'revoked' })
    await new Promise((r) => setTimeout(r, 30))
    expect(receivedCloses).toEqual([{ code: 4001, reason: 'revoked' }])
    expect(onClosed).toHaveBeenCalledTimes(1)
  })

  it('closes cleanly without throwing when stream emits ECONNRESET with zero error listeners', () => {
    const [, serverStream] = createInMemoryDuplexPair()
    const onClosed = vi.fn()
    const adapter = new P2PProtomuxSocketAdapter(serverStream, {
      maxInboundBytes: 1024,
      onMessage: () => {},
      onClosed
    })

    const err = Object.assign(new Error('connection reset by peer'), { code: 'ECONNRESET' })
    expect(() => serverStream.emit('error', err)).not.toThrow()
    expect(adapter.readyState).toBe(3)
    expect(onClosed).toHaveBeenCalledWith(1006, 'connection reset by peer')
  })

  it('persists sanitized DHT nodes and parses hex/base64 relayThrough keys', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'orca-dht-cache-'))
    tempDirs.push(dir)

    await writeCachedDhtNodes(dir, [
      { host: '203.0.113.1', port: 49737 },
      { host: '203.0.113.1', port: 49737 },
      { host: '', port: 49737 },
      { host: '198.51.100.2', port: 99999 },
      { host: '198.51.100.3', port: 51000 }
    ])
    const loaded = await readCachedDhtNodes(dir)
    expect(loaded).toEqual([
      { host: '203.0.113.1', port: 49737 },
      { host: '198.51.100.3', port: 51000 }
    ])

    const rawKey = Buffer.alloc(32, 0x42)
    expect(parseRelayThroughKey(rawKey.toString('hex'))).toEqual(Uint8Array.from(rawKey))
    expect(parseRelayThroughKey(rawKey.toString('base64'))).toEqual(Uint8Array.from(rawKey))
    expect(parseRelayThroughKey('not-a-key')).toBeNull()
    expect(parseRelayThroughKey(undefined)).toBeNull()
  })
})
