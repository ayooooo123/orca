import { createRequire } from 'node:module'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import c from 'compact-encoding'
import Protomux from 'protomux'
import { afterEach, describe, expect, it } from 'vitest'
import { PairedE2EEV2ClientSession } from '../../../../../shared/remote-runtime/e2ee/paired-e2ee-v2-client-session'
import { NODE_PAIRED_E2EE_PRIMITIVES } from '../../../../../shared/remote-runtime/e2ee/node/paired-e2ee-node-primitives'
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
import { encodeP2PTextFrame, P2PFrameDecoder } from '../../../../../shared/remote-runtime/p2p/p2p-stream-framing'
import { DeviceRegistry } from '../../server/pairing/device-registry'
import { loadOrCreateE2EEKeypair } from '../../server/pairing/e2ee-keypair'
import { loadOrCreateP2PKeypair } from '../../server/pairing/p2p-keypair'
import { MobileSocketWiring } from '../../mobile/mobile-socket-wiring'
import { HyperDHTTransport } from './hyperdht-transport'

const requireFromHere = createRequire(import.meta.url)

describe('HyperDHTTransport dual Protomux + legacy framing with reusableSocket', () => {
  const cleanups: (() => Promise<void>)[] = []
  const tempDirs: string[] = []

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop()!
      await fn().catch(() => {})
    }
    while (tempDirs.length > 0) {
      rmSync(tempDirs.pop()!, { recursive: true, force: true })
    }
  })

  it('serves both Protomux v1 (with relayHints + binary) and legacy 5-byte clients on the same listener', async () => {
    const HyperDHT = requireFromHere('hyperdht')
    const bootstrapNode = new HyperDHT({ ephemeral: false, bootstrap: [] })
    await bootstrapNode.ready()
    cleanups.push(() => bootstrapNode.destroy())
    const bootstrapAddr = `127.0.0.1:${bootstrapNode.address().port}`

    const relayPeer = new HyperDHT({ ephemeral: false, bootstrap: [bootstrapAddr] })
    await relayPeer.ready()
    cleanups.push(() => relayPeer.destroy())

    const userDataPath = mkdtempSync(join(tmpdir(), 'orca-p2p-dual-'))
    tempDirs.push(userDataPath)
    const deviceRegistry = new DeviceRegistry(userDataPath)
    const device = deviceRegistry.getOrCreatePendingDevice('Pixel Dual', 'mobile')
    const e2eeKeypair = loadOrCreateE2EEKeypair(userDataPath)
    const p2pKeypair = loadOrCreateP2PKeypair(userDataPath)

    const wiring = new MobileSocketWiring({
      deviceRegistry,
      e2eeKeypair,
      onText: (_socket, plaintext, reply, sendBinary) => {
        const req = JSON.parse(plaintext) as { id: string; method: string }
        reply(JSON.stringify({ id: req.id, ok: true, result: { method: req.method } }))
        sendBinary(Uint8Array.from([0xaa, 0xbb]))
      },
      onBinary: () => {},
      onClose: () => {}
    })
    cleanups.push(async () => wiring.dispose())

    const transport = new HyperDHTTransport({
      keypair: p2pKeypair,
      bootstrap: [bootstrapAddr],
      userDataPath
    })
    const detach = wiring.attachTransport(transport, (ws) => transport.metadataFor(ws))
    cleanups.push(async () => {
      detach()
      await transport.stop()
    })
    await transport.start()

    const clientDht = new HyperDHT({ bootstrap: [bootstrapAddr] })
    cleanups.push(() => clientDht.destroy())

    // 1. Protomux v1 client with reusableSocket: true
    const protoConn = clientDht.connect(Buffer.from(p2pKeypair.publicKey), {
      reusableSocket: true,
      relayAddresses: transport.relayAddresses
    })
    const inboundTexts: string[] = []
    const inboundBinaries: Uint8Array[] = []
    const receivedHints: P2PRelayHint[][] = []
    let wake: (() => void) | null = null
    const notify = (): void => {
      const fn = wake
      wake = null
      fn?.()
    }
    const waitNext = (): Promise<void> =>
      new Promise<void>((resolve) => {
        wake = resolve
      })

    const mux = Protomux.from(protoConn)
    const channel = mux.createChannel({
      protocol: ORCA_P2P_PROTOMUX_PROTOCOL,
      unique: true,
      handshake: c.uint
    })!
    const textMsg = channel.addMessage({
      encoding: createBoundedStringCodec(1024 * 1024),
      onmessage: (t) => {
        inboundTexts.push(t)
        notify()
      }
    })
    channel.addMessage({
      encoding: createBoundedBufferCodec(1024 * 1024),
      onmessage: (b) => {
        inboundBinaries.push(Uint8Array.from(b))
        notify()
      }
    })
    channel.addMessage({ encoding: createBoundedBufferCodec(P2P_PROTOMUX_MAX_CONTROL_BYTES) })
    channel.addMessage({ encoding: createBoundedBufferCodec(P2P_PROTOMUX_MAX_CONTROL_BYTES) })
    channel.addMessage({ encoding: createCloseMessageCodec() })
    channel.addMessage({
      encoding: createRelayHintsCodec(),
      onmessage: (hints) => {
        receivedHints.push([...hints])
        notify()
      }
    })
    channel.open(ORCA_P2P_PROTOMUX_VERSION)

    const protoSession = PairedE2EEV2ClientSession.create({
      primitives: NODE_PAIRED_E2EE_PRIMITIVES,
      desktopPublicKeyB64: e2eeKeypair.publicKeyB64,
      transport: 'p2p',
      p2pPeerKeyB64: p2pKeypair.publicKeyB64
    })
    textMsg.send(JSON.stringify(protoSession.hello))
    while (inboundTexts.length < 1) {
      await waitNext()
    }
    expect(protoSession.acceptReady(JSON.parse(inboundTexts.shift()!))).toBe(true)

    textMsg.send(
      protoSession.sealText(
        JSON.stringify({
          type: 'e2ee_auth',
          v: 2,
          transcriptHashB64: protoSession.transcriptHashB64,
          deviceToken: device.token
        })
      )
    )
    while (inboundTexts.length < 1) {
      await waitNext()
    }
    expect(JSON.parse(protoSession.openText(inboundTexts.shift()!)!).type).toBe(
      'e2ee_authenticated'
    )

    textMsg.send(
      protoSession.sealText(JSON.stringify({ id: 'p-1', method: 'protomux.ping', params: {} }))
    )
    while (inboundTexts.length < 1 || inboundBinaries.length < 1) {
      await waitNext()
    }
    expect(JSON.parse(protoSession.openText(inboundTexts.shift()!)!)).toEqual({
      id: 'p-1',
      ok: true,
      result: { method: 'protomux.ping' }
    })
    expect(Array.from(protoSession.openBinary(inboundBinaries.shift()!)!)).toEqual([0xaa, 0xbb])
    expect(receivedHints.length).toBeGreaterThanOrEqual(1)
    protoConn.end()

    // 2. Legacy 5-byte framed client on the exact same server listener
    const legacyConn = clientDht.connect(Buffer.from(p2pKeypair.publicKey))
    await new Promise<void>((resolve, reject) => {
      legacyConn.once('open', () => resolve())
      legacyConn.once('error', reject)
    })
    const legacyTexts: string[] = []
    let wakeLegacy: (() => void) | null = null
    const decoder = new P2PFrameDecoder({
      maxInboundBytes: 1024 * 1024,
      onText: (t) => {
        legacyTexts.push(t)
        const fn = wakeLegacy
        wakeLegacy = null
        fn?.()
      },
      onBinary: () => {},
      onError: () => {}
    })
    legacyConn.on('data', (chunk: Buffer) => decoder.push(Uint8Array.from(chunk)))

    const legacySession = PairedE2EEV2ClientSession.create({
      primitives: NODE_PAIRED_E2EE_PRIMITIVES,
      desktopPublicKeyB64: e2eeKeypair.publicKeyB64,
      transport: 'p2p',
      p2pPeerKeyB64: p2pKeypair.publicKeyB64
    })
    legacyConn.write(Buffer.from(encodeP2PTextFrame(JSON.stringify(legacySession.hello))))
    while (legacyTexts.length < 1) {
      await new Promise<void>((resolve) => {
        wakeLegacy = resolve
      })
    }
    expect(legacySession.acceptReady(JSON.parse(legacyTexts.shift()!))).toBe(true)
    legacyConn.end()
  })
})
