import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import { afterEach, describe, expect, it } from 'vitest'
import {
  P2PFrameDecoder,
  encodeP2PBinaryFrame,
  encodeP2PTextFrame
} from '../../../../../shared/remote-runtime/p2p/p2p-stream-framing'
import { PairedE2EEV2ClientSession } from '../../../../../shared/remote-runtime/e2ee/paired-e2ee-v2-client-session'
import { NODE_PAIRED_E2EE_PRIMITIVES } from '../../../../../shared/remote-runtime/e2ee/node/paired-e2ee-node-primitives'
import { decodePairingOffer } from '../../../../../shared/remote-runtime/pairing/pairing'
import { OrcaRuntimeService } from '../../../orca-runtime'
import { MobileSocketWiring } from '../../mobile/mobile-socket-wiring'
import { OrcaRuntimeRpcServer } from '../../server/runtime-rpc'
import { DeviceRegistry } from '../../server/pairing/device-registry'
import { loadOrCreateE2EEKeypair } from '../../server/pairing/e2ee-keypair'
import { loadOrCreateP2PKeypair } from '../../server/pairing/p2p-keypair'
import { HyperDHTTransport } from './hyperdht-transport'

const requireFromHere = createRequire(import.meta.url)

describe('HyperDHTTransport + MobileSocketWiring E2EE v2', () => {
  const tempDirs: string[] = []
  const cleanups: (() => Promise<void>)[] = []

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop()
      await fn?.().catch(() => {})
    }
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop()
      if (dir) {
        rmSync(dir, { recursive: true, force: true })
      }
    }
  })

  it('completes E2EE v2 auth, text RPC, binary frames, and revocation over real HyperDHT', async () => {
    const HyperDHT = requireFromHere('hyperdht')
    const bootstrapNode = new HyperDHT({ ephemeral: false, bootstrap: [] })
    await bootstrapNode.ready()
    cleanups.push(() => bootstrapNode.destroy())
    const bootstrapAddr = `127.0.0.1:${bootstrapNode.address().port}`
    const relayPeer = new HyperDHT({ ephemeral: false, bootstrap: [bootstrapAddr] })
    await relayPeer.ready()
    cleanups.push(() => relayPeer.destroy())

    const userDataPath = mkdtempSync(join(tmpdir(), 'orca-p2p-test-'))
    tempDirs.push(userDataPath)
    const deviceRegistry = new DeviceRegistry(userDataPath)
    const e2eeKeypair = loadOrCreateE2EEKeypair(userDataPath)
    const p2pKeypair = loadOrCreateP2PKeypair(userDataPath)
    const device = deviceRegistry.getOrCreatePendingDevice('Test Phone', 'mobile')

    const receivedBinary: Uint8Array[] = []
    const wiring = new MobileSocketWiring({
      deviceRegistry,
      e2eeKeypair,
      onText: (_socket, plaintext, reply, sendBinary) => {
        const parsed: unknown = JSON.parse(plaintext)
        const id =
          typeof parsed === 'object' && parsed !== null && 'id' in parsed ? parsed.id : null
        const method =
          typeof parsed === 'object' && parsed !== null && 'method' in parsed ? parsed.method : null
        reply(JSON.stringify({ id, ok: true, result: { echo: method } }))
        sendBinary(Uint8Array.from([0xde, 0xad, 0xbe, 0xef]))
      },
      onBinary: (_socket, bytes) => {
        receivedBinary.push(Uint8Array.from(bytes))
      },
      onClose: () => {}
    })
    cleanups.push(async () => wiring.dispose())

    const transport = new HyperDHTTransport({
      keypair: p2pKeypair,
      bootstrap: [bootstrapAddr]
    })
    const detach = wiring.attachTransport(transport, (ws) => transport.metadataFor(ws))
    cleanups.push(async () => {
      detach()
      await transport.stop()
    })
    await transport.start()

    const clientDht = new HyperDHT({ bootstrap: [bootstrapAddr] })
    cleanups.push(() => clientDht.destroy())

    const conn = clientDht.connect(Buffer.from(p2pKeypair.publicKey))
    await new Promise<void>((resolve, reject) => {
      conn.once('open', () => resolve())
      conn.once('error', reject)
    })

    const inboundTexts: string[] = []
    const inboundBinaries: Uint8Array[] = []
    const waiters: (() => void)[] = []
    const notify = () => {
      while (waiters.length > 0) {
        waiters.shift()?.()
      }
    }
    const waitNext = async () =>
      new Promise<void>((resolve) => {
        waiters.push(resolve)
      })

    let closedCode: number | null = null
    const decoder = new P2PFrameDecoder({
      maxInboundBytes: 8 * 1024 * 1024,
      onText: (text) => {
        inboundTexts.push(text)
        notify()
      },
      onBinary: (bytes) => {
        inboundBinaries.push(bytes)
        notify()
      },
      onClose: (code) => {
        closedCode = code
        notify()
      },
      onError: (code) => {
        closedCode = code
        notify()
      }
    })
    conn.on('data', (chunk: Buffer) => decoder.push(Uint8Array.from(chunk)))
    conn.on('close', () => {
      if (closedCode === null) {
        closedCode = 1006
      }
      notify()
    })

    const session = PairedE2EEV2ClientSession.create({
      primitives: NODE_PAIRED_E2EE_PRIMITIVES,
      desktopPublicKeyB64: e2eeKeypair.publicKeyB64,
      transport: 'p2p',
      p2pPeerKeyB64: p2pKeypair.publicKeyB64
    })

    conn.write(Buffer.from(encodeP2PTextFrame(JSON.stringify(session.hello))))
    while (inboundTexts.length < 1) {
      await waitNext()
    }
    const ready = JSON.parse(inboundTexts.shift()!)
    expect(session.acceptReady(ready)).toBe(true)

    const authSealed = session.sealText(
      JSON.stringify({
        type: 'e2ee_auth',
        v: 2,
        transcriptHashB64: session.transcriptHashB64,
        deviceToken: device.token
      })
    )
    conn.write(Buffer.from(encodeP2PTextFrame(authSealed)))
    while (inboundTexts.length < 1) {
      await waitNext()
    }
    const authedPlain = session.openText(inboundTexts.shift()!)
    expect(authedPlain).not.toBeNull()
    expect(JSON.parse(authedPlain!).type).toBe('e2ee_authenticated')

    // Send an encrypted RPC text frame + encrypted binary frame
    conn.write(
      Buffer.from(
        encodeP2PTextFrame(
          session.sealText(JSON.stringify({ id: 'req-1', method: 'status.get', params: {} }))
        )
      )
    )
    conn.write(Buffer.from(encodeP2PBinaryFrame(session.sealBinary(Uint8Array.from([1, 2, 3, 4])))))

    while (inboundTexts.length < 1 || inboundBinaries.length < 1) {
      await waitNext()
    }
    const rpcReply = JSON.parse(session.openText(inboundTexts.shift()!)!)
    expect(rpcReply).toEqual({ id: 'req-1', ok: true, result: { echo: 'status.get' } })
    const binaryReply = session.openBinary(inboundBinaries.shift()!)
    expect(Array.from(binaryReply!)).toEqual([0xde, 0xad, 0xbe, 0xef])
    expect(receivedBinary.map((b) => Array.from(b))).toEqual([[1, 2, 3, 4]])

    // Verify revocation immediately terminates the P2P connection
    expect(wiring.terminateDeviceConnections(device.deviceId)).toBe(1)
    while (closedCode === null) {
      await waitNext()
    }
    expect(closedCode).not.toBeNull()
  })

  it('rejects E2EE v2 handshake with wrong p2pPeerKeyB64 context', async () => {
    const HyperDHT = requireFromHere('hyperdht')
    const bootstrapNode = new HyperDHT({ ephemeral: false, bootstrap: [] })
    await bootstrapNode.ready()
    cleanups.push(() => bootstrapNode.destroy())
    const bootstrapAddr = `127.0.0.1:${bootstrapNode.address().port}`
    const relayPeer = new HyperDHT({ ephemeral: false, bootstrap: [bootstrapAddr] })
    await relayPeer.ready()
    cleanups.push(() => relayPeer.destroy())

    const userDataPath = mkdtempSync(join(tmpdir(), 'orca-p2p-reject-'))
    tempDirs.push(userDataPath)
    const deviceRegistry = new DeviceRegistry(userDataPath)
    const e2eeKeypair = loadOrCreateE2EEKeypair(userDataPath)
    const p2pKeypair = loadOrCreateP2PKeypair(userDataPath)

    const wiring = new MobileSocketWiring({
      deviceRegistry,
      e2eeKeypair,
      onText: () => {},
      onBinary: () => {},
      onClose: () => {}
    })
    cleanups.push(async () => wiring.dispose())

    const transport = new HyperDHTTransport({
      keypair: p2pKeypair,
      bootstrap: [bootstrapAddr]
    })
    const detach = wiring.attachTransport(transport, (ws) => transport.metadataFor(ws))
    cleanups.push(async () => {
      detach()
      await transport.stop()
    })
    await transport.start()

    const clientDht = new HyperDHT({ bootstrap: [bootstrapAddr] })
    cleanups.push(() => clientDht.destroy())

    const conn = clientDht.connect(Buffer.from(p2pKeypair.publicKey))
    await new Promise<void>((resolve, reject) => {
      conn.once('open', () => resolve())
      conn.once('error', reject)
    })

    const closed = new Promise<number>((resolve) => {
      const decoder = new P2PFrameDecoder({
        maxInboundBytes: 1024 * 1024,
        onText: () => {},
        onBinary: () => {},
        onClose: (code) => resolve(code),
        onError: (code) => resolve(code)
      })
      conn.on('data', (chunk: Buffer) => decoder.push(Uint8Array.from(chunk)))
      conn.on('close', () => resolve(1006))
    })

    const wrongPeerKeyB64 = Buffer.alloc(32, 0xaa).toString('base64')
    const badSession = PairedE2EEV2ClientSession.create({
      primitives: NODE_PAIRED_E2EE_PRIMITIVES,
      desktopPublicKeyB64: e2eeKeypair.publicKeyB64,
      transport: 'p2p',
      p2pPeerKeyB64: wrongPeerKeyB64
    })
    conn.write(Buffer.from(encodeP2PTextFrame(JSON.stringify(badSession.hello))))

    const code = await closed
    expect(code).toBe(4001)
  })

  it('mints an automatic QR offer with Holepunch p2p key without cloud auth and answers status.get over HyperDHT', async () => {
    const HyperDHT = requireFromHere('hyperdht')
    const bootstrapNode = new HyperDHT({ ephemeral: false, bootstrap: [] })
    await bootstrapNode.ready()
    cleanups.push(() => bootstrapNode.destroy())
    const bootstrapAddr = `127.0.0.1:${bootstrapNode.address().port}`
    const relayPeer = new HyperDHT({ ephemeral: false, bootstrap: [bootstrapAddr] })
    await relayPeer.ready()
    cleanups.push(() => relayPeer.destroy())

    const userDataPath = mkdtempSync(join(tmpdir(), 'orca-p2p-offer-e2e-'))
    tempDirs.push(userDataPath)

    const server = new OrcaRuntimeRpcServer({
      runtime: new OrcaRuntimeService(),
      userDataPath,
      enableWebSocket: true,
      enableP2P: true,
      p2pBootstrap: [bootstrapAddr],
      wsPort: 0,
      pinnedBindHost: '127.0.0.1'
    })
    await server.start()
    cleanups.push(() => server.stop())

    const offer = await server.createMobilePairingOffer({
      connectionMode: 'automatic',
      address: '127.0.0.1',
      exposure: 'as-bound'
    })
    expect(offer.available).toBe(true)
    if (!offer.available) {
      throw new Error('Expected available P2P offer')
    }
    expect(offer.connectionMode).toBe('automatic')
    const decoded = decodePairingOffer(offer.pairingUrl)
    expect(decoded).not.toBeNull()
    expect(decoded?.relay).toBeUndefined()
    expect(decoded?.p2p?.v).toBe(1)
    expect(decoded?.p2p?.peerPublicKeyB64).toBe(server.getP2PPublicKey())

    const clientDht = new HyperDHT({ bootstrap: [bootstrapAddr] })
    cleanups.push(() => clientDht.destroy())
    const conn = clientDht.connect(Buffer.from(decoded!.p2p!.peerPublicKeyB64, 'base64'))
    await new Promise<void>((resolve, reject) => {
      conn.once('open', () => resolve())
      conn.once('error', reject)
    })

    const inboundTexts: string[] = []
    const waiters: (() => void)[] = []
    const notify = () => {
      while (waiters.length > 0) {
        waiters.shift()?.()
      }
    }
    const waitNext = () => new Promise<void>((resolve) => waiters.push(resolve))
    const decoder = new P2PFrameDecoder({
      maxInboundBytes: 8 * 1024 * 1024,
      onText: (text) => {
        inboundTexts.push(text)
        notify()
      },
      onBinary: () => {},
      onError: () => {}
    })
    conn.on('data', (chunk: Buffer) => decoder.push(Uint8Array.from(chunk)))

    const session = PairedE2EEV2ClientSession.create({
      primitives: NODE_PAIRED_E2EE_PRIMITIVES,
      desktopPublicKeyB64: decoded!.publicKeyB64,
      transport: 'p2p',
      p2pPeerKeyB64: decoded!.p2p!.peerPublicKeyB64
    })
    conn.write(Buffer.from(encodeP2PTextFrame(JSON.stringify(session.hello))))
    while (inboundTexts.length < 1) {
      await waitNext()
    }
    expect(session.acceptReady(JSON.parse(inboundTexts.shift()!))).toBe(true)

    conn.write(
      Buffer.from(
        encodeP2PTextFrame(
          session.sealText(
            JSON.stringify({
              type: 'e2ee_auth',
              v: 2,
              transcriptHashB64: session.transcriptHashB64,
              deviceToken: decoded!.deviceToken
            })
          )
        )
      )
    )
    while (inboundTexts.length < 1) {
      await waitNext()
    }
    expect(JSON.parse(session.openText(inboundTexts.shift()!)!).type).toBe('e2ee_authenticated')

    conn.write(
      Buffer.from(
        encodeP2PTextFrame(
          session.sealText(
            JSON.stringify({
              id: 'qr-e2e-status',
              deviceToken: decoded!.deviceToken,
              method: 'status.get',
              params: {}
            })
          )
        )
      )
    )
    while (inboundTexts.length < 1) {
      await waitNext()
    }
    const statusReply = JSON.parse(session.openText(inboundTexts.shift()!)!)
    expect(statusReply.id).toBe('qr-e2e-status')
    expect(statusReply.ok).toBe(true)
  })
})
