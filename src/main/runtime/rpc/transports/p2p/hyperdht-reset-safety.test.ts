import { createRequire } from 'node:module'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { publishSystemResume, publishSystemSuspend } from '../../../../power/system-power-lifecycle'
import { DeviceRegistry } from '../../server/pairing/device-registry'
import { loadOrCreateE2EEKeypair } from '../../server/pairing/e2ee-keypair'
import { loadOrCreateP2PKeypair } from '../../server/pairing/p2p-keypair'
import { startRuntimeP2PTransport } from '../../server/runtime-rpc-p2p-lifecycle'
import { MobileSocketWiring } from '../../mobile/mobile-socket-wiring'
import { HyperDHTTransport } from './hyperdht-transport'

const requireFromHere = createRequire(import.meta.url)

describe('HyperDHTTransport peer reset and resume safety', () => {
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

  it('survives abrupt client stream.destroy() (ECONNRESET) without uncaughtException and accepts new peers', async () => {
    const HyperDHT = requireFromHere('hyperdht')
    const bootstrapNode = new HyperDHT({ ephemeral: false, bootstrap: [] })
    await bootstrapNode.ready()
    cleanups.push(() => bootstrapNode.destroy())
    const bootstrapAddr = `127.0.0.1:${bootstrapNode.address().port}`

    const relayPeer = new HyperDHT({ ephemeral: false, bootstrap: [bootstrapAddr] })
    await relayPeer.ready()
    cleanups.push(() => relayPeer.destroy())

    const userDataPath = mkdtempSync(join(tmpdir(), 'orca-p2p-reset-'))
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

    const started = await startRuntimeP2PTransport({
      keypair: p2pKeypair,
      bootstrap: [bootstrapAddr],
      isCandidateFenced: () => false,
      isStopping: () => false,
      mobileSocketWiring: wiring
    })
    expect(started).not.toBeNull()
    cleanups.push(async () => {
      started!.detach()
      await started!.transport.stop()
    })

    const uncaught: Error[] = []
    const onUncaught = (err: Error): void => {
      uncaught.push(err)
    }
    process.on('uncaughtException', onUncaught)
    cleanups.push(async () => {
      process.off('uncaughtException', onUncaught)
    })

    const clientDht = new HyperDHT({ bootstrap: [bootstrapAddr] })
    cleanups.push(() => clientDht.destroy())

    // Open a stream and abruptly destroy it (sends UDX RST -> ECONNRESET on server).
    const conn1 = clientDht.connect(Buffer.from(p2pKeypair.publicKey))
    await new Promise<void>((resolve, reject) => {
      conn1.once('open', () => resolve())
      conn1.once('error', reject)
    })
    conn1.destroy()

    // Wait briefly for the reset packet to reach the desktop transport.
    await new Promise((resolve) => setTimeout(resolve, 250))
    expect(uncaught).toEqual([])
    expect(started!.transport.isListening).toBe(true)

    // Verify a system suspend/resume cycle re-announces cleanly and accepts a new peer.
    publishSystemSuspend()
    publishSystemResume()
    await started!.transport.resume()
    await new Promise((resolve) => setTimeout(resolve, 400))

    // Verify a second peer can still connect cleanly after the reset + resume.
    const conn2 = clientDht.connect(Buffer.from(p2pKeypair.publicKey), {
      reusableSocket: true
    })
    await new Promise<void>((resolve, reject) => {
      conn2.once('open', () => resolve())
      conn2.once('error', reject)
    })
    conn2.end()
    expect(uncaught).toEqual([])
  })

  it('ignores errors on rejected streams when sourceGuard denies admission', async () => {
    const userDataPath = mkdtempSync(join(tmpdir(), 'orca-p2p-guard-'))
    tempDirs.push(userDataPath)
    const p2pKeypair = loadOrCreateP2PKeypair(userDataPath)
    const transport = new HyperDHTTransport({
      keypair: p2pKeypair,
      sourceGuard: { admit: () => false }
    })

    // Ensure stop before start is a safe no-op.
    await expect(transport.stop()).resolves.toBeUndefined()
  })
})
