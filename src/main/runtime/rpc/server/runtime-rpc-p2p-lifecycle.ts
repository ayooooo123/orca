import type { MobileSocketWiring } from '../mobile/mobile-socket-wiring'
import type { DeviceRegistry } from './pairing/device-registry'
import type { P2PKeypair } from './pairing/p2p-keypair'
import { HyperDHTTransport } from '../transports/p2p/hyperdht-transport'

export function hasPairedP2PMobileDevice(deviceRegistry: DeviceRegistry): boolean {
  return deviceRegistry
    .listDevices()
    .some(
      (device) =>
        device.scope === 'mobile' &&
        device.lastSeenAt > 0 &&
        deviceRegistry.getMobilePairingConnectionMode(device.deviceId) !== 'local-only'
    )
}

export async function startRuntimeP2PTransport(args: {
  keypair: P2PKeypair
  bootstrap?: readonly string[]
  isCandidateFenced: () => boolean
  isStopping: () => boolean
  mobileSocketWiring: MobileSocketWiring
}): Promise<{ transport: HyperDHTTransport; detach: () => void } | null> {
  const transport = new HyperDHTTransport({
    keypair: args.keypair,
    bootstrap: args.bootstrap,
    sourceGuard: { admit: () => !args.isCandidateFenced() }
  })
  const detach = args.mobileSocketWiring.attachTransport(transport, (ws) =>
    transport.metadataFor(ws)
  )
  try {
    await transport.start()
  } catch (error) {
    detach()
    throw error
  }
  if (args.isStopping()) {
    detach()
    await transport.stop().catch(() => {})
    return null
  }
  return { transport, detach }
}
