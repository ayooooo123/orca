import { subscribeSystemPowerLifecycle } from '../../../power/system-power-lifecycle'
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
  userDataPath?: string
  isCandidateFenced: () => boolean
  isStopping: () => boolean
  mobileSocketWiring: MobileSocketWiring
}): Promise<{ transport: HyperDHTTransport; detach: () => void } | null> {
  const transport = new HyperDHTTransport({
    keypair: args.keypair,
    bootstrap: args.bootstrap,
    userDataPath: args.userDataPath,
    sourceGuard: { admit: () => !args.isCandidateFenced() }
  })
  const detachWiring = args.mobileSocketWiring.attachTransport(transport, (ws) =>
    transport.metadataFor(ws)
  )
  try {
    await transport.start()
  } catch (error) {
    detachWiring()
    throw error
  }
  if (args.isStopping()) {
    detachWiring()
    await transport.stop().catch(() => {})
    return null
  }
  let initialized = false
  const unsubscribePower = subscribeSystemPowerLifecycle({
    onSuspend: () => {
      if (!initialized) {
        return
      }
      void transport.suspend()
    },
    onResume: () => {
      if (!initialized) {
        return
      }
      void transport.resume()
    }
  })
  initialized = true
  return {
    transport,
    detach: () => {
      unsubscribePower()
      detachWiring()
    }
  }
}
