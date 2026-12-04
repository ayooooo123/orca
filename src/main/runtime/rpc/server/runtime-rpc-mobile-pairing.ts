import type { MobilePairingConnectionMode } from '../../../../shared/remote-runtime/pairing/mobile-pairing-connection-mode'
import type { HyperDHTTransport } from '../transports/p2p/hyperdht-transport'
import { encodePairingOffer } from '../../../../shared/remote-runtime/pairing/pairing'
import { PAIRING_OFFER_VERSION } from '../../../../shared/remote-runtime/pairing/mobile-relay-pairing-offer'
import { NETWORK_EXPOSURE_FAILED_GUIDANCE } from './pairing/network/network-exposure-guidance'
import { createOwnerPairingOffer } from './pairing/pairing-offer-requests'
import { createDelegatedPhoneServerOffer } from './pairing/delegated-phone-server-offers'
import type { DeviceEntry } from './pairing/device-entry'
import type { RuntimePairingReach } from '../../../../shared/remote-runtime/pairing/runtime-pairing-reach'
import type { PairingAdminRpcContext, RpcContext } from '../core'
import { RuntimeRpcPairing } from './runtime-rpc-pairing'
import { withTimeout } from '../../../../shared/concurrency/promise-timeout-fallback'
import {
  DEVICE_REGISTRY_UNAVAILABLE_GUIDANCE,
  pairingUnavailable,
  type MobilePairingOffer,
  type PairingOfferUnavailable
} from './runtime-rpc-pairing-types'

// How long an automatic mint waits for an on-demand Relay install before reporting it missing.
const RELAY_PROVIDER_INSTALL_WAIT_MS = 15_000

export class RuntimeRpcMobilePairing extends RuntimeRpcPairing {
  protected override ownerPairingAdmin(): PairingAdminRpcContext {
    return {
      listDevices: () => this.listPairingDevices(),
      revokeDevice: (deviceId) => this.revokePairingDevice(deviceId),
      create: async (params, createdByDeviceId, createdByClientInstanceId) => {
        const offer = await createOwnerPairingOffer(this, params, undefined, createdByDeviceId)
        if (offer.available && createdByClientInstanceId) {
          this.deviceRegistry?.setOriginClientInstance(offer.deviceId, createdByClientInstanceId)
        }
        return offer
      }
    }
  }

  protected override delegatedPhoneServerOffers(
    device: DeviceEntry
  ): RpcContext['delegatedPhoneServerOffers'] {
    // Only a phone a paired desktop relays here; its own pairings chain to that row.
    if (device.scope !== 'mobile' || !device.parentDeviceId) {
      return undefined
    }
    return { create: (params) => createDelegatedPhoneServerOffer(this, device, params) }
  }

  async createMobilePairingOffer(args: {
    address?: string | null
    connectionMode?: MobilePairingConnectionMode
    name?: string
    rotate?: boolean
    offerTtlMs?: number
    createdByDeviceId?: string
    reach?: RuntimePairingReach
    // 'as-bound': advertise only what the listener answers now and never widen it.
    exposure?: 'widen' | 'as-bound'
  }): Promise<MobilePairingOffer> {
    // Network pairing opts into LAN exposure: widen before advertising QR endpoints; failed widening stays unavailable on loopback (STA-2370).
    try {
      if (args.exposure !== 'as-bound') {
        await this.ensureNetworkExposure()
      }
    } catch (error) {
      console.error(
        '[runtime] Network exposure failed while creating a mobile pairing offer:',
        error
      )
      return pairingUnavailable('network_exposure_failed', NETWORK_EXPOSURE_FAILED_GUIDANCE)
    }
    if (args.connectionMode === 'local-only') {
      this.mobilePairingOfferGeneration += 1
      return this.createMobilePairingOfferSerial(args, this.mobilePairingOfferGeneration)
    }
    const address = args.address ?? null
    const rotate = args.rotate === true
    const inFlight = this.mobileRelayPairingOfferInFlight
    if (
      inFlight?.generation === this.mobilePairingOfferGeneration &&
      inFlight.address === address &&
      inFlight.createdByDeviceId === args.createdByDeviceId &&
      (inFlight.rotate || !rotate)
    ) {
      return inFlight.request
    }
    // Why: every request that is not coalesced above supersedes the older one, rotating or not.
    const generation = ++this.mobilePairingOfferGeneration
    const request = this.mobileRelayPairingOfferQueue.then(() =>
      generation === this.mobilePairingOfferGeneration
        ? this.createMobilePairingOfferSerial(args, generation)
        : this.relayPairingRequestSuperseded()
    )
    this.mobileRelayPairingOfferQueue = request.then(
      () => undefined,
      () => undefined
    )
    this.mobileRelayPairingOfferInFlight = {
      generation,
      address,
      rotate,
      createdByDeviceId: args.createdByDeviceId,
      request
    }
    void request.then(
      () => {
        if (this.mobileRelayPairingOfferInFlight?.request === request) {
          this.mobileRelayPairingOfferInFlight = null
        }
      },
      () => {
        if (this.mobileRelayPairingOfferInFlight?.request === request) {
          this.mobileRelayPairingOfferInFlight = null
        }
      }
    )
    return request
  }

  protected async createMobilePairingOfferSerial(
    args: {
      address?: string | null
      connectionMode?: MobilePairingConnectionMode
      name?: string
      rotate?: boolean
      offerTtlMs?: number
      createdByDeviceId?: string
      reach?: RuntimePairingReach
    },
    generation: number
  ): Promise<MobilePairingOffer> {
    // Renderer input is untrusted; only explicit local-only may suppress Relay provisioning.
    const connectionMode = args.connectionMode === 'local-only' ? 'local-only' : 'automatic'
    // Expired offers leave through discard so their Relay invites are revoked too.
    for (const expired of this.deviceRegistry?.listExpiredPairingOffers('mobile') ?? []) {
      this.discardPendingMobilePairingDevice(expired.deviceId)
    }
    const pending = this.deviceRegistry?.getPendingDevice(
      'mobile',
      args.offerTtlMs,
      [],
      args.createdByDeviceId
    )
    // Rotate when connection policy changes so old QR credentials retain no new-policy authority.
    const switchingPendingMode =
      pending != null &&
      this.deviceRegistry?.getMobilePairingConnectionMode(pending.deviceId) !== connectionMode
    if (args.rotate || switchingPendingMode) {
      // Durably enqueue cloud revocation for every offer rotation drops, or old invites outlive the QR.
      // A paired client's rotation drops only its own offers, never the owner's QR.
      for (const offer of this.deviceRegistry?.listPendingDevices(
        'mobile',
        args.createdByDeviceId
      ) ?? []) {
        if (offer.relayBinding && !this.queueRelayDeviceRevoke(offer.relayBinding)) {
          return pairingUnavailable(
            'device_registry_unavailable',
            'Could not persist Relay cleanup before rotating the pairing code.'
          )
        }
      }
    }
    const direct = this.createPairingOffer({
      ...args,
      rotate: args.rotate || switchingPendingMode,
      scope: 'mobile'
    })
    if (!direct.available) {
      return direct
    }
    const createdNewPendingDevice = pending?.deviceId !== direct.deviceId
    let connectionModeStored = false
    try {
      connectionModeStored =
        this.deviceRegistry?.setMobilePairingConnectionMode(direct.deviceId, connectionMode) ??
        false
    } catch (error) {
      console.error('[runtime] Failed to persist the pairing connection mode:', error)
    }
    // Persist credential mode or refuse; a QR must never pair under an unstored default policy.
    if (!connectionModeStored) {
      if (createdNewPendingDevice) {
        this.discardPendingMobilePairingDevice(direct.deviceId)
      }
      return pairingUnavailable('device_registry_unavailable', DEVICE_REGISTRY_UNAVAILABLE_GUIDANCE)
    }
    // Why: explicit LAN path never needs P2P; mint the direct-only offer as selected.
    if (connectionMode === 'local-only') {
      return { ...direct, connectionMode: 'local-only' }
    }
    // Automatic mode uses zero-config Holepunch HyperDHT P2P (no Stably cloud account or relay).
    const device = this.deviceRegistry?.getDevice(direct.deviceId)
    const publicKeyB64 = this.getE2EEPublicKey()
    if (!device?.token || !publicKeyB64) {
      if (createdNewPendingDevice) {
        this.discardPendingMobilePairingDevice(direct.deviceId)
      }
      return pairingUnavailable(
        'e2ee_key_unavailable',
        'E2EE public key unavailable for P2P pairing'
      )
    }
    let p2pTransport: HyperDHTTransport | null = null
    try {
      p2pTransport = await withTimeout(
        this.ensureP2PTransportStarted(),
        RELAY_PROVIDER_INSTALL_WAIT_MS,
        null
      )
    } catch (error) {
      console.warn('[runtime] Failed to start Holepunch P2P transport for pairing:', error)
    }
    const peerPublicKeyB64 = p2pTransport?.peerPublicKeyB64 ?? this.getP2PPublicKey()
    if (!p2pTransport?.isListening || !peerPublicKeyB64) {
      if (createdNewPendingDevice) {
        this.discardPendingMobilePairingDevice(direct.deviceId)
      }
      return pairingUnavailable(
        'relay_mint_failed',
        'Holepunch P2P transport could not start. Use LAN (same Wi-Fi or Tailscale) or retry.'
      )
    }
    const currentDevice = this.deviceRegistry?.getDevice(device.deviceId)
    if (
      generation !== this.mobilePairingOfferGeneration ||
      currentDevice?.token !== device.token ||
      this.deviceRegistry?.getMobilePairingConnectionMode(device.deviceId) !== 'automatic'
    ) {
      if (createdNewPendingDevice) {
        this.discardPendingMobilePairingDevice(direct.deviceId)
      }
      return this.relayPairingRequestSuperseded()
    }
    return {
      ...direct,
      connectionMode: 'automatic',
      pairingUrl: encodePairingOffer({
        v: PAIRING_OFFER_VERSION,
        endpoint: direct.endpoint,
        deviceToken: device.token,
        publicKeyB64,
        pairedDeviceId: device.deviceId,
        scope: 'mobile',
        p2p: {
          v: 1,
          peerPublicKeyB64
        }
      })
    }
  }

  protected relayPairingRequestSuperseded(): PairingOfferUnavailable {
    return {
      available: false,
      reason: 'relay_mint_failed',
      guidance: 'The Relay pairing request was replaced by a newer connection choice.',
      relayFailure: {
        code: 'relay_request_superseded',
        stage: 'binding_failed',
        message: 'Relay pairing request superseded'
      }
    }
  }

  /** Drop a never-scanned mobile pending credential after a failed Anywhere mint. */
  discardPendingMobilePairingDevice(deviceId: string): void {
    const device = this.deviceRegistry?.getDevice(deviceId)
    if (!device || device.scope !== 'mobile' || device.lastSeenAt !== 0) {
      return
    }
    if (device.relayBinding && !this.queueRelayDeviceRevoke(device.relayBinding)) {
      return
    }
    try {
      this.deviceRegistry?.removeDevice(deviceId)
    } catch (error) {
      console.error('[runtime] Failed to drop an unused mobile pairing credential:', error)
    }
  }
}
