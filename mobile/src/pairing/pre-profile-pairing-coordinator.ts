import { Platform } from 'react-native'
import { connect, type ConnectOptions } from '../transport/rpc/direct-rpc-connect'
import { resolvePairingHostIdentity, savePairedHost } from '../host-catalog/host-store'
import type { PairingOffer } from '../../../src/shared/remote-runtime/pairing/mobile-relay-pairing-offer'
import { isPairingRelayRpcUnavailable } from './pairing-relay-rpc-unavailable'
import {
  relayCredentialProvision,
  relayPairingEndpointsRead
} from './mobile-relay-pairing-operations'
import {
  createMobileRelayPairingJournal,
  type MobileRelayPairingJournal
} from './mobile-relay-pairing-journal'
import {
  clearMobileRelayPairingJournal,
  releaseMobileRelayPairingJournal,
  saveMobileRelayPairingJournal,
  updateMobileRelayPairingJournal
} from './mobile-relay-pairing-journal-store'
import { settleMobileRelayPairingRecovery } from './mobile-relay-pairing-recovery'
import {
  promotePairingJournalCredential,
  writeMobileRelayCredentialBundle
} from '../host-credentials/mobile-relay-credential-bundle'
import {
  connectMobileRelayForPairing,
  type PairingCandidateClient
} from './mobile-relay-physical-client'
import { connectMobileP2PForPairing } from './mobile-p2p-physical-client'
import { racePairingCandidates } from './pairing-candidate-race'
import { resolvePairingInviteThroughDirector } from './mobile-relay-invite-director'
import { createPairingRelayLogger } from '../diagnostics/connection/pairing-relay-log'
import { buildPreProfilePairingCandidates } from './pre-profile-pairing-candidates'
import { assertCommittedInstall, directHost, relayHost } from './pairing-relay-host'
import { recordHostDescriptorFromStatus } from '../host-descriptors/host-descriptor-recorder'
import { adoptExchangedToken, exchangePairingTicket } from './pairing-ticket-exchange'
import type { HostStatusReply } from '../transport/hosts/host-status-reply-schema'
import { assertMobilePairingOffer } from './mobile-pairing-offer-scope'

export type PreProfilePairingAttempt = {
  readonly result: Promise<{ hostId: string }>
  readonly timedOut: boolean
  dispose(): void
}

type Dependencies = {
  connectDirect: typeof connect
  connectRelay: typeof connectMobileRelayForPairing
  connectP2P: typeof connectMobileP2PForPairing
  resolveInviteDirector: typeof resolvePairingInviteThroughDirector
  resolveHostIdentity: typeof resolvePairingHostIdentity
  savePairedHost: typeof savePairedHost
  saveJournal: typeof saveMobileRelayPairingJournal
  updateJournal: typeof updateMobileRelayPairingJournal
  clearJournal: typeof clearMobileRelayPairingJournal
  releaseJournal: typeof releaseMobileRelayPairingJournal
  recoverPendingJournal: () => Promise<void>
  writeCredentialBundle: typeof writeMobileRelayCredentialBundle
  recordDescriptorFromStatus: typeof recordHostDescriptorFromStatus
  exchangeTicket: typeof exchangePairingTicket
  now: () => number
  platform: string
}

const defaultDependencies: Dependencies = {
  connectDirect: connect,
  connectRelay: connectMobileRelayForPairing,
  connectP2P: connectMobileP2PForPairing,
  resolveInviteDirector: resolvePairingInviteThroughDirector,
  resolveHostIdentity: resolvePairingHostIdentity,
  savePairedHost,
  saveJournal: saveMobileRelayPairingJournal,
  updateJournal: updateMobileRelayPairingJournal,
  clearJournal: clearMobileRelayPairingJournal,
  releaseJournal: releaseMobileRelayPairingJournal,
  recoverPendingJournal: () => settleMobileRelayPairingRecovery(PENDING_RECOVERY_WAIT_MS),
  writeCredentialBundle: writeMobileRelayCredentialBundle,
  recordDescriptorFromStatus: recordHostDescriptorFromStatus,
  exchangeTicket: exchangePairingTicket,
  now: Date.now,
  platform: Platform.OS
}

// How long a new scan lets a previous attempt's recovery publish a committed
// install before the new journal supersedes it.
const PENDING_RECOVERY_WAIT_MS = 8_000

export function startPreProfilePairing(args: {
  offer: PairingOffer
  timeoutMs: number
  connectOptions?: ConnectOptions
  dependencies?: Partial<Dependencies>
}): PreProfilePairingAttempt {
  const dependencies = { ...defaultDependencies, ...args.dependencies }
  const clients = new Set<PairingCandidateClient>()
  let disposed = false
  let timedOut = false
  let timer: ReturnType<typeof setTimeout> | null = null

  const dispose = (): void => {
    if (disposed) {
      return
    }
    disposed = true
    if (timer) {
      clearTimeout(timer)
      timer = null
    }
    for (const client of clients) {
      client.close()
    }
    clients.clear()
  }

  timer = setTimeout(() => {
    timedOut = true
    dispose()
  }, args.timeoutMs)

  let savedJournalId: string | null = null
  const result = runPairing(
    args.offer,
    args.connectOptions,
    dependencies,
    clients,
    () => disposed,
    (journalId) => {
      savedJournalId = journalId
    }
  )
    .catch((error: unknown) => {
      if (timedOut) {
        throw new Error('mobile pairing timed out')
      }
      throw error
    })
    .finally(() => {
      if (savedJournalId) {
        dependencies.releaseJournal(savedJournalId)
      }
      if (timer) {
        clearTimeout(timer)
        timer = null
      }
      for (const client of clients) {
        client.close()
      }
      clients.clear()
    })

  return {
    result,
    get timedOut() {
      return timedOut
    },
    dispose
  }
}

async function runPairing(
  offer: PairingOffer,
  connectOptions: ConnectOptions | undefined,
  dependencies: Dependencies,
  clients: Set<PairingCandidateClient>,
  isDisposed: () => boolean,
  onJournalSaved: (journalId: string) => void
): Promise<{ hostId: string }> {
  assertMobilePairingOffer(offer)
  const now = dependencies.now()
  // Use the preserved host id for every artifact so re-pairing updates one card (STA-1840).
  const { id: hostId, name: hostName } = await dependencies.resolveHostIdentity(
    offer.publicKeyB64,
    `host-${now}`
  )
  assertActive(isDisposed)
  let journal: MobileRelayPairingJournal | null = null
  if (offer.relay && dependencies.platform !== 'web') {
    // Give committed recovery a bounded publication chance before the new scan supersedes its journal.
    await dependencies.recoverPendingJournal()
    assertActive(isDisposed)
    journal = createMobileRelayPairingJournal({
      offer: { ...offer, relay: offer.relay },
      hostId,
      hostName,
      now
    })
    await dependencies.saveJournal(journal)
    onJournalSaved(journal.metadata.journalId)
    assertActive(isDisposed)
  }

  const log = createPairingRelayLogger(connectOptions?.onLog)
  const candidates = buildPreProfilePairingCandidates({
    offer,
    connectOptions,
    platform: dependencies.platform,
    journal,
    clients,
    log,
    connectDirect: dependencies.connectDirect,
    connectP2P: dependencies.connectP2P,
    connectRelay: dependencies.connectRelay,
    resolveInviteDirector: dependencies.resolveInviteDirector,
    onJournalUpdated: async (next) => {
      journal = next
      await dependencies.updateJournal(next.metadata.journalId, () => next.metadata)
    },
    now: dependencies.now
  })
  const winner = await racePairingCandidates(candidates)
  log('success', 'Pairing path selected', `winner: ${winner.path}`)
  assertActive(isDisposed)

  // Last call on the winning socket: once the phone signs in with its own token the scanned one stops working.
  const exchangeTicket = (): Promise<string> =>
    dependencies.exchangeTicket({
      client: winner.client,
      status: winner.status,
      ticket: offer.deviceToken,
      log
    })

  if (!journal || winner.path === 'p2p') {
    const deviceToken = await exchangeTicket()
    assertActive(isDisposed)
    await dependencies.savePairedHost({ ...directHost(offer, hostId, hostName, now), deviceToken })
    if (journal) {
      await dependencies.clearJournal(journal.metadata.journalId)
    }
    recordWinnerDescriptor(dependencies, hostId, winner.status)
    return { hostId }
  }

  let activeJournal: MobileRelayPairingJournal = {
    ...journal,
    metadata: {
      ...journal.metadata,
      winner: winner.path,
      authorizationMode: winner.path === 'direct' ? 'authenticated-direct' : 'relay-basis'
    }
  }
  journal = activeJournal
  await dependencies.updateJournal(activeJournal.metadata.journalId, () => activeJournal.metadata)
  const provision = await relayCredentialProvision.request(winner.client, {
    reqId: activeJournal.metadata.installReqId,
    newResumeTokenHash: activeJournal.metadata.pendingResumeTokenHash
  })
  if (isPairingRelayRpcUnavailable(provision)) {
    if (winner.path !== 'direct') {
      throw new Error('relay pairing RPC unavailable after relay path authentication')
    }
    // Log the refusal code because LAN-only success otherwise hides why relay was unavailable.
    log('info', 'Relay: desktop will not serve relay pairing', provision.error.code)
    const deviceToken = await exchangeTicket()
    assertActive(isDisposed)
    await dependencies.savePairedHost({ ...directHost(offer, hostId, hostName, now), deviceToken })
    await dependencies.clearJournal(activeJournal.metadata.journalId)
    recordWinnerDescriptor(dependencies, hostId, winner.status)
    return { hostId }
  }
  const installed = relayCredentialProvision.interpret(provision)
  const endpointsReply = await relayPairingEndpointsRead.request(winner.client, {
    installReqId: activeJournal.metadata.installReqId
  })
  const endpoints = relayPairingEndpointsRead.interpret(endpointsReply)
  assertCommittedInstall(endpoints.installStatus, installed)
  if (!endpoints.relay) {
    throw new Error('desktop returned no relay endpoint after credential install')
  }
  assertActive(isDisposed)
  activeJournal = await adoptExchangedToken(
    activeJournal,
    await exchangeTicket(),
    dependencies.saveJournal
  )
  journal = activeJournal
  assertActive(isDisposed)
  await dependencies.writeCredentialBundle(
    promotePairingJournalCredential({ journal: activeJournal, installed })
  )
  await dependencies.savePairedHost(relayHost(activeJournal, endpoints.relay))
  await dependencies.clearJournal(activeJournal.metadata.journalId)
  recordWinnerDescriptor(dependencies, hostId, winner.status)
  return { hostId }
}

// After save, record descriptors on the same serialized chain so pairing returns the adopted machine name.
// Swallow bookkeeping failures; the host is already committed.
function recordWinnerDescriptor(
  dependencies: Dependencies,
  hostId: string,
  status: HostStatusReply | null
): void {
  if (!status) {
    return
  }
  try {
    dependencies.recordDescriptorFromStatus(hostId, status)
  } catch {
    // Best-effort bookkeeping; the host is already saved.
  }
}

function assertActive(isDisposed: () => boolean): void {
  if (isDisposed()) {
    throw new Error('mobile pairing cancelled')
  }
}
