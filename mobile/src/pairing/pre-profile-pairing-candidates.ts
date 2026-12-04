import type { PairingOffer } from '../../../src/shared/remote-runtime/pairing/mobile-relay-pairing-offer'
import type { ConnectOptions } from '../transport/rpc/direct-rpc-connect'
import { attributePairingLogPath } from '../diagnostics/connection/pairing-log-path'
import type { createPairingRelayLogger } from '../diagnostics/connection/pairing-relay-log'
import { redactSocketEndpoint } from '../diagnostics/connection/socket-event-debug'
import type { MobileRelayPairingJournal } from './mobile-relay-pairing-journal'
import type { PairingCandidate } from './pairing-candidate-race'
import type {
  PairingCandidateClient,
  connectMobileRelayForPairing
} from './mobile-relay-physical-client'
import type { connectMobileP2PForPairing } from './mobile-p2p-physical-client'
import type { resolvePairingInviteThroughDirector } from './mobile-relay-invite-director'
import { createRecoveringPairingRelayCandidate } from './pairing-relay-candidate'

export function buildPreProfilePairingCandidates(args: {
  offer: PairingOffer
  connectOptions: ConnectOptions | undefined
  platform: string
  journal: MobileRelayPairingJournal | null
  clients: Set<PairingCandidateClient>
  log: ReturnType<typeof createPairingRelayLogger>
  connectDirect: (
    endpoint: string,
    token: string,
    publicKeyB64: string,
    options?: ConnectOptions
  ) => PairingCandidateClient
  connectP2P: typeof connectMobileP2PForPairing
  connectRelay: typeof connectMobileRelayForPairing
  resolveInviteDirector: typeof resolvePairingInviteThroughDirector
  onJournalUpdated: (next: MobileRelayPairingJournal) => Promise<void>
  now: () => number
}): PairingCandidate[] {
  const { offer, connectOptions, platform, clients, log } = args
  const directClient = args.connectDirect(offer.endpoint, offer.deviceToken, offer.publicKeyB64, {
    ...connectOptions,
    onLog: attributePairingLogPath('direct', connectOptions?.onLog)
  })
  clients.add(directClient)
  const candidates: PairingCandidate[] = [{ path: 'direct', client: directClient }]

  if (offer.p2p && platform !== 'web') {
    log('info', 'P2P: pairing candidate started', `${offer.p2p.peerPublicKeyB64.slice(0, 12)}…`)
    const p2pClient = args.connectP2P({
      p2p: offer.p2p,
      deviceToken: offer.deviceToken,
      desktopPublicKeyB64: offer.publicKeyB64,
      onLog: attributePairingLogPath('p2p', connectOptions?.onLog)
    })
    clients.add(p2pClient)
    candidates.push({ path: 'p2p', client: p2pClient })
  }

  let currentJournal = args.journal
  if (currentJournal) {
    log(
      'info',
      'Relay: pairing candidate started',
      redactSocketEndpoint(currentJournal.metadata.relay.cellUrl)
    )
    const relayClient = createRecoveringPairingRelayCandidate({
      journal: currentJournal,
      connect: (relay, onLog) =>
        args.connectRelay({
          relay,
          deviceToken: offer.deviceToken,
          desktopPublicKeyB64: offer.publicKeyB64,
          onLog
        }),
      resolveDirector: (relay) => args.resolveInviteDirector({ relay }),
      persistMove: async (relay) => {
        currentJournal = {
          ...currentJournal!,
          metadata: {
            ...currentJournal!.metadata,
            relay: {
              ...currentJournal!.metadata.relay,
              cellUrl: relay.cellUrl,
              assignmentEpoch: relay.assignmentEpoch
            }
          }
        }
        await args.onJournalUpdated(currentJournal)
      },
      now: args.now,
      onLog: attributePairingLogPath('relay', connectOptions?.onLog)
    })
    clients.add(relayClient)
    candidates.push({ path: 'relay', client: relayClient })
  }

  return candidates
}
