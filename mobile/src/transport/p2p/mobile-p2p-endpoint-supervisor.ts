import type { HostP2PEndpoint, HostProfile } from '../../host-catalog/host-profile'
import type { ForegroundNudgeReason } from '../connection/connection-state'
import { MobileEndpointHysteresis } from '../connection/mobile-endpoint-hysteresis'
import type { StableLogicalRpcClient } from '../connection/stable-logical-rpc-client'
import { MobileE2EEAuthenticationError } from '../encryption/mobile-e2ee-v2-physical-channel'
import type { DirectReturnProbe } from '../relay/mobile-direct-return-probe'
import { MobileRelayDirectGraceTimer } from '../relay/mobile-relay-direct-grace-timer'
import { bareP2PBridge } from './bare-p2p-bridge'
import {
  BACKGROUND_SUSPEND_GRACE_MS,
  computeP2PRetryDelayMs,
  createP2PDirectReturnProbe,
  P2P_MIGRATE_TIMEOUT_MS,
  type MobileP2PEndpointSupervisorDependencies
} from './mobile-p2p-endpoint-types'
import type { MobileP2PRpcSession } from './mobile-p2p-rpc-session'

export type { MobileP2PEndpointSupervisorDependencies } from './mobile-p2p-endpoint-types'

/**
 * Coordinates Direct LAN/Tailscale <-> Holepunch HyperDHT P2P failover and LAN return probing
 * with zero Stably cloud dependency.
 */
export class MobileP2PEndpointSupervisor {
  private readonly hysteresis: MobileEndpointHysteresis
  private readonly directGrace: MobileRelayDirectGraceTimer
  private readonly directProbe: DirectReturnProbe
  private unsubscribeState: (() => void) | null = null
  private retryTimer: ReturnType<typeof setTimeout> | null = null
  private backgroundTimer: ReturnType<typeof setTimeout> | null = null
  private activeP2PSession: MobileP2PRpcSession | null = null
  private inFlight = false
  private foreground = true
  private held = true
  private stopped = false
  private retryAttempt = 0
  private lastLocalNetwork: string | null = null

  constructor(
    private readonly logical: StableLogicalRpcClient,
    private readonly host: HostProfile,
    private readonly p2p: HostP2PEndpoint,
    private readonly deps: MobileP2PEndpointSupervisorDependencies
  ) {
    this.hysteresis = new MobileEndpointHysteresis(deps.now())
    this.directGrace = new MobileRelayDirectGraceTimer(deps, logical, host.id, () => {
      void this.recoverP2P('direct-grace')
    })
    this.directProbe = createP2PDirectReturnProbe({
      deps,
      logical,
      hysteresis: this.hysteresis,
      isStopped: () => this.stopped,
      isInFlight: () => this.inFlight,
      isForeground: () => this.foreground,
      setInFlight: (value) => {
        this.inFlight = value
      },
      onDirectMigrated: async () => {
        this.activeP2PSession = null
        this.retryAttempt = 0
        this.logical.setRecoveryPath(null)
        await this.deps.recordGoodPath(this.host.id, 'direct')
      }
    })
  }

  async start(): Promise<void> {
    if (this.stopped) {
      return
    }
    this.lastLocalNetwork = await this.deps.readLocalNetwork().catch(() => null)
    if (this.stopped) {
      return
    }
    this.unsubscribeState = this.logical.onStateChange((state) => {
      this.handleLogicalStateChange(state)
    })
    await this.directGrace.loadLastGoodPath()
    if (this.stopped) {
      return
    }
    const state = this.logical.getState()
    if (state === 'disconnected' || state === 'reconnecting') {
      void this.recoverP2P('initial-disconnected')
    } else if (state === 'connecting' || state === 'handshaking') {
      this.directGrace.arm()
    } else if (state === 'connected') {
      this.directGrace.onConnected()
      this.directProbe.schedule()
    }
  }

  setForeground(foreground: boolean): void {
    if (this.stopped || this.foreground === foreground) {
      return
    }
    this.foreground = foreground
    if (foreground) {
      this.clearBackgroundTimer()
      this.directProbe.schedule()
      const state = this.logical.getState()
      if (state === 'disconnected' || state === 'reconnecting') {
        this.clearRetryTimer()
        void this.recoverP2P('foreground')
      }
      return
    }
    this.directProbe.stop()
    this.clearRetryTimer()
    this.clearBackgroundTimer()
    if (!this.held && this.logical.getActivePath() === 'p2p') {
      this.backgroundTimer = this.deps.setTimer(() => {
        this.backgroundTimer = null
        if (!this.stopped && !this.foreground && this.logical.getActivePath() === 'p2p') {
          this.logical.suspendActiveSession()
        }
      }, BACKGROUND_SUSPEND_GRACE_MS)
    }
  }

  setHeld(held: boolean): void {
    this.held = held
    if (held) {
      this.clearBackgroundTimer()
    }
  }

  demand(): void {
    if (this.stopped) {
      return
    }
    const state = this.logical.getState()
    if (state === 'disconnected' || state === 'reconnecting') {
      this.clearRetryTimer()
      void this.recoverP2P('demand')
    }
  }

  nudge(reason: ForegroundNudgeReason): void {
    if (this.stopped) {
      return
    }
    if (reason === 'network-change') {
      bareP2PBridge.notifyNetworkChanged()
      void this.handleNetworkChange()
      return
    }
    this.foreground = true
    this.clearBackgroundTimer()
    const state = this.logical.getState()
    if (state === 'connected' && this.logical.getActivePath() === 'p2p') {
      this.activeP2PSession?.probeLivenessNow?.()
      this.directProbe.schedule()
      return
    }
    if (state === 'disconnected' || state === 'reconnecting') {
      this.clearRetryTimer()
      void this.recoverP2P(`nudge:${reason}`)
    }
  }

  stop(): void {
    if (this.stopped) {
      return
    }
    this.stopped = true
    this.unsubscribeState?.()
    this.unsubscribeState = null
    this.directGrace.stop()
    this.directProbe.stop()
    this.clearRetryTimer()
    this.clearBackgroundTimer()
    this.activeP2PSession = null
  }

  private handleLogicalStateChange(state: string): void {
    if (this.stopped) {
      return
    }
    if (state === 'connected') {
      this.retryAttempt = 0
      this.clearRetryTimer()
      this.logical.setRecoveryPath(null)
      this.directGrace.onConnected()
      if (this.logical.getActivePath() === 'p2p') {
        this.directProbe.schedule()
      } else {
        this.directProbe.stop()
      }
      return
    }
    if (state === 'connecting' || state === 'handshaking') {
      if (this.logical.getActivePath() !== 'p2p') {
        this.directGrace.arm()
      }
      return
    }
    if (state === 'auth-failed') {
      this.directGrace.clear()
      this.clearRetryTimer()
      this.logical.setPairingRejected(true)
      return
    }
    if ((state === 'disconnected' || state === 'reconnecting') && this.foreground) {
      if (!this.inFlight) {
        void this.recoverP2P(`state:${state}`)
      }
    }
  }

  private async handleNetworkChange(): Promise<void> {
    await this.directGrace.refreshLastGoodPath()
    const nextLocal = await this.deps.readLocalNetwork().catch(() => null)
    if (this.stopped) {
      return
    }
    const arrivedOnNewLan = nextLocal !== null && nextLocal !== this.lastLocalNetwork
    this.lastLocalNetwork = nextLocal
    if (arrivedOnNewLan && this.logical.getActivePath() === 'p2p') {
      this.directProbe.arrive()
    }
    const state = this.logical.getState()
    if (this.foreground && (state === 'disconnected' || state === 'reconnecting')) {
      this.clearRetryTimer()
      void this.recoverP2P('network-change')
    }
  }

  private async recoverP2P(trigger: string): Promise<void> {
    if (this.stopped || this.inFlight || !this.foreground) {
      return
    }
    if (this.logical.getState() === 'connected') {
      return
    }
    this.inFlight = true
    this.directGrace.clear()
    this.clearRetryTimer()
    this.retryAttempt += 1
    this.logical.setRecoveryPath('p2p', this.retryAttempt)

    const session = this.deps.openP2P(this.p2p)
    try {
      await this.logical.migrateTo(
        session,
        'p2p',
        P2P_MIGRATE_TIMEOUT_MS,
        () => this.stopped || this.logical.getState() === 'connected'
      )
      if (this.stopped) {
        session.close()
        return
      }
      this.activeP2PSession = session
      this.retryAttempt = 0
      this.logical.setRecoveryPath(null)
      this.deps.onLog?.({
        id: `p2p-connected-${this.deps.now()}`,
        ts: this.deps.now(),
        level: 'success',
        code: 'direct-connected',
        path: 'p2p',
        message: 'Connected via Holepunch P2P',
        detail: trigger
      })
      await this.deps.recordGoodPath(this.host.id, 'p2p')
      this.directProbe.schedule()
    } catch (error) {
      session.close()
      const failure =
        session.getFailure() ?? (error instanceof Error ? error : new Error(String(error)))
      if (failure instanceof MobileE2EEAuthenticationError) {
        this.logical.setPairingRejected(true)
        this.logical.setRecoveryPath(null)
        return
      }
      this.deps.onLog?.({
        id: `p2p-retry-${this.deps.now()}`,
        ts: this.deps.now(),
        level: 'warn',
        code: 'retry-scheduled',
        path: 'p2p',
        message: 'Holepunch P2P dial failed; retrying',
        detail: `${trigger}: ${failure.message}`
      })
      this.scheduleRetry()
    } finally {
      this.inFlight = false
    }
  }

  private scheduleRetry(): void {
    if (this.stopped || !this.foreground || this.retryTimer) {
      return
    }
    const delayMs = computeP2PRetryDelayMs(this.retryAttempt)
    this.retryTimer = this.deps.setTimer(() => {
      this.retryTimer = null
      void this.recoverP2P('retry-timer')
    }, delayMs)
  }

  private clearRetryTimer(): void {
    if (this.retryTimer) {
      this.deps.clearTimer(this.retryTimer)
      this.retryTimer = null
    }
  }

  private clearBackgroundTimer(): void {
    if (this.backgroundTimer) {
      this.deps.clearTimer(this.backgroundTimer)
      this.backgroundTimer = null
    }
  }
}
