import type { ConnectionLogSink } from '../../diagnostics/connection/connection-log-types'
import type { HostP2PEndpoint } from '../../host-catalog/host-profile'
import type { ScheduleTimer } from '../../platform/timer-scheduler'
import type { HostGoodPath } from '../connection/host-path-memory'
import type { MobileEndpointHysteresis } from '../connection/mobile-endpoint-hysteresis'
import type {
  MobileConnectionPath,
  StableLogicalRpcClient
} from '../connection/stable-logical-rpc-client'
import { DirectReturnProbe } from '../relay/mobile-direct-return-probe'
import type { RpcClient } from '../rpc/rpc-client-contract'
import type { MobileP2PRpcSession } from './mobile-p2p-rpc-session'

export const INITIAL_RETRY_DELAY_MS = 1_500
export const MAX_RETRY_DELAY_MS = 30_000
export const P2P_MIGRATE_TIMEOUT_MS = 20_000
export const BACKGROUND_SUSPEND_GRACE_MS = 15_000

export type MobileP2PEndpointSupervisorDependencies = {
  openDirect: () => RpcClient
  directPath: Exclude<MobileConnectionPath, 'relay' | 'p2p'>
  directProbeTimeoutMs: number
  directUnavailable?: boolean
  openP2P: (p2p: HostP2PEndpoint) => MobileP2PRpcSession
  lastGoodPathWasDirectHere: (hostId: string) => Promise<boolean>
  recordGoodPath: (hostId: string, path: HostGoodPath) => Promise<void>
  readLocalNetwork: () => Promise<string | null>
  now: () => number
  setTimer: ScheduleTimer
  clearTimer: typeof clearTimeout
  onLog?: ConnectionLogSink
}

export function computeP2PRetryDelayMs(retryAttempt: number): number {
  return Math.min(MAX_RETRY_DELAY_MS, INITIAL_RETRY_DELAY_MS * 2 ** Math.max(0, retryAttempt - 1))
}

export function p2pConnectedLogEntry(now: number, trigger: string) {
  return {
    id: `p2p-connected-${now}`,
    ts: now,
    level: 'success' as const,
    code: 'direct-connected' as const,
    path: 'p2p' as const,
    message: 'Connected via Holepunch P2P',
    detail: trigger
  }
}

export function p2pRetryLogEntry(now: number, trigger: string, message: string) {
  return {
    id: `p2p-retry-${now}`,
    ts: now,
    level: 'warn' as const,
    code: 'retry-scheduled' as const,
    path: 'p2p' as const,
    message: 'Holepunch P2P dial failed; retrying',
    detail: `${trigger}: ${message}`
  }
}

export function createP2PDirectReturnProbe(args: {
  deps: MobileP2PEndpointSupervisorDependencies
  logical: StableLogicalRpcClient
  hysteresis: MobileEndpointHysteresis
  isStopped: () => boolean
  isInFlight: () => boolean
  isForeground: () => boolean
  setInFlight: (value: boolean) => void
  onDirectMigrated: () => Promise<void>
}): DirectReturnProbe {
  const { deps, logical } = args
  return new DirectReturnProbe(
    {
      now: deps.now,
      setTimer: deps.setTimer,
      clearTimer: deps.clearTimer,
      openDirect: deps.openDirect,
      directPath: deps.directPath,
      directProbeTimeoutMs: deps.directProbeTimeoutMs
    },
    {
      hysteresis: args.hysteresis,
      canSchedule: () =>
        !args.isStopped() &&
        !deps.directUnavailable &&
        args.isForeground() &&
        logical.getActivePath() === 'p2p' &&
        logical.getState() === 'connected',
      canAttempt: () => !args.isStopped() && !args.isInFlight() && args.isForeground(),
      beginOperation: () => args.setInFlight(true),
      migrate: (client, path, shouldAbort) =>
        logical.migrateTo(client, path, undefined, shouldAbort),
      onDirectMigrated: args.onDirectMigrated,
      afterProbe: () => args.setInFlight(false)
    }
  )
}
