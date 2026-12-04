import type { OrcaRuntimeService } from '../../runtime/orca-runtime'
import type { OrcaRuntimeRpcServer } from '../../runtime/rpc/server/runtime-rpc'

/** Cloud push gateway is disabled in this fork. */
export function startOrcadDesktopPushService(
  _runtime: OrcaRuntimeService,
  _runtimeRpc: OrcaRuntimeRpcServer
): void {}
