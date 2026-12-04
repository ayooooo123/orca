import type { OrcaRuntimeRpcServer } from '../../runtime/rpc/server/runtime-rpc'

// Cloud push gateway is disabled in this fork (Holepunch P2P replaces Stably cloud transport).
export function startDesktopPushService(_runtimeRpc: OrcaRuntimeRpcServer): void {}
