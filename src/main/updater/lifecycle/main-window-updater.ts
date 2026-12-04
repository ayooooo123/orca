import type { BrowserWindow } from 'electron'
import type { NativeSettingsProjection } from '../../core-desktop/native-settings-projection'
import type { PreQuitCleanupFailureMode, UpdateInstallMode } from './updater-state'
import type { OrcaRuntimeService } from '../../runtime/orca-runtime'

export function ensureAutoUpdaterConfigured(): Promise<void> {
  return Promise.resolve()
}

type UpdaterSetupHooks = {
  onBeforeUpdateQuit?: () => void | Promise<void>
  onBeforeUpdateQuitFailure?: PreQuitCleanupFailureMode
  updateInstallMode?: UpdateInstallMode
  isServeMode?: boolean
  hasWorkingAgents?: () => boolean
}

/** Upstream Stably auto-updater is disabled in this fork so local builds are never overwritten. */
export function setupHeadlessServeAutoUpdater(
  _nativeSettings: NativeSettingsProjection,
  _runtime: Pick<OrcaRuntimeService, 'getAgentStatusSnapshotFn'>,
  _options: UpdaterSetupHooks
): void {}

export function scheduleMainWindowAutoUpdaterSetup(
  _mainWindow: BrowserWindow,
  _nativeSettings: NativeSettingsProjection,
  _options?: UpdaterSetupHooks
): void {}
