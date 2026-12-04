import type { BrowserWindow } from 'electron'
import { describe, expect, it } from 'vitest'
import type { NativeSettingsProjection } from '../../core-desktop/native-settings-projection'
import {
  ensureAutoUpdaterConfigured,
  scheduleMainWindowAutoUpdaterSetup
} from './main-window-updater'

describe('scheduleMainWindowAutoUpdaterSetup (disabled in this fork)', () => {
  it('stays a no-op so local fork builds are never auto-updated from upstream', async () => {
    await expect(ensureAutoUpdaterConfigured()).resolves.toBeUndefined()
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: No-op stub never dereferences window or settings parameters.
    const fakeWindow = {} as BrowserWindow
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: No-op stub never dereferences window or settings parameters.
    const fakeSettings = {} as NativeSettingsProjection
    expect(() => scheduleMainWindowAutoUpdaterSetup(fakeWindow, fakeSettings)).not.toThrow()
  })
})
