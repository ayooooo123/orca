import { afterEach, describe, expect, it, vi } from 'vitest'
import type { GlobalSettings } from '../../shared/settings/global-settings-types'
import { getDefaultSettings } from '../../shared/orca-profiles/constants'
import { isConsentEnvOverridden, resolveConsent, telemetryAtLaunch } from './consent'

const settings = (telemetry: GlobalSettings['telemetry']): GlobalSettings => ({
  ...getDefaultSettings('/home'),
  telemetry
})

afterEach(() => vi.unstubAllEnvs())

describe('telemetry consent (disabled in this fork)', () => {
  it('always resolves disabled even when persisted settings opted in', () => {
    const t: GlobalSettings['telemetry'] = {
      optedIn: true,
      installId: 'i',
      existedBeforeTelemetryRelease: false
    }
    expect(isConsentEnvOverridden()).toBe(true)
    expect(resolveConsent(settings(t))).toEqual({
      effective: 'disabled',
      reason: 'orca_disabled'
    })
    expect(
      telemetryAtLaunch(settings(t), new Date(2026, 10, 19, 12))?.sharingResumedDay
    ).toBeUndefined()
  })
})
