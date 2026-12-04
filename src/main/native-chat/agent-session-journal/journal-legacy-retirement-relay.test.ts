import { expect, it } from 'vitest'
import { isTelemetryEnabled } from '../../telemetry/client'

it('never enables PostHog telemetry relay in this fork', () => {
  expect(isTelemetryEnabled()).toBe(false)
})
