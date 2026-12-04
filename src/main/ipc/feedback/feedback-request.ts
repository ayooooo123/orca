import type {
  FeedbackImageAttachment,
  FeedbackRequestFailure
} from '../../../shared/feedback/feedback-submit-contract'

// Main-process feedback submission is disabled in this fork.
export const FEEDBACK_API_URL = 'https://orca.dev/v1/feedback'
const FEEDBACK_REQUEST_TIMEOUT_MS = 10_000

export type FeedbackSubmissionType = 'feedback' | 'crash'

export type FeedbackDiagnosticBundleAttachment = {
  bundleSubmissionId: string
  content: string
  bytes: number
  spanCount: number
}

export type FeedbackSubmitBody = {
  feedback: string
  submissionType: FeedbackSubmissionType
  githubLogin: string | null
  githubEmail: string | null
  appVersion: string
  platform: NodeJS.Platform
  osRelease: string
  arch: string
  diagnosticBundle?: FeedbackDiagnosticBundleAttachment
  images?: FeedbackImageAttachment[]
}

export async function postFeedback(
  _url: string,
  _body: FeedbackSubmitBody,
  _timeoutMs = FEEDBACK_REQUEST_TIMEOUT_MS,
  _readResponse?: (response: Response) => Promise<void>
): Promise<Response> {
  throw new Error('Feedback submission is disabled in this build.')
}

export function messageFromError(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

export function responseFailure(response: Response): FeedbackRequestFailure {
  return { status: response.status, error: `status ${response.status}` }
}

export function errorFailure(error: unknown): FeedbackRequestFailure {
  return { status: null, error: messageFromError(error) }
}
