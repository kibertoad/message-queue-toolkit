import { InternalError } from '@lokalise/errors'

export class RetryMessageLaterError extends InternalError.from<string>('RETRY_MESSAGE_LATER')<
  Record<string, unknown> | undefined
> {
  override readonly code: string

  constructor(message: string, errorCode: string, details?: Record<string, unknown>) {
    super({
      message,
      details,
    })
    this.code = errorCode
  }
}
