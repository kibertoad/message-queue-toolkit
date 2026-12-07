import { InternalError } from '@lokalise/errors'

export class DoNotProcessMessageError extends InternalError.from<string>('DO_NOT_PROCESS_MESSAGE')<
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
