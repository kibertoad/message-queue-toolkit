import { InternalError } from '@lokalise/errors'

// biome-ignore lint/suspicious/noExplicitAny: This is expected
export type FreeformRecord = Record<string, any>

export type CommonErrorParams = {
  message: string
  details?: FreeformRecord
}

export class MessageInvalidFormatError extends InternalError.from<string>('MESSAGE_INVALID_FORMAT')<
  FreeformRecord | undefined
> {
  constructor(params: CommonErrorParams) {
    super({
      message: params.message,
      details: params.details,
    })
    this.name = 'MessageInvalidFormat'
  }
}

export class MessageValidationError extends InternalError.from<string>('MESSAGE_VALIDATION_ERROR')<
  FreeformRecord | undefined
> {
  constructor(params: CommonErrorParams) {
    super({
      message: params.message,
      details: params.details,
    })
    this.name = 'MessageValidationError'
  }
}

export function isMessageError(
  err: Error | undefined,
): err is MessageValidationError | MessageInvalidFormatError {
  return (
    (err && (err.name === 'MessageValidationError' || err.name === 'MessageInvalidFormat')) ?? false
  )
}
