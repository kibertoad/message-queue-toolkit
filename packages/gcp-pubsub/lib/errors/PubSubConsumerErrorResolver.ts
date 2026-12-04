import { types } from 'node:util'
import { type ErrorDetails, InternalError } from '@lokalise/errors'
import { isStandardizedError } from '@lokalise/universal-ts-utils/type/isStandardizedError'
import type { ErrorResolver } from '@message-queue-toolkit/core'
import { MessageInvalidFormatError, MessageValidationError } from '@message-queue-toolkit/core'
import { ZodError } from 'zod/v4'

export class PubSubConsumerErrorResolver implements ErrorResolver {
  public processError(error: unknown): InternalError<ErrorDetails | undefined> {
    if (types.isNativeError(error) && error?.name === 'SyntaxError') {
      return new MessageInvalidFormatError({
        message: error.message,
      })
    }
    if (error instanceof ZodError) {
      return new MessageValidationError({
        message: error.message,
        details: {
          error: error.issues,
        },
      })
    }
    if (isStandardizedError(error)) {
      return InternalError.create({
        message: error.message,
        code: error.code,
        cause: error,
      })
    }
    return InternalError.create({
      message: 'Error processing message',
      code: 'INTERNAL_ERROR',
      cause: error,
    })
  }
}
