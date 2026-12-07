import type { Either } from '@lokalise/universal-ts-utils/either'
import type { ErrorResolver } from '@message-queue-toolkit/core'
import { isMessageError, type MessageInvalidFormatError } from '@message-queue-toolkit/core'
import type { PubSubMessage } from '../types/MessageTypes.ts'
import { readPubSubMessage } from './pubSubMessageReader.ts'

export function deserializePubSubMessage(
  message: PubSubMessage,
  errorResolver: ErrorResolver,
): Either<MessageInvalidFormatError, unknown> {
  const readResult = readPubSubMessage(message)

  if (readResult.error) {
    const resolvedError = errorResolver.processError(readResult.error)
    if (isMessageError(resolvedError)) {
      return { error: resolvedError }
    }
    return readResult
  }

  return readResult
}
