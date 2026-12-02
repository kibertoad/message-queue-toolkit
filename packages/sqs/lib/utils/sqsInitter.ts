import type { QueueAttributeName, SQSClient } from '@aws-sdk/client-sqs'
import { SetQueueAttributesCommand, TagQueueCommand } from '@aws-sdk/client-sqs'
import type { CommonLogger, ErrorReporter } from '@lokalise/observability'
import type { DeletionConfig } from '@message-queue-toolkit/core'
import {
  isProduction,
  isStartupResourcePollingEnabled,
  waitForResource,
} from '@message-queue-toolkit/core'

import type { SQSCreationConfig, SQSQueueLocatorType } from '../sqs/AbstractSqsService.ts'

import {
  assertQueue,
  deleteQueue,
  getQueueAttributes,
  resolveQueueUrlFromLocatorConfig,
  validateFifoQueueName,
} from './sqsUtils.ts'

export type InitSqsResult = {
  queueArn: string
  queueUrl: string
  queueName: string
}

export type InitSqsExtraParams = {
  logger?: CommonLogger
  errorReporter?: ErrorReporter
  /**
   * Callback invoked when queue becomes available in non-blocking mode.
   * Only called when startupResourcePolling.nonBlocking is true and queue was not immediately available.
   */
  onQueueReady?: (result: { queueArn: string }) => void
}

export async function deleteSqs(
  sqsClient: SQSClient,
  deletionConfig: DeletionConfig,
  creationConfig: SQSCreationConfig,
) {
  if (!deletionConfig.deleteIfExists) {
    return
  }

  if (isProduction() && !deletionConfig.forceDeleteInProduction) {
    throw new Error(
      'You are running autodeletion in production. This can and probably will cause a loss of data. If you are absolutely sure you want to do this, please set deletionConfig.forceDeleteInProduction to true',
    )
  }

  if (!creationConfig.queue.QueueName) {
    throw new Error('QueueName must be set for automatic deletion')
  }

  await deleteQueue(
    sqsClient,
    creationConfig.queue.QueueName,
    deletionConfig.waitForConfirmation !== false,
  )
}

export async function updateQueueAttributes(
  sqsClient: SQSClient,
  queueUrl: string,
  attributes: Partial<Record<QueueAttributeName, string>> = {},
) {
  const command = new SetQueueAttributesCommand({
    QueueUrl: queueUrl,
    Attributes: attributes,
  })
  await sqsClient.send(command)
}

export async function updateQueueTags(
  sqsClient: SQSClient,
  queueUrl: string,
  tags: Record<string, string> | undefined = {},
) {
  const command = new TagQueueCommand({
    QueueUrl: queueUrl,
    Tags: tags,
  })
  await sqsClient.send(command)
}

export async function initSqs(
  sqsClient: SQSClient,
  locatorConfig?: Partial<SQSQueueLocatorType>,
  creationConfig?: SQSCreationConfig,
  isFifoQueue?: boolean,
  extraParams?: InitSqsExtraParams,
): Promise<InitSqsResult | undefined> {
  // reuse existing queue only
  if (locatorConfig) {
    const queueUrl = await resolveQueueUrlFromLocatorConfig(sqsClient, locatorConfig)

    const startupResourcePolling = locatorConfig.startupResourcePolling

    let queueArn: string | undefined

    // If startup resource polling is enabled, poll for queue to become available
    if (isStartupResourcePollingEnabled(startupResourcePolling)) {
      const result = await waitForResource({
        config: startupResourcePolling,
        resourceName: `SQS queue ${queueUrl}`,
        logger: extraParams?.logger,
        errorReporter: extraParams?.errorReporter,
        onResourceAvailable: (arn) => {
          if (arn) {
            extraParams?.onQueueReady?.({ queueArn: arn })
          }
        },
        checkFn: async () => {
          const checkResult = await getQueueAttributes(sqsClient, queueUrl, ['QueueArn'])
          if (checkResult.error === 'not_found') {
            return { isAvailable: false }
          }

          return { isAvailable: true, result: checkResult.result?.attributes?.QueueArn }
        },
      })

      queueArn = result
    } else {
      // Original behavior: check once and fail immediately if not found
      const checkResult = await getQueueAttributes(sqsClient, queueUrl, ['QueueArn'])

      if (checkResult.error === 'not_found') {
        throw new Error(`Queue with queueUrl ${queueUrl} does not exist.`)
      }

      queueArn = checkResult.result?.attributes?.QueueArn
    }

    // In non-blocking mode, queueArn may be undefined if resource wasn't immediately available
    if (!queueArn && !startupResourcePolling?.nonBlocking) {
      throw new Error('Queue ARN was not set')
    }

    const splitUrl = queueUrl.split('/')
    // biome-ignore lint/style/noNonNullAssertion: It's ok
    const queueName = splitUrl[splitUrl.length - 1]!

    // Validate FIFO queue name consistency
    if (isFifoQueue !== undefined) {
      validateFifoQueueName(queueName, isFifoQueue)
    }

    return queueArn ? { queueArn, queueUrl, queueName } : undefined
  }

  // create new queue if does not exist
  if (!creationConfig?.queue.QueueName) {
    throw new Error('queueConfig.QueueName is mandatory when locator is not provided')
  }

  // create new queue
  const { queueUrl, queueArn } = await assertQueue(
    sqsClient,
    creationConfig.queue,
    {
      topicArnsWithPublishPermissionsPrefix: creationConfig.topicArnsWithPublishPermissionsPrefix,
      updateAttributesIfExists: creationConfig.updateAttributesIfExists,
      forceTagUpdate: creationConfig.forceTagUpdate,
      policyConfig: creationConfig.policyConfig,
    },
    isFifoQueue,
  )
  const queueName = creationConfig.queue.QueueName

  return { queueUrl, queueArn, queueName }
}
