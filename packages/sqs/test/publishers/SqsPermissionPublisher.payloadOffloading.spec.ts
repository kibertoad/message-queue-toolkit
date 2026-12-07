import type { S3 } from '@aws-sdk/client-s3'
import type { Message, SQSClient } from '@aws-sdk/client-sqs'
import { waitAndRetry } from '@lokalise/universal-ts-utils/waitAndRetry'
import type {
  OffloadedPayloadPointerPayload,
  SinglePayloadStoreConfig,
} from '@message-queue-toolkit/core'
import { S3PayloadStore } from '@message-queue-toolkit/s3-payload-store'
import { OFFLOADED_PAYLOAD_SIZE_ATTRIBUTE } from '@message-queue-toolkit/sqs'
import type { AwilixContainer } from 'awilix'
import { asValue } from 'awilix'
import { Consumer } from 'sqs-consumer'
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import type { PERMISSIONS_ADD_MESSAGE_TYPE } from '../consumers/userConsumerSchemas.ts'
import { getObjectContent } from '../utils/s3Utils.ts'
import type { TestAwsResourceAdmin } from '../utils/testAdmin.ts'
import type { Dependencies } from '../utils/testContext.ts'
import { registerDependencies } from '../utils/testContext.ts'

import { SqsPermissionPublisher } from './SqsPermissionPublisher.ts'

const queueName = 'payloadOffloadingTestQueue'

describe('SqsPermissionPublisher - payload offloading', () => {
  describe('publish', () => {
    const largeMessageSizeThreshold = 1024 // Messages larger than 1KB shall be offloaded
    const s3BucketName = 'payload-offloading-test-bucket'

    let diContainer: AwilixContainer<Dependencies>
    let sqsClient: SQSClient
    let s3: S3
    let testAdmin: TestAwsResourceAdmin

    let payloadStoreConfig: SinglePayloadStoreConfig
    let publisher: SqsPermissionPublisher
    let consumer: Consumer
    let receivedSqsMessages: Message[]

    beforeAll(async () => {
      diContainer = await registerDependencies({
        permissionPublisher: asValue(() => undefined),
        permissionConsumer: asValue(() => undefined),
      })
      sqsClient = diContainer.cradle.sqsClient
      s3 = diContainer.cradle.s3
      testAdmin = diContainer.cradle.testAdmin

      await testAdmin.createBucket(s3BucketName)
      payloadStoreConfig = {
        messageSizeThreshold: largeMessageSizeThreshold,
        store: new S3PayloadStore(diContainer.cradle, { bucketName: s3BucketName }),
        storeName: 's3',
      }
    })
    beforeEach(async () => {
      await testAdmin.deleteQueues(queueName)
      const { queueUrl } = await testAdmin.createQueue(queueName)

      receivedSqsMessages = []
      consumer = Consumer.create({
        queueUrl,
        handleMessage: (message: Message) => {
          if (message === null) {
            return Promise.resolve(message)
          }
          receivedSqsMessages.push(message)
          return Promise.resolve(message)
        },
        sqs: sqsClient,
        messageAttributeNames: [OFFLOADED_PAYLOAD_SIZE_ATTRIBUTE],
      })
      publisher = new SqsPermissionPublisher(diContainer.cradle, {
        creationConfig: { queue: { QueueName: queueName } },
        payloadStoreConfig,
      })

      consumer.start()
      await publisher.init()
    })
    afterEach(async () => {
      await publisher.close()
      consumer.stop()
    })
    afterAll(async () => {
      const { awilixManager } = diContainer.cradle
      await awilixManager.executeDispose()
      await diContainer.dispose()
    })

    it('offloads large message payload to payload store', async () => {
      const message = {
        id: '1',
        messageType: 'add',
        metadata: { largeField: 'a'.repeat(largeMessageSizeThreshold) },
      } satisfies PERMISSIONS_ADD_MESSAGE_TYPE
      expect(JSON.stringify(message).length).toBeGreaterThan(largeMessageSizeThreshold)

      await publisher.publish(message)

      // The handler spy exposes that the message took the offloading path, so tests can
      // assert offloading happened without inspecting the store directly.
      const spyResult = await publisher.handlerSpy.waitForMessageWithId('1', 'published')
      expect(spyResult.processingResult).toEqual({ status: 'published', offloaded: true })
      await waitAndRetry(() => receivedSqsMessages.length > 0)

      // Check that the published message's body is a pointer to the offloaded payload.
      expect(receivedSqsMessages.length).toBe(1)
      const parsedReceivedMessageBody = JSON.parse(receivedSqsMessages[0]!.Body!)

      // Check that message contains both new payloadRef format and legacy format for backward compatibility
      expect(parsedReceivedMessageBody).toMatchObject({
        // New format
        payloadRef: {
          id: expect.any(String),
          store: 's3',
          size: expect.any(Number),
        },
        // Legacy format for backward compatibility
        offloadedPayloadPointer: expect.any(String),
        offloadedPayloadSize: expect.any(Number), //The actual size of the offloaded message is larger than JSON.stringify(message) because of the additional metadata (timestamp, retry count) that is added internally.
      })

      // Verify that the legacy and new format contain the same information
      expect(parsedReceivedMessageBody.offloadedPayloadPointer).toBe(
        parsedReceivedMessageBody.payloadRef.id,
      )
      expect(parsedReceivedMessageBody.offloadedPayloadSize).toBe(
        parsedReceivedMessageBody.payloadRef.size,
      )

      // Check that the published message had offloaded payload indicator.
      const receivedMessageAttributes = receivedSqsMessages[0]!.MessageAttributes
      expect(receivedMessageAttributes).toBeDefined()
      expect(receivedMessageAttributes![OFFLOADED_PAYLOAD_SIZE_ATTRIBUTE]).toBeDefined()

      // Make sure the payload was offloaded to the S3 bucket.
      const offloadedPayloadPointer = (parsedReceivedMessageBody as OffloadedPayloadPointerPayload)
        .payloadRef!.id
      await expect(
        getObjectContent(s3, s3BucketName, offloadedPayloadPointer),
      ).resolves.toBeDefined()
    })

    it('does not flag small messages as offloaded', async () => {
      const message = {
        id: '2',
        messageType: 'add',
      } satisfies PERMISSIONS_ADD_MESSAGE_TYPE
      expect(JSON.stringify(message).length).toBeLessThan(largeMessageSizeThreshold)

      await publisher.publish(message)

      const spyResult = await publisher.handlerSpy.waitForMessageWithId('2', 'published')
      // `offloaded` is omitted entirely for inline messages, so the exact-match holds.
      expect(spyResult.processingResult).toEqual({ status: 'published' })
      await waitAndRetry(() => receivedSqsMessages.length > 0)

      // Small messages are sent inline, not as an offloaded-payload pointer.
      expect(receivedSqsMessages.length).toBe(1)
      const parsedReceivedMessageBody = JSON.parse(receivedSqsMessages[0]!.Body!)
      expect(parsedReceivedMessageBody.payloadRef).toBeUndefined()
      expect(parsedReceivedMessageBody.offloadedPayloadPointer).toBeUndefined()
      expect(parsedReceivedMessageBody.id).toBe('2')
    })
  })
})
