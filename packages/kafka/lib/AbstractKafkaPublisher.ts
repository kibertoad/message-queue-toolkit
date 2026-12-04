import { InternalError } from '@lokalise/errors'
import { stringifyForLog } from '@lokalise/observability'
import { copyWithoutUndefined } from '@lokalise/universal-ts-utils/object/copyWithoutUndefined'
import { MessageSchemaContainer } from '@message-queue-toolkit/core'
import {
  jsonSerializer,
  type MessageToProduce,
  type ProduceOptions,
  Producer,
  stringSerializer,
} from '@platformatic/kafka'
import { AbstractKafkaService, type BaseKafkaOptions } from './AbstractKafkaService.ts'
import type {
  KafkaDependencies,
  RequestContext,
  SupportedMessageValuesForTopic,
  SupportedMessageValuesInputForTopic,
  SupportedTopics,
  TopicConfig,
} from './types.ts'

export type KafkaPublisherOptions<TopicsConfig extends TopicConfig[]> = BaseKafkaOptions &
  Omit<ProduceOptions<string, object, string, string>, 'serializers'> & {
    topicsConfig: TopicsConfig
  }

export type KafkaMessageOptions = Omit<
  MessageToProduce<string, object, string, string>,
  'topic' | 'value'
>

export abstract class AbstractKafkaPublisher<
  TopicsConfig extends TopicConfig[],
> extends AbstractKafkaService<TopicsConfig, KafkaPublisherOptions<TopicsConfig>> {
  private readonly schemaContainers: Record<string, MessageSchemaContainer<object>>

  private readonly producer: Producer<string, object, string, string>
  private isInitiated: boolean

  constructor(dependencies: KafkaDependencies, options: KafkaPublisherOptions<TopicsConfig>) {
    super(dependencies, options)
    this.isInitiated = false

    const topicsConfig = options.topicsConfig
    if (topicsConfig.length === 0) throw new Error('At least one topic must be defined')

    this.schemaContainers = {}
    for (const { topic, schema } of topicsConfig) {
      this.schemaContainers[topic] = new MessageSchemaContainer({
        messageSchemas: [{ schema }],
        messageDefinitions: [],
      })
    }

    // Undefined values must be stripped: as of @platformatic/kafka 2.1.0 they no longer override library defaults
    // (see https://github.com/platformatic/kafka/issues/288), so leaving them in would silently re-apply defaults
    // for connection-level options (e.g. requestTimeout) that callers expected to be controlled by `this.options.kafka`.
    this.producer = new Producer({
      ...copyWithoutUndefined({ ...this.options.kafka, ...this.options }),
      serializers: {
        key: stringSerializer,
        value: jsonSerializer,
        headerKey: stringSerializer,
        headerValue: stringSerializer,
      },
    })
  }

  async init(): Promise<void> {
    if (this.isInitiated) return

    try {
      await this.producer.listApis()
      this.isInitiated = true
    } catch (e) {
      throw InternalError.create({
        message: 'Producer init failed',
        code: 'KAFKA_PRODUCER_INIT_ERROR',
        cause: e,
      })
    }
  }

  async close(): Promise<void> {
    if (!this.isInitiated) return

    await this.producer.close()
    this.isInitiated = false
  }

  async publish<Topic extends SupportedTopics<TopicsConfig>>(
    topic: Topic,
    message: SupportedMessageValuesInputForTopic<TopicsConfig, Topic>,
    requestContext?: RequestContext,
    options?: KafkaMessageOptions,
  ): Promise<void> {
    const messageProcessingStartTimestamp = Date.now()

    const schemaResult = this.schemaContainers[topic]?.resolveSchema(message as object)
    if (!schemaResult) throw new Error(`Message schemas not found for topic: ${topic}`)
    if (schemaResult.error) throw schemaResult.error

    await this.init() // lazy init

    try {
      const parsedMessage = schemaResult.result.parse(message) as SupportedMessageValuesForTopic<
        TopicsConfig,
        Topic
      >

      const headers = {
        ...options?.headers,
        [this.resolveHeaderRequestIdField()]: requestContext?.reqId ?? '',
      }

      const kafkaMessage = { ...options, topic, value: parsedMessage, headers }
      await this.producer?.send({
        messages: [kafkaMessage],
      })

      this.handleMessageProcessed({
        message: kafkaMessage,
        processingResult: { status: 'published' },
        messageProcessingStartTimestamp,
      })
    } catch (error) {
      const errorDetails = {
        topic,
        message: stringifyForLog(message),
      }
      this.handleError(error, errorDetails)
      throw InternalError.create({
        message: `Error while publishing to Kafka: ${(error as Error).message}`,
        code: 'KAFKA_PUBLISH_ERROR',
        cause: error,
        details: errorDetails,
      })
    }
  }
}
