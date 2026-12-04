# Upgrading Guide

## Upgrading </br> `core` `28.x.x` -> `29.0.0` </br> `sqs` `28.x.x` -> `29.0.0` </br> `sns` `28.x.x` -> `29.0.0` </br> `amqp` `26.x.x` -> `27.0.0` </br> `gcp-pubsub` `5.x.x` -> `6.0.0` </br> `kafka` `3.x.x` -> `4.0.0`

### Description of Breaking Changes

- **`@lokalise/node-core` is no longer a dependency.** Errors come from `@lokalise/errors`, and
  `Either` and the other utilities from `@lokalise/universal-ts-utils`.

- **Errors thrown or returned by the toolkit are `InternalError`s from `@lokalise/errors`.** This
  covers `MessageValidationError`, `MessageInvalidFormatError`, `DoNotProcessMessageError`,
  `RetryMessageLaterError`, the errors returned by the consumer error resolvers, and the errors the
  publishers, initters and `DomainEventEmitter` throw. They are no longer node-core
  `InternalError`s, so `instanceof InternalError` and `isInternalError()` from node-core no longer
  match them. Use `InternalError.isInstance()` from `@lokalise/errors`.

- **The error code is read from `code`.** `errorCode` remains as a deprecated getter, so it is not
  an own property: it is missing from `JSON.stringify(error)`, from logged error objects and from
  `toMatchObject`/`toEqual` assertions. Update log queries and tests that match on `errorCode`.

- **Error `name` changed.** Errors that were plain node-core `InternalError`s are now named
  `InternalError<CODE>`, for example `InternalError<SQS_PUBLISH_ERROR>`, instead of
  `InternalError`.

- **`ErrorResolver.processError` returns `InternalError` from `@lokalise/errors`.** A custom
  resolver has to build its errors with `@lokalise/errors`. `sqs`, `sns`, `amqp` and `gcp-pubsub`
  rely on this, so their `@message-queue-toolkit/core` peer range is now `>=29.0.0`.

### Migration Steps

```bash
npm install @lokalise/errors @lokalise/universal-ts-utils
```

```diff
-import { InternalError, isInternalError, type Either } from '@lokalise/node-core'
+import { InternalError } from '@lokalise/errors'
+import type { Either } from '@lokalise/universal-ts-utils/either'

-if (isInternalError(error) && error.errorCode === 'SQS_PUBLISH_ERROR') {
+if (InternalError.isInstance(error) && error.code === 'SQS_PUBLISH_ERROR') {
```

A custom `ErrorResolver`:

```diff
-return new InternalError({ message: 'Error processing message', errorCode: 'INTERNAL_ERROR', cause: error })
+return InternalError.create({ message: 'Error processing message', code: 'INTERNAL_ERROR', cause: error })
```

## Upgrading </br> `core` `27.x.x` -> `28.0.0` </br> `sqs` `27.x.x` -> `28.0.0` </br> `sns` `27.x.x` -> `28.0.0` </br> `amqp` `25.x.x` -> `26.0.0` </br> `gcp-pubsub` `4.x.x` -> `5.0.0` </br> `kafka` `2.x.x` -> `3.0.0`

### Description of Breaking Changes

- **Logging, error reporting and tracing types now come from `@lokalise/observability`** instead of
  `@lokalise/node-core`: `CommonLogger`, `ErrorReporter` and `TransactionObservabilityManager`. The
  injected dependencies keep their shape, so a `pino` logger, `app.log` or a logger typed with
  node-core's `CommonLogger` can still be passed as `logger`, and existing error reporters and
  transaction managers keep working.

- **`logger` on the base classes is typed with the narrower `CommonLogger`.** It has the log methods,
  `level` and `child`, but no `isLevelEnabled` and no `msgPrefix`. This affects the public `logger`
  of every queue service built on `AbstractQueueService` (SQS, SNS, AMQP and Pub/Sub consumers and
  publishers) and the protected `logger` of the Kafka consumers and publishers. A subclass that calls
  `this.logger.isLevelEnabled()`, or passes `this.logger` where node-core's `CommonLogger` is
  expected, no longer compiles.

- **`ErrorResolver` is exported from `@message-queue-toolkit/core`.** Its shape is unchanged, and
  `sqs`, `sns`, `amqp` and `gcp-pubsub` now import it from there, so their
  `@message-queue-toolkit/core` peer range is now `>=28.0.0`.

- **Log output changed.** Errors are logged under `err` instead of `error`, with the error's message
  as `msg` when no other message is given. Values serialized for logs, such as `messageMetadata`,
  `eventMetadata` and Kafka message payloads, are no longer wrapped in extra quotes. Kafka error
  reports no longer repeat the serialized error in their `context`. Update log queries or alerts
  that match on these fields.

- **`pino` is now a peer dependency through `@lokalise/observability`** (`>=9.14.0`). npm and pnpm
  install it automatically when it is missing.

- **Minimum Node.js raised to `>=24.13.1`** in `core`, `sqs`, `sns`, `amqp`, `gcp-pubsub` and `kafka`,
  the version `@lokalise/observability` requires.

### Migration Steps

The toolkit depends on `@lokalise/observability`, but code that imports from it, as in the examples
below, needs it as its own dependency:

```bash
npm install @lokalise/observability
```

Replace logger methods that are gone with the helper from `@lokalise/observability`:

```diff
+import { isLevelEnabled } from '@lokalise/observability'

-if (this.logger.isLevelEnabled('debug')) {
+if (isLevelEnabled(this.logger, 'debug')) {
```

Import the types from their new packages:

```diff
-import type { CommonLogger, ErrorReporter, ErrorResolver } from '@lokalise/node-core'
+import type { CommonLogger, ErrorReporter } from '@lokalise/observability'
+import type { ErrorResolver } from '@message-queue-toolkit/core'
```

A test double implementing `CommonLogger` can drop `isLevelEnabled` and `msgPrefix`, or be replaced
with `NoopLogger` from `@lokalise/observability`.

## Upgrading </br> `schemas` `8.0.0` -> `8.1.0`

### Description of Changes

- **The event payload schema constraint was relaxed to accept a union of object variants.**
  `enrichMessageSchemaWithBase`, `enrichMessageSchemaWithBaseStrict`, `enrichEventSchemaWithBase`
  and `getMessageType` previously required the payload schema to be a `ZodObject`. They now accept
  any `EventPayloadSchema` — an object schema **or** a union of object schemas — while still
  rejecting bare scalars (`z.string()`) and `z.any()`. This lets an event model a payload that is
  either a single item or a batch of items.

- **Type-argument arity dropped from three to two.** Relaxing the constraint removed the internal
  `Y extends ZodRawShape` type parameter from those four functions. Call sites that rely on
  inference — the overwhelmingly common case — are unaffected. Only code that passes **explicit**
  type arguments needs updating:

  ```diff
  -enrichMessageSchemaWithBase<typeof PAYLOAD_SCHEMA, PayloadShape, 'my.event'>('my.event', PAYLOAD_SCHEMA)
  +enrichMessageSchemaWithBase<typeof PAYLOAD_SCHEMA, 'my.event'>('my.event', PAYLOAD_SCHEMA)
  ```

## Upgrading </br> `metrics` `4.x.x` -> `5.0.0`

### Description of Breaking Changes

- **The Prometheus client peer dependency changed from `prom-client` to `@prometheus-io/client`.** `prom-client` is
  deprecated: it moved to the Prometheus org and is published as `@prometheus-io/client`, starting at version
  `0.16.0`. The peer range is now `@prometheus-io/client >=0.16.0 <1`. The runtime API is unchanged, so metric
  definitions, registries and scrape endpoints keep working as they did.

  ```sh
  npm uninstall prom-client
  npm install @prometheus-io/client
  ```

  If you keep `prom-client` installed because another integration still needs it, the two packages hold separate
  default registries. The toolkit now registers its metrics on `@prometheus-io/client`'s `register`, so a `/metrics`
  endpoint that serves `prom-client`'s `register` returns a scrape without them. Nothing throws, nothing is logged
  and tests keep passing; the metrics are simply absent from the output. Serve the `@prometheus-io/client` registry
  instead, or merge the two:

  ```ts
  import promClient from '@prometheus-io/client'
  import legacyClient from 'prom-client'

  const registry = promClient.Registry.merge([legacyClient.register, promClient.register])
  app.get('/metrics', async (_req, res) => res.type(registry.contentType).send(await registry.metrics()))
  ```

  Type imports move with it:

  ```diff
  -import type { LabelValues } from 'prom-client'
  +import type { LabelValues } from '@prometheus-io/client'
  ```

  If you pass a custom client as the second constructor argument of a `PrometheusMessageMetric` subclass, it must be
  a `@prometheus-io/client` instance. Passing a `prom-client` one registers your metrics in a registry the rest of
  your app no longer scrapes.

  One typing detail to watch: `Metric`, `Counter`, `Histogram`, `Gauge` and `Summary` now default their label-name
  parameter to `never` instead of `string`. A bare `Histogram` in your own code (a test double, for instance) is
  `Histogram<never>` and no longer satisfies `Metric<string>`. Write `Histogram<string>` where you mean "any labels".


## Upgrading </br> `core` `26.x.x` -> `27.0.0` </br> `kafka` `xx.x.x` -> `xx.0.0` </br> `sqs` `xx.x.x` -> `xx.0.0` </br> `sns` `xx.x.x` -> `xx.0.0` </br> `amqp` `xx.x.x` -> `xx.0.0` </br> `gcp-pubsub` `xx.x.x` -> `xx.0.0`

### Description of Breaking Changes

- **`zod` peer range narrowed to `^4.5.0`** in `core`, `kafka`, `sqs`, `sns`, `amqp` and `gcp-pubsub`. `zod` 4.5 is
  where ahead-of-time schema compilation landed, and the toolkit now relies on it. If you are still on `zod` 3.x or
  on 4.x below 4.5, upgrade `zod` before upgrading the toolkit, otherwise the install fails on an unsatisfiable
  peer range. `schemas` keeps its `>=3.25.67` floor: it uses nothing from 4.5.

- **The schema the toolkit parses with is a clone.** `MessageSchemaContainer.resolveSchema()`,
  `MessageHandlerConfig.schema`, `KafkaHandlerConfig.schema` and `EventRegistry.getEventDefinitionByTypeName()`
  return the precompiled counterpart of what you registered, not the same object. Code asserting reference
  equality against the original schema (`expect(config.schema).toBe(MY_SCHEMA)`) should compare against
  `precompileSchema(MY_SCHEMA)`, which is memoized and therefore stable, or compare on parsing behavior.
  `EventRegistry.supportedEvents` still holds the array exactly as it was passed in.

### Description of Changes

- **Registered schemas are precompiled automatically.** Publisher `messageSchemas`, handler schemas passed to
  `MessageHandlerConfigBuilder` / `MessageHandlerConfig` / `KafkaHandlerConfig`, the `schema` of a Kafka
  `TopicConfig`, and the definitions given to `EventRegistry` are compiled when they are registered. What a
  schema accepts and rejects does not change; only the speed of deciding does. Compilation is memoized per
  schema, so registering the same schema with a registry, a publisher and a consumer compiles it once. Calling
  `z.compile()` yourself before handing a schema over is no longer worth doing, but it is not an error either.

- **Your refinements and transforms can run twice on an invalid message.** The compiled fast path signals
  rejection without building the error, leaving the interpreted parser to produce it, which replays synchronous
  callbacks: a refinement or a transform runs exactly once on a message that passes validation and at most
  twice on one that fails. This only matters for a callback with side effects, since a pure one returns the
  same answer either way. `excludeFromPrecompilation(schema)`, exported from `@message-queue-toolkit/core`,
  keeps a schema out of compilation so its callbacks run once per parse. Wrap the schema where you declare it,
  before anything registers it, as registrations that already resolved a compiled clone keep it.


## Upgrading </br> `sqs` `25.x.x` -> `26.0.0` </br> `sns` `25.x.x` -> `26.0.0`

### Description of Breaking Changes

- **Protected resource fields replaced by grouped getters.** The individual `protected` ARN/URL/name fields on the base service classes are gone. They moved to private fields exposed via fail-fast getters:
  - `AbstractSqsService`: `queueName` / `queueUrl` / `queueArn` → `protected get queue(): { name; url; arn }`.
  - `AbstractSqsConsumer`: `deadLetterQueueUrl` → `protected get deadLetterQueue(): { url; arn } | undefined`.
  - `AbstractSnsService`: `topicArn` → `protected get topic(): { arn }`.
  - `AbstractSnsSqsConsumer`: `topicArn` / `subscriptionArn` → `protected get subscription(): { topicArn; subscriptionArn }`.
- The `queue`, `topic` and `subscription` getters throw `Error('… is not started yet')` if read before `init()` populates them — code paths that depend on the resource being ready now fail fast instead of silently observing an uninitialised value. The `deadLetterQueue` getter is nullable (returns `undefined` when no DLQ is configured), matching the optional nature of that resource.
- For diagnostic callers in `AbstractSnsSqsConsumer` that legitimately run before resources are populated (e.g. non-blocking startup polling), use the new `protected get areResourcesReady: boolean` to short-circuit before reading the throwing getters.


## Upgrading </br> `core` `25.x.x` -> `26.0.0` </br> `sqs` `xx.x.x` -> `xx.0.0` </br> `sns` `xx.x.x` -> `xx.0.0` </br> `amqp` `xx.x.x` -> `xx.0.0` </br> `gcp-pubsub` `2.x.x` -> `3.0.0`

### Description of Breaking Changes

- **`messageTypeField` option removed**: The deprecated `messageTypeField` option has been removed from all queue services. Use `messageTypeResolver` instead.

- **`HandlerSpy.addProcessedMessage` signature changed**: The `addProcessedMessage` method now requires a `messageType` parameter. This is an internal API change - if you're using `HandlerSpy` directly (outside of the built-in queue services), you'll need to update your calls. The library's queue services handle this automatically.

- **SQS / SNS-SQS consumers now explicitly default to long polling (`waitTimeSeconds = 20`)**: Previously the toolkit relied on `sqs-consumer`'s implicit library default. The wait time is now a first-class option, `consumerPollingWaitTimeSeconds`, on `SQSConsumerOptions` (also inherited by `SNSSQSConsumerOptions`). Behavior is unchanged for existing users on the default — but you can now explicitly set `consumerPollingWaitTimeSeconds: 0` to opt into short polling (useful for tests asserting on "message was NOT processed" scenarios, or for niche prod workloads where per-poll latency matters more than long-poll efficiency). `waitTimeSeconds` has been removed from the `consumerOverrides` passthrough type — if you previously set `consumerOverrides: { waitTimeSeconds: N }`, move it to the top-level `consumerPollingWaitTimeSeconds: N`.

- **`@aws-sdk/client-sqs` peer floor bumped to `^3.1034.0`** in `@message-queue-toolkit/sqs` and `@message-queue-toolkit/sns`. Driven by `sqs-consumer@15`, which is the version both packages already depend on. If you were installing the toolkit alongside `@aws-sdk/client-sqs` below `3.1034.0`, upgrade your SDK to silence the peer warning.

- **Minimum Node.js raised to `>=22.0.0`** in `@message-queue-toolkit/sqs` and `@message-queue-toolkit/sns`. Driven by `sqs-consumer@15`'s LTS-only support policy. The toolkit's CI matrix has been on Node 22+ for some time, so this only formalizes what was already required.

### Migration Steps

#### Replacing `messageTypeField` with `messageTypeResolver`

Replace `messageTypeField: 'fieldName'` with `messageTypeResolver: { messageTypePath: 'fieldName' }`:

```typescript
// Before
super(dependencies, {
  messageTypeField: 'type',
  handlers: new MessageHandlerConfigBuilder()
    .addConfig(schema, handler)
    .build(),
})

// After
super(dependencies, {
  messageTypeResolver: { messageTypePath: 'type' },
  handlers: new MessageHandlerConfigBuilder()
    .addConfig(schema, handler)
    .build(),
})
```

## Upgrading </br> `core` `24.x.x` -> `25.0.0` </br> `gcp-pubsub` `1.x.x` -> `2.0.0`

### Description of Breaking Changes

- **`NO_MESSAGE_TYPE_FIELD` constant removed**: The `NO_MESSAGE_TYPE_FIELD` constant has been removed from `@message-queue-toolkit/core`. Use `messageTypeResolver` with literal mode instead.

- **New `messageTypeResolver` configuration**: A flexible configuration for message type resolution. Supports three modes:
  - `{ messageTypePath: 'type' }` - extract type from a field in the message (supports dot notation for nested paths like `'metadata.type'`)
  - `{ literal: 'my.message.type' }` - use a constant type for all messages
  - `{ resolver: ({ messageData, messageAttributes }) => 'resolved.type' }` - custom resolver function

- **`MessageSchemaContainer` API changed**: The constructor now accepts `SchemaEntry` and `DefinitionEntry` objects instead of bare schemas. Each entry can include an optional `messageType` for explicit type mapping (required when using custom resolvers).

- **Explicit `messageType` in handler configuration**: When using a custom resolver function, you must provide an explicit `messageType` in handler options since the type cannot be extracted from schemas at registration time.

- **Custom resolver validation**: Custom resolver functions (`{ resolver: fn }`) cannot be used with multiple schemas in `MessageSchemaContainer`. This is because the resolver works at runtime, but at registration time the container needs to map schemas to types. Use `messageTypePath` for multiple schemas, or register only a single schema with a custom resolver.

- **Improved error handling in `MessageSchemaContainer.resolveSchema`**: The method now properly catches resolver errors and returns them as `Either<Error, Schema>` instead of throwing. This ensures consistent error handling regardless of resolver configuration.

### Migration Steps

#### If using `NO_MESSAGE_TYPE_FIELD`

Replace `messageTypeField: NO_MESSAGE_TYPE_FIELD` with `messageTypeResolver: { literal: 'your.message.type' }`:

```typescript
// Before
import { NO_MESSAGE_TYPE_FIELD } from '@message-queue-toolkit/core'

super(dependencies, {
  messageTypeField: NO_MESSAGE_TYPE_FIELD,
  handlers: new MessageHandlerConfigBuilder()
    .addConfig(schema, handler)
    .build(),
})

// After
super(dependencies, {
  messageTypeResolver: { literal: 'your.message.type' },
  handlers: new MessageHandlerConfigBuilder()
    .addConfig(schema, handler, { messageType: 'your.message.type' })
    .build(),
})
```

#### If using custom resolver function

When using `messageTypeResolver: { resolver: fn }`, provide explicit `messageType` in handler options:

```typescript
super(dependencies, {
  messageTypeResolver: {
    resolver: ({ messageAttributes }) => {
      // Map external event types to internal types
      const eventType = messageAttributes?.eventType as string
      if (eventType === 'OBJECT_FINALIZE') return 'storage.object.created'
      throw new Error(`Unknown event type: ${eventType}`)
    },
  },
  handlers: new MessageHandlerConfigBuilder()
    .addConfig(ObjectSchema, handler, { messageType: 'storage.object.created' })
    .build(),
})
```

#### GCP Pub/Sub DLQ Consumer

The `AbstractPubSubDlqConsumer` now uses `DLQ_MESSAGE_TYPE` constant internally. If you import this constant, update your import:

```typescript
import { DLQ_MESSAGE_TYPE } from '@message-queue-toolkit/gcp-pubsub'
// DLQ_MESSAGE_TYPE = 'dlq.message'
```

## Upgrading </br> `core` `19.0.0` -> `20.0.0` </br> `sqs` `19.0.0` -> `20.0.0` </br> `sns` `20.0.0` -> `21.0.0` </br> `amqp` `18.0.0` -> `19.0.0` </br> `metrics` `2.0.0` -> `3.0.0`

### Description of Breaking Changes

- The `processingResult` from the core has been updated to an object format. It is utilized within spies and metrics and
 now contains the following properties:
  - `status`: This property can have one of the following values: `retryLater`, `consumed`, `published`, or `error`.
  - `skippedAsDuplicate`: For messages with a `status` of `consumed`, this property indicates whether the message was 
   skipped due to being a duplicate.
  - `errorReason`: When `status` is `error`, this property provides specific reasons and can be one of the following: 
   `invalidMessage`, `handlerError`, or `retryLaterExceeded`.
- Additionally, the `metrics` library has undergone class renaming to support future tool integrations and simplify the
 process of adding new Prometheus custom metrics by extending `PrometheusMessageMetric`.

### Migration Steps
- If your project utilizes `processingResult` within spies or metrics, you must update it to align with the new structure. 
- Follow these renaming changes in the `metrics` library:
  - `MessageProcessingMultiMetrics` is now `MessageMultiMetricManager`
  - `MessageLifetimeMetric` is now `PrometheusMessageLifetimeMetric`
  - `MessageProcessingTimeMetric` is now `PrometheusMessageTimeMetric`


## Upgrading </br> `core` `18.0.0` -> `19.0.0` </br> `sqs` `18.0.0` -> `19.0.0` </br> `sns` `19.0.0` -> `20.0.0` </br> `amqp` `17.0.0` -> `18.0.0`

### Description of Breaking Changes
- In `AbstractQueueService`:
  - `handleMessageProcessed` method signature has changed. Parameters are now passed as an object, and 2 additional properties were added:
    - `messageProcessingStartTimestamp` - timestamp in milliseconds used to calculate message processing time
    - `queueName` - name of the queue or topic on which message is consumed or published
  - `resolveProcessedMessageMetadata` was made private

- `ProcessedMessageMetadata` type used in `MessageMetricsManager` has changed:
  - `messageProcessingMilliseconds` property was removed
  - the following properties were added:
    - `messageTimestamp`
    - `messageProcessingStartTimestamp`
    - `messageProcessingEndTimestamp`

- Because of the change above, `@message-queue-toolkit/metrics@1.0.0` is not compatible with the new version.

### Migration steps
- If you are using custom implementation of `MessageMetricsManager`, you may need to adjust it to the new properties in `ProcessedMessageMetadata`

- If you are extending `AbstractQueueService` and calling `handleMessageProcessed` manually, you need to adjust it to the new signature, e.g.:
  - from:  
    ```typescript
    this.handleMessageProcessed(message, 'consumed', messageProcessingStartTimestamp, queueName)
    ```
  - to:
    ```typescript
    this.handleMessageProcessed({ message, processingResult: 'consumed', messageProcessingStartTimestamp, queueName })
    ```

- If you are using features from `@message-queue-toolkit/metrics@1.0.0`, upgrade to `@message-queue-toolkit/metrics@2.0.0` and follow the migration guide below.

## Upgrading `metrics` from `1.0.0 `to `2.0.0`

### Description of Breaking Changes
- `MessageProcessingTimePrometheusMetric` class was replaced by 2 classes:
    - `MessageProcessingTimeMetric` - registers elapsed time from start to the end of processing
    - `MessageLifetimeMetric` - registers elapsed time from message creation to the end of processing

### Migration steps
- If you are using `MessageProcessingTimePrometheusMetric`, replace it with one of the metrics mentioned above, depending on what do you want to measure.
  **Note:** if you want to keep current measurements, use `MessageLifetimeMetric`.
  If you want to use both metrics, use `MessageProcessingMultiMetrics` (see: [README.md](packages/metrics/README.md))

## Upgrading </br> `core` `17.0.0` -> `18.0.0` </br> `sqs` `17.0.0` -> `18.0.0` </br> `sns` `18.0.0` -> `19.0.0` </br> `amqp` `16.0.0` -> `17.0.0`    

### Description of Breaking Changes
- `logger` injectable dependency interface was replaced by `CommonLogger` from `@lokalise/node-core` package. It is compatible with `pino` logger (https://github.com/pinojs/pino)

### Migration steps
- If you are using `pino` logger, or any other logger compatible with `CommonLogger` interface, you don't need to do anything
- Otherwise, there are serveral properties that need to be provided compared to the old interface:
  - `level` - string defining configured minimal logging level
  - `isLevelEnabled` - utility method for determining if a given log level will write to the destination.
  - `child` - method for generating child logger instance with predefined properties
  - `silent` - method used for logging when `silent` level is selected

## Upgrading from `12.0.0` to `13.0.0`

### Description of Breaking Change
- The property `prehandlers` has been updated to `preHandler` for consumers.
- In the SQS and SNS consumer, `consumerOverrides` no longer permits the alteration of critical properties such as
 `sqs`, `queueUrl`, `handler`, and `handleMessageBatch` to prevent confusion and maintain proper functionality of 
 the consumer.
- The `consumerOverrides` in the SQS and SNS consumer no longer includes the option to define the `visibilityTimeout` 
 property, as it is now automatically determined by the consumer from the `creationConfig` or queue configuration in the
 case of `locatorConfig`.

### Migration Steps
#### preHandlers
If you currently utilize the `prehandlers` property in your consumer, it will be necessary to update it to `preHandler`.

#### ConsumerOverrides
If you are implementing the `consumerOverrides` property in your consumer, it is essential to eliminate the properties 
`sqs`, `queueUrl`, `handler`, `handleMessageBatch`, and `visibilityTimeout`.
- `sqs` should be included in the constructor dependencies
- `queueUrl` is managed automatically by the library and does not require manual specification
- `handleMessageBatch` is not supported by the library
- `visibilityTimeout` is automatically managed by the library and does not need explicit declaration
- For the `handler`, use the `handler` property in the constructor as demonstrated below
```typescript
export class MyConsumer extends AbstractAmqpConsumer<MyType, undefined> {
    public static QUEUE_NAME = 'my-queue-name'

    constructor(dependencies: AMQPConsumerDependencies) {
        super(
            dependencies,
            {
                creationConfig: {
                    queueName: AmqpPermissionConsumer.QUEUE_NAME,
                    queueOptions: { durable: true, autoDelete: false },
                },
                messageTypeField: 'messageType',
                handlers: new MessageHandlerConfigBuilder<SupportedEvents, ExecutionContext>()
                    .addConfig(
                        MY_MESSAGE_SCHEMA,
                        async (message) => {
                            // Your handling code
                            return {
                                result: 'success',
                            }
                        },
                    )
                    .build(),
            },
            undefined
        )
    }
}
```

## Upgrading from `11.0.0 `to `12.0.0`

### Description of Breaking Change
Multi consumers and publishers can accomplish the same tasks as mono ones, but they add extra layer of complexity by 
requiring features to be implemented in both.
As a result, we have decided to remove the mono ones to enhance maintainability.

### Migration Steps
#### Multi consumers and publishers
If you are using the multi consumer or consumer, you will only need to rename the class you are extending, and it should 
work as before.
- `AbstractSqsMultiConsumer` -> `AbstractSqsConsumer`
- `AbstractSqsMultiPublisher` -> `AbstractSqsPublisher`

#### Mono consumers and publishers
If you are using the mono consumer or publisher, they no longer exist, so you will need to adjust your code to use
the old named multi consumer or publisher (now called just consumer or publisher). Please check the guide below.

##### Publisher
1. Rename the class you are extending from `AbstractSqsPublisherMonoSchema` to `AbstractSqsPublisherSchema`.
2. replace the `messageSchema` property with `messageSchemas`, it is an array of `zod` schemas.
```typescript
// Old code
export class MyPublisher extends AbstractSqsPublisherMonoSchema<MyType> {
    public static QUEUE_NAME = 'my-queue-name'

    constructor(dependencies: SQSDependencies) {
        super(dependencies, {
            creationConfig: {
                queue: {
                    QueueName: SqsPermissionPublisherMonoSchema.QUEUE_NAME,
                },
            },
            handlerSpy: true,
            deletionConfig: {
                deleteIfExists: false,
            },
            logMessages: true,
            messageSchema: MY_MESSAGE_SCHEMA,
            messageTypeField: 'messageType',
        })
    }
}

// Updated code
export class MyPublisher extends AbstractSqsPublisher<MyType> {
    public static QUEUE_NAME = 'my-queue-name'

    constructor(dependencies: SQSDependencies) {
        super(dependencies, {
            creationConfig: {
                queue: {
                    QueueName: SqsPermissionPublisherMonoSchema.QUEUE_NAME,
                },
            },
            handlerSpy: true,
            deletionConfig: {
                deleteIfExists: false,
            },
            logMessages: true,
            messageSchemas: [MY_MESSAGE_SCHEMA],
            messageTypeField: 'messageType',
        })
    }
}
```

##### Consumer
1. Rename the class you are extending from `AbstractSqsConsumerMonoSchema` to `AbstractSqsConsumer`.
2. Remove the `messageSchema` property.
3. Define a handler (`handlers` property) for your message, specifying the `zod` schema (old `messageSchema`) and the
    method to handle the message (old `processMessage` method)
```typescript
// Old code
export class MyConsumer extends AbstractAmqpConsumerMonoSchema<MyType> {
    public static QUEUE_NAME = 'my-queue-name'

    constructor(dependencies: AMQPConsumerDependencies) {
        super(dependencies, {
            creationConfig: {
                queueName: AmqpPermissionConsumer.QUEUE_NAME,
                queueOptions: {
                    durable: true,
                    autoDelete: false,
                },
            },
            deletionConfig: {
                deleteIfExists: true,
            },
            messageSchema: MY_MESSAGE_SCHEMA,
            messageTypeField: 'messageType',
        })
    }

    override async processMessage(
        message: MyType,
    ): Promise<Either<'retryLater', 'success'>> {
        // Your handling code
        return { result: 'success' }
    }
}

// Updated code
export class MyConsumer extends AbstractAmqpConsumer<MyType, undefined> {
    public static QUEUE_NAME = 'my-queue-name'

    constructor(dependencies: AMQPConsumerDependencies) {
        super(
            dependencies,
            {
                creationConfig: {
                    queueName: AmqpPermissionConsumer.QUEUE_NAME,
                    queueOptions: {
                        durable: true,
                        autoDelete: false,
                    },
                },
                deletionConfig: {
                    deleteIfExists: true,
                },
                messageTypeField: 'messageType',
                handlers: new MessageHandlerConfigBuilder<SupportedEvents, ExecutionContext>()
                    .addConfig(
                        MY_MESSAGE_SCHEMA,
                        async (message) => {
                            // Your handling code
                            return {
                                result: 'success',
                            }
                        },
                    )
                    .build(),
            },
            undefined
        )
    }
}
```
> **_NOTE:_** on this example code we are omitting the barrier pattern (`preHandlerBarrier`) and pre handlers (`preHandlers`)
to simplify the example. If you are using them, please check [SqsPermissionConsumer.ts](./packages/sqs/test/consumers/SqsPermissionConsumer.ts)
to see how to update your code.
