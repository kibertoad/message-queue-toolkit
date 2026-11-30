import type { TransactionObservabilityManager } from '@lokalise/observability'

export class FakeTransactionObservabilityManager implements TransactionObservabilityManager {
  start() {}

  startWithGroup() {}

  stop() {}

  addCustomAttributes() {}
}
