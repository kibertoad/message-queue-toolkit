import { createReadStream, createWriteStream } from 'node:fs'
import { rm, stat } from 'node:fs/promises'
import { pipeline } from 'node:stream/promises'
import { JsonStreamStringify } from 'json-stream-stringify'
import { tmpNameSync } from 'tmp'

import type { PayloadSerializer } from './payloadStoreTypes.ts'

export type TemporaryFilePathResolver = () => string
export const defaultTemporaryFilePathResolver: TemporaryFilePathResolver = () => tmpNameSync()

export class JsonStreamStringifySerializer implements PayloadSerializer {
  private readonly temporaryFilePathResolver: TemporaryFilePathResolver

  constructor(
    temporaryFilePathResolver: TemporaryFilePathResolver = defaultTemporaryFilePathResolver,
  ) {
    this.temporaryFilePathResolver = temporaryFilePathResolver
  }

  async serialize(payload: unknown) {
    const targetFile = this.temporaryFilePathResolver()
    await pipeline(new JsonStreamStringify(payload), createWriteStream(targetFile))

    return {
      value: createReadStream(targetFile),
      size: (await stat(targetFile)).size,
      destroy: async () => {
        await rm(targetFile, { force: true })
      },
    }
  }
}

export const jsonStreamStringifySerializer: PayloadSerializer = new JsonStreamStringifySerializer()
