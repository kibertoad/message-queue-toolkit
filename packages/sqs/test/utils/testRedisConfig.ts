import type { RedisOptions } from 'ioredis'

export const TEST_REDIS_CONFIG: RedisOptions = {
  host: 'localhost',
  db: 0,
  port: 6379,
  password: 'sOmE_sEcUrE_pAsS',
}
