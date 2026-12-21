package limits4s.examples

import zio.Task
import zio.redis.Redis

import limits4s.*
import limits4s.zioredis.ZioRedisStore

import limits4s.runtime.zio.ZioInstances.given

object ZioRedis:
  def shared(redis: Redis): Limiter[Task] = Limiter(ZioRedisStore(redis))
