package limits4s.zioredis

import scala.concurrent.duration.FiniteDuration

import zio.Task
import zio.redis.Redis

import limits4s.*
import limits4s.script.{ScriptConfig, ScriptStore}
import limits4s.zioredis.internal.ZioRedisClientImpl

final class ZioRedisConfig private (val script: ScriptConfig):
  def timeout: FiniteDuration                             = script.timeout
  def withTimeout(value: FiniteDuration): ZioRedisConfig  = new ZioRedisConfig(script.withTimeout(value))
  def withClock(value: TimeSource): ZioRedisConfig        = new ZioRedisConfig(script.withClock(value))
  def withKeyEncoding(value: KeyEncoding): ZioRedisConfig = new ZioRedisConfig(script.withKeyEncoding(value))

object ZioRedisConfig:
  val default: ZioRedisConfig = new ZioRedisConfig(ScriptConfig.default)

object ZioRedisStore:
  def apply(redis: Redis, config: ZioRedisConfig = ZioRedisConfig.default)(using Effect[Task]): Store[Task] =
    ScriptStore(new ZioRedisClientImpl(redis, config.timeout), config.script)
