package limits4s.zioredis

import scala.concurrent.duration.*

import zio.Task
import zio.redis.Redis

import limits4s.*
import limits4s.script.{ScriptConfig, ScriptStore}
import limits4s.zioredis.internal.ZioRedisClientImpl

final class ZioRedisConfig private (val timeout: FiniteDuration, val script: ScriptConfig):
  require(timeout > Duration.Zero, "timeout must be positive")
  def withTimeout(value: FiniteDuration): ZioRedisConfig  = new ZioRedisConfig(value, script)
  def withClock(value: Clock): ZioRedisConfig             = new ZioRedisConfig(timeout, script.withClock(value))
  def withKeyEncoding(value: KeyEncoding): ZioRedisConfig = new ZioRedisConfig(timeout, script.withKeyEncoding(value))

object ZioRedisConfig:
  val default: ZioRedisConfig = new ZioRedisConfig(250.millis, ScriptConfig.default)

object ZioRedisStore:
  def apply(redis: Redis, config: ZioRedisConfig = ZioRedisConfig.default)(using Effect[Task]): Store[Task] =
    ScriptStore(new ZioRedisClientImpl(redis, config.timeout), config.script)
