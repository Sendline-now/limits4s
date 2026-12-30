package limits4s.lettuce

import scala.concurrent.duration.FiniteDuration

import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.script.{ScriptConfig, ScriptStore}
import limits4s.lettuce.internal.LettuceClientImpl

final class LettuceConfig private (val script: ScriptConfig):
  def timeout: FiniteDuration                            = script.timeout
  def withTimeout(value: FiniteDuration): LettuceConfig  = new LettuceConfig(script.withTimeout(value))
  def withClock(value: TimeSource): LettuceConfig        = new LettuceConfig(script.withClock(value))
  def withKeyEncoding(value: KeyEncoding): LettuceConfig = new LettuceConfig(script.withKeyEncoding(value))

object LettuceConfig:
  val default: LettuceConfig = new LettuceConfig(ScriptConfig.default)

object LettuceStore:
  def apply[F[*]: Effect](commands: RedisClusterAsyncCommands[String, String], config: LettuceConfig = LettuceConfig.default): Store[F] =
    ScriptStore(new LettuceClientImpl[F](commands, config.timeout), config.script)
