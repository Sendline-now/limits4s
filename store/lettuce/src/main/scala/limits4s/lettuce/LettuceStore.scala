package limits4s.lettuce

import scala.concurrent.duration.*

import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.script.{ScriptConfig, ScriptStore}
import limits4s.lettuce.internal.LettuceClientImpl

final class LettuceConfig private (val timeout: FiniteDuration, val script: ScriptConfig):
  require(timeout > Duration.Zero, "timeout must be positive")
  def withTimeout(value: FiniteDuration): LettuceConfig  = new LettuceConfig(value, script)
  def withClock(value: Clock): LettuceConfig             = new LettuceConfig(timeout, script.withClock(value))
  def withKeyEncoding(value: KeyEncoding): LettuceConfig = new LettuceConfig(timeout, script.withKeyEncoding(value))

object LettuceConfig:
  val default: LettuceConfig = new LettuceConfig(250.millis, ScriptConfig.default)

object LettuceStore:
  def apply[F[*]: Effect](commands: RedisClusterAsyncCommands[String, String], config: LettuceConfig = LettuceConfig.default): Store[F] =
    ScriptStore(new LettuceClientImpl[F](commands, config.timeout), config.script)
