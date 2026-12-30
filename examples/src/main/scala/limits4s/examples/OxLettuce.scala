package limits4s.examples

import scala.concurrent.duration.*

import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.runtime.ox.Direct
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.ox.OxInstances.given

object OxLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[Direct] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[Direct](commands, config))
