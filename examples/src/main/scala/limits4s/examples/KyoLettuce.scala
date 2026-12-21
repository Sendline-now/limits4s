package limits4s.examples

import scala.concurrent.duration.*

import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.runtime.kyo.KIO
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.kyo.KyoInstances.given

object KyoLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[KIO] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[KIO](commands, config))
