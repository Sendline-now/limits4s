package limits4s.examples

import scala.concurrent.duration.*

import zio.Task
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.zio.ZioInstances.given

object ZioLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[Task] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[Task](commands, config))
