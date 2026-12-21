package limits4s.examples

import scala.concurrent.duration.*

import rapid.Task
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.rapid.RapidInstances.given

object RapidLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[Task] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[Task](commands, config))
