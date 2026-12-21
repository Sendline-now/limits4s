package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

import limits4s.runtime.cats.CatsInstances.given

object InMemory:
  private val config       = LimiterConfig.default[IO].withKeyPrefix("accounts").withFailureRetryAfter(5.seconds)
  val limiter: Limiter[IO] = Limiter.inMemory[IO](config)
