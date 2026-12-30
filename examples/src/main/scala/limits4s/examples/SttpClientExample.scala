package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO
import sttp.client4.Backend

import limits4s.*
import limits4s.sttpclient.SttpLimits

object SttpClientExample:
  private val perHost = Limit.tokenBucket("fetch", 1, 1, 2.seconds)

  def wrap(backend: Backend[IO], limiter: Limiter[IO]): Backend[IO] =
    SttpLimits.wrap(backend, limiter, atMost = 30.seconds)(SttpLimits.perHost(perHost))
