package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object Visits:
  private val readers = Limit.tokenBucket("visits", capacity = 120, refill = 120, per = 1.minute)
  private val site    = Limit.tokenBucket("visits-total", capacity = 6000, refill = 6000, per = 1.minute)

  def check(shared: Limiter[IO], address: String): IO[Decision] =
    shared.attempt(readers.forKey(address), site.forKey("all"))
