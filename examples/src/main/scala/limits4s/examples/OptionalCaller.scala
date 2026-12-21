package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object OptionalCaller:
  private val addressLimit = Limit.slidingWindow("letters-per-address", 5, 1.hour)
  private val callerLimit  = Limit.slidingWindow("letters-per-caller", 30, 1.hour)

  def check(limiter: Limiter[IO], address: String, caller: Option[String]): IO[Decision] =
    limiter.attemptAll(addressLimit.forKey(address) :: caller.map(callerLimit.forKey(_)).toList)
