package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

import limits4s.runtime.cats.CatsInstances.given

object Letters:
  private val addressLimit = Limit.slidingWindow("letters-per-address", 5, 1.hour)
  private val callerLimit  = Limit.slidingWindow("letters-per-caller", 30, 1.hour)
  private val limiter      = Limiter.inMemory[IO]

  def deliver(address: String, caller: String, send: IO[Unit]): IO[Decision] =
    limiter.attempt(addressLimit.forKey(address), callerLimit.forKey(caller)).flatMap {
      case ok: Decision.Allowed => send.as(ok)
      case no: Decision.Refused => IO.pure(no)
    }
