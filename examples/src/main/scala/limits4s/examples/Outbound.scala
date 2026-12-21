package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object Outbound:
  private val hosts = Limit.tokenBucket("fetch", capacity = 1, refill = 1, per = 2.seconds)
  private val total = Limit.fixedWindow("all-fetches", 60, 1.minute)

  def fetch[A](limiter: Limiter[IO], host: String, send: IO[A]): IO[Either[Decision.Refused, A]] =
    limiter.await(30.seconds)(hosts.forKey(host), total.forKey("all")).flatMap {
      case _: Decision.Allowed  => send.map(Right(_))
      case no: Decision.Refused => IO.pure(Left(no))
    }
