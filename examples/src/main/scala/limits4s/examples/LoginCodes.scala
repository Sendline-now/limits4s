package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object LoginCodes:
  private val codes = Limit.firstHitWindow("login-codes", 5, 1.hour).onStoreFailure(OnStoreFailure.Refuse)

  def request(limiter: Limiter[IO], phone: String): IO[Decision] =
    limiter.attempt(codes.forKey(phone))
