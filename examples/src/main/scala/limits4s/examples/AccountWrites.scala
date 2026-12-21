package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object AccountWrites:
  private val writes = Limit.fixedWindow("writes", 30, 1.minute)
  private val ip     = Limit.fixedWindow("sign-in-ip", 120, 1.minute).onStoreFailure(OnStoreFailure.Refuse)

  def write(limiter: Limiter[IO], accountId: String, records: Int): IO[Decision] =
    limiter.attempt(writes.forKey(accountId, cost = records))

  def beforeSignIn(limiter: Limiter[IO], clientAddress: String): IO[Decision] =
    limiter.attempt(ip.forKey(clientAddress))
