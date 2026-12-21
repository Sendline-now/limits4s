package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO
import org.http4s.client.Client

import limits4s.*
import limits4s.http4s.Http4sLimits

object HttpClientExample:
  private val perHost = Limit.tokenBucket("fetch", 1, 1, 2.seconds)

  def wrap(client: Client[IO], limiter: Limiter[IO]): Client[IO] =
    Http4sLimits.client(limiter, perHost, atMost = 30.seconds)(client)
