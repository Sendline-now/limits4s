package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO
import org.http4s.{HttpRoutes, Request, Response, Status}

import limits4s.*
import limits4s.http4s.Http4sLimits

object HttpRoutesExample:
  private val reads = Limit.fixedWindow("reads", 120, 1.minute)

  def wrap(routes: HttpRoutes[IO], limiter: Limiter[IO], address: Request[IO] => String): HttpRoutes[IO] =
    Http4sLimits.server(limiter, onRefused = refusal => Response[IO](Status.TooManyRequests).withEntity(s"Limit ${refusal.blocker.limit.name} exceeded")) { request =>
      List(reads.forKey(address(request)))
    }(routes)
