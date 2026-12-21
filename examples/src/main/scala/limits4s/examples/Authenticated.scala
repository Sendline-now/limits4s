package limits4s.examples

import scala.concurrent.duration.*

import sttp.tapir.*
import cats.effect.IO
import sttp.model.StatusCode

import limits4s.*
import limits4s.tapir.TapirLimits

object Authenticated:
  private val limit = Limit.fixedWindow("writes", 30, 1.minute)
  private val api   = endpoint.post
    .in("write")
    .securityIn(auth.bearer[String]())
    .errorOut(statusCode.and(TapirLimits.headers()))
    .out(TapirLimits.headers())

  def route(limiter: Limiter[IO], authenticate: String => IO[Option[String]], write: String => IO[Unit]) =
    api
      .serverSecurityLogic[String, IO] { token =>
        authenticate(token).map(_.toRight((StatusCode.Unauthorized, List.empty[(String, String)])))
      }
      .serverLogic { account => _ =>
        limiter.attempt(limit.forKey(account)).flatMap {
          case ok: Decision.Allowed => write(account).as(Right(RateLimitHeaders.of(ok)))
          case no: Decision.Refused => IO.pure(Left((StatusCode.TooManyRequests, RateLimitHeaders.of(no))))
        }
      }
