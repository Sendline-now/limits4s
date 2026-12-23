package limits4s.examples

import scala.concurrent.duration.*

import io.circe.Codec
import sttp.tapir.*
import cats.effect.IO
import sttp.model.StatusCode
import sttp.tapir.json.circe.*

import limits4s.*
import limits4s.tapir.TapirLimits

object JsonRefusal:
  final case class Problem(error: String) derives Codec.AsObject, Schema

  sealed trait Failure
  final case class InvalidEvent(problem: Problem)                                     extends Failure
  final case class TooManyEvents(problem: Problem, rateLimit: List[(String, String)]) extends Failure

  private val limit   = Limit.tokenBucket("events", capacity = 120, refill = 120, per = 1.minute)
  private val invalid = statusCode(StatusCode.BadRequest).and(jsonBody[Problem]).mapTo[InvalidEvent]
  private val limited = statusCode(StatusCode.TooManyRequests).and(jsonBody[Problem]).and(TapirLimits.headers()).mapTo[TooManyEvents]

  private val api = endpoint.post
    .in("events")
    .in(header[String]("X-Reader"))
    .in(stringBody)
    .errorOut(oneOf[Failure](oneOfVariant(invalid), oneOfVariant(limited)))
    .out(statusCode(StatusCode.NoContent))

  def route(limiter: Limiter[IO], record: String => IO[Unit]) =
    api.serverLogic[IO] { (reader, event) =>
      limiter.attempt(limit.forKey(reader)).flatMap {
        case no: Decision.Refused                 => IO.pure(Left(TooManyEvents(Problem("too_many_events"), RateLimitHeaders.of(no))))
        case _: Decision.Allowed if event.isEmpty => IO.pure(Left(InvalidEvent(Problem("invalid_event"))))
        case _: Decision.Allowed                  => record(event).as(Right(()))
      }
    }
