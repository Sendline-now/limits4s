package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object SignIn:
  enum Result:
    case SignedIn, InvalidPassword
    case Limited(decision: Decision.Refused)

  private val failures = Limit.slidingWindow("sign-in", 10, 15.minutes).onStoreFailure(OnStoreFailure.Refuse)

  def verify(limiter: Limiter[IO], email: String, passwordMatches: IO[Boolean]): IO[Result] =
    val check = failures.forKey(email)
    limiter.peek(check).flatMap {
      case no: Decision.Refused => IO.pure(Result.Limited(no))
      case _: Decision.Allowed  =>
        passwordMatches.flatMap {
          case true  => limiter.reset(check).as(Result.SignedIn)
          case false =>
            limiter.attempt(check).map {
              case no: Decision.Refused => Result.Limited(no)
              case _: Decision.Allowed  => Result.InvalidPassword
            }
        }
    }
