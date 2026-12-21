package limits4s.http4s

import scala.concurrent.duration.FiniteDuration

import org.http4s.client.Client
import org.typelevel.ci.CIString
import cats.data.{Kleisli, OptionT}
import cats.effect.kernel.{Async, Resource}
import org.http4s.{Header, HttpRoutes, Request, Response, Status}

import limits4s.*

object Http4sLimits:
  val refusalHeader: CIString = CIString("Limits4s-Refusal")

  def refusedLocally[F[*]](response: Response[F]): Boolean = response.headers.get(refusalHeader).isDefined

  def server[F[*]](
      limiter: Limiter[F],
      style: HeaderStyle = HeaderStyle.Legacy,
      onRefused: Decision.Refused => Response[F] = (_: Decision.Refused) => Response[F](Status.TooManyRequests).withEntity("Too many requests"),
  )(checks: Request[F] => List[Check])(using F: Async[F]): HttpRoutes[F] => HttpRoutes[F] =
    routes =>
      Kleisli { request =>
        OptionT(F.defer {
          checks(request) match
            case Nil           => routes(request).value
            case first :: rest =>
              F.flatMap(limiter.attempt(first, rest*)) {
                case denied: Decision.Refused   => F.pure(Some(decorate(onRefused(denied), denied, style)))
                case accepted: Decision.Allowed => F.map(routes(request).value)(_.map(decorate(_, accepted, style)))
              }
        })
      }

  def client[F[*]: Async](
      limiter: Limiter[F],
      limit: Limit,
      atMost: FiniteDuration,
      key: Request[F] => String = (request: Request[F]) => request.uri.host.fold("")(_.value),
  ): Client[F] => Client[F] = clientFor(limiter, atMost)(request => List(limit.forKey(key(request))))

  def clientFor[F[*]](limiter: Limiter[F], atMost: FiniteDuration)(checks: Request[F] => List[Check])(using F: Async[F]): Client[F] => Client[F] =
    underlying =>
      Client[F] { request =>
        Resource.suspend(F.delay {
          checks(request) match
            case Nil           => underlying.run(request)
            case first :: rest =>
              Resource.eval(limiter.await(atMost)(first, rest*)).flatMap {
                case _: Decision.Allowed      => underlying.run(request)
                case denied: Decision.Refused =>
                  val local = Response[F](Status.TooManyRequests).putHeaders(Header.Raw(refusalHeader, "local")).withEntity("Too many requests")
                  Resource.pure[F, Response[F]](decorate(local, denied, HeaderStyle.Legacy))
              }
        })
      }

  private def decorate[F[*]](response: Response[F], decision: Decision, style: HeaderStyle): Response[F] =
    RateLimitHeaders.of(decision, style).foldLeft(response) { case (current, (name, value)) =>
      current.putHeaders(Header.Raw(CIString(name), value))
    }
