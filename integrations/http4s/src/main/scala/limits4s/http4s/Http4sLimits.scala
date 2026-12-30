package limits4s.http4s

import java.util.Locale

import scala.concurrent.duration.FiniteDuration

import org.http4s.client.Client
import org.typelevel.ci.CIString
import cats.data.{Kleisli, OptionT}
import cats.effect.kernel.{Resource, Sync}
import org.http4s.{Header, HttpRoutes, Request, Response, Status}

import limits4s.*

object Http4sLimits:
  val refusalHeader: CIString = CIString("Limits4s-Refusal")

  def refusedLocally[F[*]](response: Response[F]): Boolean = response.headers.get(refusalHeader).isDefined

  def server[F[*]](
      limiter: Limiter[F],
      style: HeaderStyle = HeaderStyle.Legacy,
      onRefused: Decision.Refused => Response[F] = refusal[F](_: Decision.Refused),
  )(checks: Request[F] => List[Check])(using F: Sync[F]): HttpRoutes[F] => HttpRoutes[F] =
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

  def client[F[*]: Sync](
      limiter: Limiter[F],
      limit: Limit,
      atMost: FiniteDuration,
      key: Request[F] => Option[String] = hostOf[F](_: Request[F]),
  ): Client[F] => Client[F] = clientFor(limiter, atMost)(request => key(request).map(limit.forKey(_)).toList)

  def clientFor[F[*]](limiter: Limiter[F], atMost: FiniteDuration)(checks: Request[F] => List[Check])(using F: Sync[F]): Client[F] => Client[F] =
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

  private def refusal[F[*]](refused: Decision.Refused): Response[F] = refused.reason match
    case RefusalReason.OverLimit        => Response[F](Status.TooManyRequests).withEntity("Too many requests")
    case RefusalReason.StoreUnavailable => Response[F](Status.ServiceUnavailable).withEntity("Service unavailable")

  private def hostOf[F[*]](request: Request[F]): Option[String] =
    request.uri.host.map(_.value.toLowerCase(Locale.ROOT).stripSuffix(".")).filter(_.nonEmpty)

  private def decorate[F[*]](response: Response[F], decision: Decision, style: HeaderStyle): Response[F] =
    RateLimitHeaders.of(decision, style).foldLeft(response) { case (current, (name, value)) =>
      current.putHeaders(Header.Raw(CIString(name), value))
    }
