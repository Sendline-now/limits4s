package limits4s.sttpclient

import java.util.Locale

import scala.concurrent.duration.FiniteDuration

import sttp.client4.{Backend, GenericRequest, StreamBackend, WebSocketBackend, WebSocketStreamBackend}

import limits4s.*
import limits4s.sttpclient.internal.LimitedBackend

final class LimitRefusedException(val refused: Decision.Refused)
    extends RuntimeException(s"limit ${refused.blocker.limit.name} refused the request: ${refused.reason}, retry after ${refused.retryAfter}")

object SttpLimits:
  type Checks = GenericRequest[?, ?] => List[Check]

  def perHost(limit: Limit): Checks = request => hostOf(request).map(limit.forKey(_)).toList

  def wrap[F[*]](backend: Backend[F], limiter: Limiter[F], atMost: FiniteDuration)(checks: Checks): Backend[F] =
    new LimitedBackend(backend, limiter, atMost, checks) with Backend[F] {}

  def wrap[F[*]](backend: WebSocketBackend[F], limiter: Limiter[F], atMost: FiniteDuration)(checks: Checks): WebSocketBackend[F] =
    new LimitedBackend(backend, limiter, atMost, checks) with WebSocketBackend[F] {}

  def wrap[F[*], S](backend: StreamBackend[F, S], limiter: Limiter[F], atMost: FiniteDuration)(checks: Checks): StreamBackend[F, S] =
    new LimitedBackend(backend, limiter, atMost, checks) with StreamBackend[F, S] {}

  def wrap[F[*], S](backend: WebSocketStreamBackend[F, S], limiter: Limiter[F], atMost: FiniteDuration)(checks: Checks): WebSocketStreamBackend[F, S] =
    new LimitedBackend(backend, limiter, atMost, checks) with WebSocketStreamBackend[F, S] {}

  private def hostOf(request: GenericRequest[?, ?]): Option[String] =
    request.uri.host.map(_.toLowerCase(Locale.ROOT).stripSuffix(".")).filter(_.nonEmpty)
