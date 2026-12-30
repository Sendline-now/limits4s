package limits4s.sttpclient.internal

import scala.concurrent.duration.FiniteDuration

import sttp.capabilities.Effect
import sttp.client4.wrappers.DelegateBackend
import sttp.client4.{GenericBackend, GenericRequest, Response}

import limits4s.{Decision, Limiter}
import limits4s.sttpclient.{LimitRefusedException, SttpLimits}

private[limits4s] abstract class LimitedBackend[F[*], P](delegate: GenericBackend[F, P], limiter: Limiter[F], atMost: FiniteDuration, checks: SttpLimits.Checks)
    extends DelegateBackend[F, P](delegate):
  override def send[T](request: GenericRequest[T, P & Effect[F]]): F[Response[T]] =
    monad.suspend {
      monad.flatMap(limiter.awaitAll(atMost)(checks(request))) {
        case _: Decision.Allowed       => delegate.send(request)
        case refused: Decision.Refused => monad.error(new LimitRefusedException(refused))
      }
    }
