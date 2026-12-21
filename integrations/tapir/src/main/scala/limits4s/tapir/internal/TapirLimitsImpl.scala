package limits4s.tapir.internal

import sttp.model.Header
import sttp.monad.MonadError
import sttp.tapir.AnyEndpoint
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.interceptor.*
import sttp.tapir.server.interpreter.BodyListener
import sttp.tapir.server.model.{ServerResponse, ValuedEndpointOutput}

import limits4s.*

private[limits4s] final class TapirLimitsImpl[F[*]](
    limiter: Limiter[F],
    style: HeaderStyle,
    onRefused: Decision.Refused => ValuedEndpointOutput[?],
    checks: (ServerRequest, AnyEndpoint) => List[Check],
) extends RequestInterceptor[F]:
  def apply[R, B](responder: Responder[F, B], next: EndpointInterceptor[F] => RequestHandler[F, R, B]): RequestHandler[F, R, B] =
    next(new EndpointInterceptor[F]:
      def apply[T](handler: Responder[F, T], endpointHandler: EndpointHandler[F, T]): EndpointHandler[F, T] = wrap(handler, endpointHandler))

  private def wrap[B](responder: Responder[F, B], next: EndpointHandler[F, B]): EndpointHandler[F, B] =
    new EndpointHandler[F, B]:
      def onDecodeSuccess[A, U, I](ctx: DecodeSuccessContext[F, A, U, I])(using monad: MonadError[F], listener: BodyListener[F, B]): F[ServerResponse[B]] =
        monad.flatMap(monad.eval(checks(ctx.request, ctx.endpoint))) {
          case Nil          => next.onDecodeSuccess(ctx)
          case head :: rest =>
            monad.flatMap(limiter.attempt(head, rest*)) { decision =>
              val response = decision match
                case denied: Decision.Refused => responder(ctx.request, onRefused(denied))
                case _: Decision.Allowed      => next.onDecodeSuccess(ctx)
              val extra    = RateLimitHeaders.of(decision, style).map((name, value) => Header(name, value))
              monad.map(response) { original =>
                val keep = original.headers.filterNot(h => extra.exists(_.name.equalsIgnoreCase(h.name)))
                original.copy(headers = keep ++ extra)
              }
            }
        }

      def onSecurityFailure[A](ctx: SecurityFailureContext[F, A])(using MonadError[F], BodyListener[F, B]): F[ServerResponse[B]] = next.onSecurityFailure(ctx)
      def onDecodeFailure(ctx: DecodeFailureContext)(using MonadError[F], BodyListener[F, B]): F[Option[ServerResponse[B]]]      = next.onDecodeFailure(ctx)
