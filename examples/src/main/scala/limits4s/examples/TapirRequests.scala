package limits4s.examples

import scala.concurrent.duration.*

import sttp.tapir.model.ServerRequest
import sttp.tapir.server.interceptor.RequestInterceptor

import limits4s.*
import limits4s.tapir.TapirLimits

object TapirRequests:
  private val perIp = Limit.fixedWindow("sign-in-ip", 120, 1.minute).onStoreFailure(OnStoreFailure.Refuse)

  def interceptor[F[*]](limiter: Limiter[F], address: ServerRequest => String): RequestInterceptor[F] =
    TapirLimits(limiter, HeaderStyle.Structured) { (request, matched) =>
      if matched.info.name.contains("sign-in") then List(perIp.forKey(address(request))) else Nil
    }
