package limits4s.tapir

import sttp.tapir.*
import sttp.model.StatusCode
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.model.ValuedEndpointOutput
import sttp.tapir.server.interceptor.RequestInterceptor

import limits4s.*
import limits4s.tapir.internal.TapirLimitsImpl

object TapirLimits:
  def apply[F[*]](
      limiter: Limiter[F],
      style: HeaderStyle = HeaderStyle.Legacy,
      onRefused: Decision.Refused => ValuedEndpointOutput[?] = refusal,
  )(checks: (ServerRequest, AnyEndpoint) => List[Check]): RequestInterceptor[F] =
    new TapirLimitsImpl(limiter, style, onRefused, checks)

  def headers(style: HeaderStyle = HeaderStyle.Legacy): EndpointOutput[List[(String, String)]] =
    def optional(name: String) = header[Option[String]](name)
    val retry                  = optional("Retry-After")
    style match
      case HeaderStyle.Legacy     =>
        optional("RateLimit-Limit")
          .and(optional("RateLimit-Remaining"))
          .and(optional("RateLimit-Reset"))
          .and(retry)
          .map[List[(String, String)]] { (limit, remaining, reset, delay) =>
            fields("RateLimit-Limit" -> limit, "RateLimit-Remaining" -> remaining, "RateLimit-Reset" -> reset, "Retry-After" -> delay)
          } { values =>
            val all = values.toMap
            (all.get("RateLimit-Limit"), all.get("RateLimit-Remaining"), all.get("RateLimit-Reset"), all.get("Retry-After"))
          }
      case HeaderStyle.Structured =>
        optional("RateLimit")
          .and(optional("RateLimit-Policy"))
          .and(retry)
          .map[List[(String, String)]] { (limit, policy, delay) =>
            fields("RateLimit" -> limit, "RateLimit-Policy" -> policy, "Retry-After" -> delay)
          } { values =>
            val all = values.toMap
            (all.get("RateLimit"), all.get("RateLimit-Policy"), all.get("Retry-After"))
          }

  private def refusal(refused: Decision.Refused): ValuedEndpointOutput[?] = refused.reason match
    case RefusalReason.OverLimit        => ValuedEndpointOutput(statusCode(StatusCode.TooManyRequests).and(stringBody), "Too many requests")
    case RefusalReason.StoreUnavailable => ValuedEndpointOutput(statusCode(StatusCode.ServiceUnavailable).and(stringBody), "Service unavailable")

  private def fields(values: (String, Option[String])*): List[(String, String)] =
    values.collect { case (name, Some(value)) => name -> value }.toList
