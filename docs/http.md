# HTTP

[Guides](README.md) · [Outgoing calls](outgoing-calls.md)

[Tapir](#tapir) · [Authenticated input](#authenticated-input) · [A JSON body](#a-json-body) · [http4s](#http4s) · [Headers](#headers) · [Client addresses](#client-addresses)

## Tapir

Add `limits4s-tapir`. Append the returned request interceptor to your server options with `appendInterceptor`.
Name the sign-in endpoint with `.name("sign-in")`. The selector sees the request and matched endpoint.
An empty list leaves the request untouched.

```scala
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
```

The interceptor checks after successful decoding and security. It calls `attempt` once before endpoint logic.
On refusal it returns `429` with a plain text body, or `503` when a limit with `OnStoreFailure.Refuse` could not
reach its store. Supply `onRefused` to return a `ValuedEndpointOutput` containing your own status, headers and body.
The interceptor adds quota fields to both outcomes.
An endpoint whose security logic fails is never charged. To limit wrong tokens or passwords checked there, call
`attempt` in the security logic itself.
A refusal from the interceptor is not part of any endpoint description, so generated OpenAPI documents
do not show it. Declare the `429` on the endpoint and check in its server logic, as
[Authenticated input](#authenticated-input) does, when the documents have to list it.

## Authenticated input

The request selector has no decoded principal. Charge the authenticated identity in server logic.
In this example the authentication function returns the account ID. The optional output fields let the
same endpoint describe unauthorized, rate-limited and successful responses.

```scala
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
```

Use the same `HeaderStyle` for `TapirLimits.headers` and `RateLimitHeaders.of`. Exclude this check from
the interceptor to avoid a second debit.

## A JSON body

To describe a refusal with your own body and the quota fields, join the two outputs and map them to a class.
Each failure of the endpoint is then a variant with its own status, and generated OpenAPI documents list the `429`.
The example needs `tapir-json-circe`.

```scala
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
```

## http4s

Add `limits4s-http4s`. The server wrapper takes `HttpRoutes[F]` and returns `HttpRoutes[F]`. It checks
before routing. Wrap only the routes you intend to charge, or select requests explicitly and return `Nil`
for the rest. An unmatched route can otherwise spend quota.

```scala
import scala.concurrent.duration.*

import cats.effect.IO
import org.http4s.{HttpRoutes, Request, Response, Status}

import limits4s.*
import limits4s.http4s.Http4sLimits

object HttpRoutesExample:
  private val reads = Limit.fixedWindow("reads", 120, 1.minute)

  def wrap(routes: HttpRoutes[IO], limiter: Limiter[IO], address: Request[IO] => String): HttpRoutes[IO] =
    Http4sLimits.server(limiter, onRefused = refusal => Response[IO](Status.TooManyRequests).withEntity(s"Limit ${refusal.blocker.limit.name} exceeded")) { request =>
      List(reads.forKey(address(request)))
    }(routes)
```

The default response is `429` with plain text, or `503` when a limit with `OnStoreFailure.Refuse` could not reach
its store: the caller did nothing wrong, and dashboards should not count an outage as throttling. A custom
`onRefused` can also set a status and headers. `refusal.reason` tells the two cases apart.
Both integrations replace fields with the same names when adding rate limit headers.

## Headers

`RateLimitHeaders.of` returns a list of name and value pairs. A refusal includes `Retry-After` in seconds,
rounded up. Success reports the policy with the fewest remaining units. A refusal reports the policy
with the longest wait. The first input wins a tie. When one limit is checked for several keys, the fields describe
the key that refused.

| Style | Fields |
| --- | --- |
| `HeaderStyle.Legacy` (default) | `RateLimit-Limit`, `RateLimit-Remaining` and `RateLimit-Reset`, the seconds to full recovery |
| `HeaderStyle.Structured` | `RateLimit` with availability `a` and effective window `w`, plus `RateLimit-Policy` with quota `q` and window `w` |

The structured style follows [draft-ietf-httpapi-ratelimit-headers-12](https://www.ietf.org/archive/id/draft-ietf-httpapi-ratelimit-headers-12.html).
It lists the policies once per case-insensitive name. The selected policy comes first. A token bucket advertises
the time to refill from empty. The effective window on refusal matches `Retry-After`.
A store outage makes quota unknown. The middleware adds no rate limit headers on an allowed outage.
A closed outage supplies only `Retry-After` from the configured hint.

## Client addresses

Choose an identity in the application. Use the connection peer for a direct request.
Trust `X-Forwarded-For` only when that peer is a proxy you operate and the proxy sanitizes the header.
With multiple trusted hops, walk from the peer toward the client and stop at the first untrusted address.
Never accept an arbitrary leftmost value from the public internet. An IPv6 client usually controls a whole `/64`,
so use the first 64 bits of an IPv6 address as the key, or each new address starts a fresh quota. See the
[MDN guidance on selecting an IP address](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/X-Forwarded-For#selecting_an_ip_address).
