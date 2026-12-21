# Outgoing calls

[Guides](README.md) · [HTTP](http.md)

## Wait for capacity

`await(atMost)(first, others*)` tries immediately. It checks the per-host rate and a shared budget together.
Only an allowed decision runs `send`.

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object Outbound:
  private val hosts = Limit.tokenBucket("fetch", capacity = 1, refill = 1, per = 2.seconds)
  private val total = Limit.fixedWindow("all-fetches", 60, 1.minute)

  def fetch[A](limiter: Limiter[IO], host: String, send: IO[A]): IO[Either[Decision.Refused, A]] =
    limiter.await(30.seconds)(hosts.forKey(host), total.forKey("all")).flatMap {
      case _: Decision.Allowed  => send.map(Right(_))
      case no: Decision.Refused => IO.pure(Left(no))
    }
```

On `OverLimit` the limiter sleeps for `retryAfter` if the wait fits, then competes for capacity again.
A zero budget allows the first attempt. A negative budget fails the effect. The budget limits waiting.
It cannot interrupt a slow store command or set an HTTP response timeout. Cancellation during sleep ends
the wait without reserving capacity. Waiters have no ordering guarantee.

A store failure returns immediately under the selected failure policy. The default permits sending on an outage.
Use `OnStoreFailure.Refuse` to prevent unconfirmed sends.

## Wrap an http4s client

```scala
import scala.concurrent.duration.*

import cats.effect.IO
import org.http4s.client.Client

import limits4s.*
import limits4s.http4s.Http4sLimits

object HttpClientExample:
  private val perHost = Limit.tokenBucket("fetch", 1, 1, 2.seconds)

  def wrap(client: Client[IO], limiter: Limiter[IO]): Client[IO] =
    Http4sLimits.client(limiter, perHost, atMost = 30.seconds)(client)
```

The key defaults to the URI host. A URI without a host uses the empty key. Supply `key` to group by
a tenant or a destination of your choice. Use `Http4sLimits.clientFor` for several checks, or return `Nil`
to bypass limiting. The middleware acquires the underlying response only after permission. A refusal
returns a local `429` with `Retry-After` and any known legacy fields. The upstream service sees no request.
An allowed request returns the upstream response unchanged.

The local `429` carries the header `Limits4s-Refusal: local`. `Http4sLimits.refusedLocally(response)` reads it,
so code that logs or retries can tell a request the limiter held back from one the upstream refused.
`Http4sLimits.refusalHeader` is the header's name.
