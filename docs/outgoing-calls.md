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

Waiters on one key wake together, one of them gets the unit and the rest ask the store again. The store calls
therefore grow with the square of the number of waiters: 300 fibers on a bucket refilled at 100 per second were all
admitted in 2.9 seconds and made 39,000 calls. Keep the number of waiters per key small, for example with a
semaphore of your own around `await`.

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

The key defaults to the URI host in lower case and without a final dot. A URI without a host is not limited.
Supply `key` to group by a tenant or a destination of your choice, and return `None` to let a request through. Use `Http4sLimits.clientFor` for several checks, or return `Nil`
to bypass limiting. The middleware acquires the underlying response only after permission. A refusal
returns a local `429` with `Retry-After` and any known legacy fields. The upstream service sees no request.
An allowed request returns the upstream response unchanged.

The local `429` carries the header `Limits4s-Refusal: local`. `Http4sLimits.refusedLocally(response)` reads it,
so code that logs or retries can tell a request the limiter held back from one the upstream refused.
`Http4sLimits.refusalHeader` is the header's name.

## Wrap an sttp backend

`limits4s-sttp` does the same for any asynchronous `sttp` 4 backend, with streams and web sockets if the backend has them:

```scala
import scala.concurrent.duration.*

import cats.effect.IO
import sttp.client4.Backend

import limits4s.*
import limits4s.sttpclient.SttpLimits

object SttpClientExample:
  private val perHost = Limit.tokenBucket("fetch", 1, 1, 2.seconds)

  def wrap(backend: Backend[IO], limiter: Limiter[IO]): Backend[IO] =
    SttpLimits.wrap(backend, limiter, atMost = 30.seconds)(SttpLimits.perHost(perHost))
```

`SttpLimits.perHost` takes the host as the `http4s` client does. For other keys or several limits pass a function from
the request to a list of checks. An empty list lets the request through.

`sttp` lets the request decide the type of the response body, so there is no response the wrapper could return on
its own. A refusal fails the effect with `LimitRefusedException`, whose `refused` field holds the decision. The message
names the limit and the time to wait, never the key. Nothing is sent. A `429` from the upstream service is returned
like any other response.

The backends that come with `sttp` follow redirects inside, below this wrapper. A redirected request is counted once,
for its first host.
