<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logos/limits4s-dark.svg">
    <img src="logos/limits4s-light.svg" alt="limits4s" height="96">
  </picture>
</p>

# limits4s

Rate limiting for `Scala 3` that holds across every copy of a backend. A limit is a plain value. One call checks
several limits for one request, spends quota on all of them or on none, and says which limit refused and when to
retry. Counters live in memory or in `Valkey` and `Redis`, through a connection the application already has. Runs on
`cats-effect`, `ZIO`, `Kyo`, `rapid` and `ox`.

**By default, a limit allows requests when the store is down.** Use `.onStoreFailure(OnStoreFailure.Refuse)`
for sensitive operations. One such limit closes the whole request on a store error.

[![CI](https://github.com/sendline-now/limits4s/actions/workflows/ci.yml/badge.svg)](https://github.com/sendline-now/limits4s/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/now.sendline/limits4s-core_3?color=blue)](https://central.sonatype.com/search?q=limits4s)
[![Scala 3](https://img.shields.io/badge/Scala-3-blue)](https://www.scala-lang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

If limits4s saves you time, a ⭐ on GitHub helps other Scala developers find it.

* [Why](#why)
* [What you get](#what-you-get)
* [Modules](#modules)
* [Quick start](#quick-start)
* [Share a limit between copies](#share-a-limit-between-copies)
* [The four calls](#the-four-calls)
* [Count only failures](#count-only-failures)
* [When the store is down](#when-the-store-is-down)
* [HTTP](#http)
* [Outgoing calls](#outgoing-calls)
* [Metrics](#metrics)
* [Tests](#tests)
* [Documentation](#documentation)
* [Requirements](#requirements)
* [Limitations](#limitations)
* [How it compares](#how-it-compares)
* [Contributing](#contributing)
* [License](#license)

## Why

Rate limits in a backend tend to go wrong in the same few ways:

* **The limit lives in the memory of one process.** With four copies of the backend behind a balancer, a limit of
  100 a minute is really 400.
* **Every limit is written by hand.** One counter with an expiry for sign-in, another for letters, a third for
  writes, each with its own key format and its own off-by-one.
* **A request that falls under two limits spends the first and is refused by the second.** The caller paid quota
  for a request that never ran.
* **The client is not told when to come back.** There is a `429` and nothing else.
* **Nobody decided what happens when the store is down.** The limiter's outage becomes a `500` on every request, by
  accident.

`limits4s` keeps the count in one place for every copy, decides all the limits of a request in one step, and makes
the outage behavior a property of each limit.

## What you get

* **Limits as values.** `Limit.tokenBucket`, `Limit.slidingWindow`, `Limit.fixedWindow` and `Limit.firstHitWindow`
  give a named limit. `limit.forKey(key)` or `limit.forKey(key, cost)` binds it to a caller.
* **Several limits, one decision.** `attempt(a, b, c)` charges all of them or none. With a shared store that is one
  script call and one round trip. A refusal names the limit that refused and the exact time to wait.
* **A shared store through your own connection.** `Valkey` and `Redis` through Lettuce, through a `redis4cats`
  connection, or through `zio-redis`. The library never opens or closes a connection. Time comes from the server, so
  the copies of a backend cannot disagree about it.
* **An outage policy for each limit.** Allow or refuse when the store fails or times out. A store error never
  surfaces as a failed effect from a check: it becomes a decision.
* **No late charges after a freeze.** A server that freezes and comes back runs the commands it had
  received. The script sees that they are late and leaves the counters alone.
* **A limit that holds through a rolling deploy.** Raise or lower the quota, and the old and the new copies keep
  drawing from one count.
* **Waiting for outgoing calls.** `await` sleeps until the limits allow, up to a budget, and can be canceled.
* **HTTP wiring.** A `tapir` interceptor, `http4s` server and client middleware, an `sttp` backend wrapper, `429` with
  `Retry-After`, and the rate limit header fields in two styles.
* **Metrics and tests.** Decisions, store errors and store time through `metrics4s`, with a `Grafana`
  dashboard. A testkit with a clock you move, a store that fails on demand and the contract every store has to pass.
* **Five runtimes, each its own module.** The core depends on none of them, only on the interfaces of
  [`bridge4s`](https://github.com/Sendline-now/bridge4s).

## Modules

| module | what it adds | depends on |
| --- | --- | --- |
| `limits4s-core` | `Limit`, `Limiter`, `Decision`, the in-memory store, `ScriptStore`, header values | `bridge4s-core` |
| `limits4s-cats` | the instance for any `F` with `cats.effect.Async` | `bridge4s-cats`, `cats-effect-kernel` 3 |
| `limits4s-zio` | the instance for `zio.Task` | `bridge4s-zio`, `zio` 2 |
| `limits4s-kyo` | the instance for `KIO` | `bridge4s-kyo`, `kyo-core` 1.0 |
| `limits4s-rapid` | the instance for `rapid.Task` | `bridge4s-rapid`, `rapid-core` 2 |
| `limits4s-ox` | the instance for `Direct`, which is `Ox ?=> A` | `bridge4s-ox`, `ox` 1 |
| `limits4s-lettuce` | the shared store over Lettuce commands, also from a `redis4cats` connection | `lettuce-core` 6.8 or 7 |
| `limits4s-zio-redis` | the shared store over a `zio.redis.Redis` | `zio-redis` 1.3 |
| `limits4s-tapir` | a request interceptor and the header outputs | `tapir-server` 1.14 |
| `limits4s-http4s` | server middleware and a client middleware that waits | `http4s-server`, `http4s-client` 0.23 |
| `limits4s-sttp` | a client wrapper that waits | `sttp` client 4 |
| `limits4s-metrics4s` | metrics from the limiter's events | `metrics4s-core` 3 |
| `limits4s-metrics4s-grafana` | a dashboard for these metrics | `metrics4s-grafana` 3 |
| `limits4s-testkit` | `ManualClock`, `FaultyStore`, `StoreConformance` | the core only |

Add a runtime, and a store module when several copies share the limit:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "limits4s-cats"    % "1.1.0",
  "now.sendline" %% "limits4s-lettuce" % "1.1.0",
)
```

## Quick start

A confirmation letter counts against the recipient and against the caller. When the recipient is out of quota, the
caller's allowance is left untouched for another address.

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

import limits4s.runtime.cats.CatsInstances.given

object Letters:
  private val addressLimit = Limit.slidingWindow("letters-per-address", 5, 1.hour)
  private val callerLimit  = Limit.slidingWindow("letters-per-caller", 30, 1.hour)
  private val limiter      = Limiter.inMemory[IO]

  def deliver(address: String, caller: String, send: IO[Unit]): IO[Decision] =
    limiter.attempt(addressLimit.forKey(address), callerLimit.forKey(caller)).flatMap {
      case ok: Decision.Allowed => send.as(ok)
      case no: Decision.Refused => IO.pure(no)
    }
```

`Decision.Refused` carries the check that refused, the reason and the time to wait. The debit happens before `send`:
if delivery fails, the request has still spent quota.

`Limiter.inMemory` counts in one process. It is the right store for a single copy and for tests.

## Share a limit between copies

Give the limiter the commands of a Lettuce connection you already have. Every copy of the backend that does the
same now draws from one count.

```scala
import scala.concurrent.duration.*

import cats.effect.IO
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.cats.CatsInstances.given

object CatsLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[IO] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[IO](commands, config))
```

The store is one Lua script. It reads every key of the call, decides, and writes only if all the checks pass.
A `redis4cats` connection works through the same module, and `limits4s-zio-redis` does the same over `zio-redis`.
[Stores](docs/stores.md) has both, the timeout, key hashing and what a cluster needs.

A limit per reader together with a limit for the whole site, in one round trip:

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object Visits:
  private val readers = Limit.tokenBucket("visits", capacity = 120, refill = 120, per = 1.minute)
  private val site    = Limit.tokenBucket("visits-total", capacity = 6000, refill = 6000, per = 1.minute)

  def check(shared: Limiter[IO], address: String): IO[Decision] =
    shared.attempt(readers.forKey(address), site.forKey("all"))
```

## The four calls

| Call | What it does |
| --- | --- |
| `attempt(first, others*)` | Charges every check or none. An allowed decision reports the balances after the charge. |
| `peek(first, others*)` | Says what `attempt` would answer now and reports the current balances. Spends nothing. |
| `reset(check)` | Clears one counter. Unlike the checks, it fails when the store is down. |
| `await(atMost)(first, others*)` | Attempts, sleeps for `retryAfter` on a refusal and tries again, within the budget. |

`attemptAll`, `peekAll` and `awaitAll` take the checks as a collection, for a request whose limits are known only
at run time. An empty collection is allowed.

Four algorithms: a token bucket that refills continuously, a sliding window counter, a fixed window that starts
over at every multiple of its period, and a window that starts with the caller's first hit, as a hand-written counter
with an expiry does. [Limits and algorithms](docs/limits-and-algorithms.md) says how each one counts, how exact it is
and how long a caller can wait.

## Count only failures

Sign-in should count wrong passwords and forget them after a correct one. That is `attempt` before the
password is checked and `reset` when it was right:

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object SignIn:
  enum Result:
    case SignedIn, InvalidPassword
    case Limited(decision: Decision.Refused)

  private val failures = Limit.slidingWindow("sign-in", 10, 15.minutes).onStoreFailure(OnStoreFailure.Refuse)

  def verify(limiter: Limiter[IO], email: String, passwordMatches: IO[Boolean]): IO[Result] =
    val check = failures.forKey(email)
    limiter.attempt(check).flatMap {
      case no: Decision.Refused => IO.pure(Result.Limited(no))
      case _: Decision.Allowed  =>
        passwordMatches.flatMap {
          case true  => limiter.reset(check).as(Result.SignedIn)
          case false => IO.pure(Result.InvalidPassword)
        }
    }
```

Charge first, even though the password may turn out to be right. `peek` reserves nothing: a hundred guesses that arrive
together all pass it, and each of them gets its password checked.

## When the store is down

Each limit decides for itself:

* `OnStoreFailure.Allow`, the default: the request goes through. The decision is `Allowed` with
  `storeUnavailable = true` and unknown balances. A limiter outage does not become an outage of the service.
* `OnStoreFailure.Refuse`: the request is refused with `RefusalReason.StoreUnavailable`. When several limits are
  checked together, one that says `Refuse` refuses the request.

A timeout counts as a failure. The default is 250 ms for each command. The library never sends a failed command
again on its own, because a command that timed out may have been applied. With Lettuce, turn off its command queue:
[Stores](docs/stores.md#lettuce) shows the option and what an outage costs without it.

**An outage does not cost every request a timeout.** After three timeouts in a row the limiter stops asking the store
and lets each limit's policy answer at once. One request a second still tries the store, and the first answer ends the
pause. `LimiterConfig.default[IO].withTimeoutPause(5.seconds)` changes the second, `Duration.Zero` turns the pause off.

**A refusal during a freeze does not spend quota.** A server that freezes and comes back runs the commands it had
already received, although their callers were told `StoreUnavailable` long ago. Each call carries the time until which
it may run, so the script leaves the counters alone. [Stores](docs/stores.md#a-server-that-freezes) says how and lists
the exceptions.

## HTTP

A `tapir` interceptor that limits one endpoint by the caller's address:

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

A refused request gets `429`, `Retry-After` in whole seconds and the rate limit header fields. If a limit
refuses because its store is down, the answer is `503` with `Retry-After` alone. This interceptor writes the fields
in the structured style:

```text
RateLimit: "sign-in-ip";a=0;w=37
RateLimit-Policy: "sign-in-ip";q=120;w=60
Retry-After: 37
```

An allowed request carries the first two with what is left. `HeaderStyle.Structured` follows
[draft-ietf-httpapi-ratelimit-headers-12](https://www.ietf.org/archive/id/draft-ietf-httpapi-ratelimit-headers-12.html).
`HeaderStyle.Legacy`, the default, writes `RateLimit-Limit`, `RateLimit-Remaining` and `RateLimit-Reset`.

[HTTP](docs/http.md) has the `http4s` middleware, limits that need the signed-in account, and how to
take a client address from `X-Forwarded-For` safely. The library never chooses the caller's key for you.

## Outgoing calls

The same limiter paces calls to other services. `await` waits for a permit instead of refusing:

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

[Outgoing calls](docs/outgoing-calls.md) has the `http4s` client middleware that does this for every request. When
its wait runs out it answers `429` itself, marked with a `Limits4s-Refusal` header, and the request is never sent. The
`sttp` wrapper fails the call with a `LimitRefusedException` instead.

## Metrics

`limits4s-metrics4s` turns the limiter's events into `limits_decisions`, `limits_store_errors` and
`limits_store_duration_seconds`. Each is labelled by operation, so a `peek` never counts as a charge. A caller's key
is never a label. A limit that was not passed is counted under `limit="unregistered"`, so a forgotten one shows
up on the dashboard.

```scala
import scala.concurrent.duration.*

import cats.effect.IO
import metrics4s.Metrics

import limits4s.*
import limits4s.metrics.LimitMetrics

import limits4s.runtime.cats.CatsInstances.given

object Monitoring:
  private val signIn = Limit.slidingWindow("sign-in", 10, 15.minutes).onStoreFailure(OnStoreFailure.Refuse)
  private val writes = Limit.fixedWindow("writes", 30, 1.minute)

  def attach(store: Store[IO])(using Metrics[IO]): IO[Limiter[IO]] =
    LimitMetrics[IO](signIn, writes).map { observer =>
      Limiter(store, LimiterConfig.default[IO].withObserver(observer))
    }
```

`limits4s-metrics4s-grafana` has a dashboard for them. Without `metrics4s`, pass your own `LimiterObserver`.
[Observability](docs/observability.md) lists the events.

## Tests

`limits4s-testkit` has a clock the test moves, so no test sleeps to wait for a window, and a store that fails or
stalls on demand:

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*
import limits4s.testkit.{FaultyStore, ManualClock, StoreConformance}

import limits4s.runtime.cats.CatsInstances.given

object StoreTests:
  def verify: IO[Unit] = IO.defer {
    val clock   = ManualClock()
    val store   = new FaultyStore(Store.inMemory[IO](clock))
    val limiter = Limiter(store)
    val check   = Limit.fixedWindow("events", 1, 1.second).forKey("reader")
    for
      _        <- limiter.attempt(check)
      before   <- limiter.peek(check)
      _        <- IO(clock.advance(1.second))
      after    <- limiter.peek(check)
      _        <- IO(store.fail(new IllegalStateException("offline")))
      down     <- limiter.attempt(check)
      _        <- IO(store.recover())
      failures <- new StoreConformance(store, clock).run
    yield
      assert(before.states.head.remaining.contains(0))
      assert(after.states.head.remaining.contains(1))
      assert(down.states.head.remaining.isEmpty)
      assert(failures.isEmpty)
  }
```

`StoreConformance` is the table of steps every store in this library passes. Run it against a store or a
`ScriptClient` of your own.

## Documentation

| Guide | Use it to |
| --- | --- |
| [Getting started](docs/getting-started.md) | count failed sign-ins and clear the counter on success |
| [Limits and algorithms](docs/limits-and-algorithms.md) | pick an algorithm, assign costs and combine checks |
| [Stores](docs/stores.md) | choose a store, reuse a connection or write a client |
| [HTTP](docs/http.md) | choose trusted keys and return the header fields from `tapir` or `http4s` |
| [Outgoing calls](docs/outgoing-calls.md) | wait for capacity before sending a request |
| [Runtimes](docs/runtimes.md) | use the shared store with `cats-effect`, `ZIO`, `Kyo`, `rapid` or `ox` |
| [Observability](docs/observability.md) | tell previews from charges and watch store failures |
| [Testing](docs/testing.md) | move time, inject failures and run the store contract |

[DESIGN.md](DESIGN.md) explains the arithmetic and the decisions behind it. [COMPATIBILITY.md](COMPATIBILITY.md)
lists the tested versions, [CHANGELOG.md](CHANGELOG.md) the changes per release and [ROADMAP.md](ROADMAP.md) what is
not here yet. Every code block on this page and in the guides is a
[compiled source](examples/src/main/scala/limits4s/examples).

## Requirements

`Scala 3.9` or newer. The artifacts run on `Java 17` or newer, except `limits4s-kyo`, which needs `Java 25` because
`Kyo` does.

The shared store is tested on `Valkey` 8.1, `Redis` 7.4 and `Redis` 8.2, with Lettuce 6.8.2 and 7.9.0 and with
`zio-redis` 1.3.3.

## Limitations

* **A cluster needs all keys of one call in one slot.** A script may only touch one slot. A hash tag in the key
  prefix does that. The library does not split a call by slot, because the split would not be atomic.
* **Standalone servers are what the tests run on.** Replication, Sentinel and failover go through your client and
  are not tested here.
* **The in-memory store keeps every live key.** Expired keys are removed, but a flood of new keys grows memory until
  they expire. Use the shared store when keys come from the internet.
* **The sliding window is a counter, not a log.** It weighs the previous window and can be off by at most that
  window's count. [DESIGN.md](DESIGN.md) states the bound.
* **Another period starts another counter.** While old and new copies of a backend run side by side, a caller can get
  the quota of each. A changed quota keeps the count.
* **A charge is not refunded.** If the work fails after an allowed `attempt`, the quota is spent.
* **`await` does not queue.** Waiters compete again after each sleep, in no particular order, and each try is a store
  call. Many waiters on one key are expensive.
* **Rates only.** There is no limit on requests in flight.

## How it compares

The table follows each project's own documentation as of December 2026.

| | `limits4s` | [`Bucket4j`](https://github.com/bucket4j/bucket4j) | [`http4s` `Throttle`](https://http4s.org/v0.23/docs/server-middleware.html) | [`upperbound`](https://github.com/SystemFw/upperbound) |
| --- | --- | --- | --- | --- |
| **Where the count lives** | memory, or `Valkey` and `Redis` | memory, or one of many backends: `Redis` and `Valkey` clients, JCache grids, JDBC databases, `MongoDB` and others | memory of one process; its `TokenBucket` can be implemented over a remote service by you | memory of one process |
| **Algorithms** | token bucket, sliding window counter, fixed window, window from the first hit | token bucket, with several refill styles | token bucket | a minimum interval between jobs |
| **Several limits in one decision** | any number of limits, each with its own key, charged together or not at all | several bandwidths inside one bucket | one bucket for the wrapped app | one rate per limiter |
| **Over the limit** | a `Decision.Refused` with the limit and the time to wait; `await` waits | `tryConsume` answers; a blocking call waits | `429`; the default response carries no `Retry-After` | the job waits in a queue |
| **The store is down** | decided by each limit: allow or refuse | an exception that is yours to handle | not applicable | not applicable |
| **Scala runtimes** | `cats-effect`, `ZIO`, `Kyo`, `rapid`, `ox` | a Java API: blocking, or `CompletableFuture` | `cats-effect` | `cats-effect` |
| **HTTP** | `tapir`, `http4s` server and client, `sttp`, the rate limit header fields | servlet filter examples; a third-party Spring Boot starter | `http4s` server middleware | none |

Choose `Bucket4j` on Java, or when the count has to live in a backend other than `Valkey` and `Redis`: it supports
many. Choose `Throttle` to cap one `http4s` app in one process. Choose `upperbound` to run jobs at a steady pace
inside one process. Choose `limits4s` when several copies of a Scala backend share limits per caller, when one
request falls under several limits, or when the service has to keep working while the limiter's store is down.

## Adopters

- [Sendline](https://sendline.now)

Using limits4s in production? Open a pull request adding your company to this list.

## Contributing

Bug reports and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md). This project follows the
[Contributor Covenant](CODE_OF_CONDUCT.md). Report security issues as [SECURITY.md](SECURITY.md) says, not in a public
issue.

## License

Apache 2.0 — see [LICENSE](LICENSE).
