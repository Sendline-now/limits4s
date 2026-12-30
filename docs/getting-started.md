# Getting started

[Guides](README.md) · [Modules](../README.md#modules) · [Limits and algorithms](limits-and-algorithms.md)

## Create one limiter

In a project with `cats-effect` and `Scala 3.9`, add
`libraryDependencies += "now.sendline" %% "limits4s-cats" % "1.1.0"`.
The runtime import supplies `Effect[IO]` when you construct a limiter.

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

import limits4s.runtime.cats.CatsInstances.given

object InMemory:
  private val config       = LimiterConfig.default[IO].withKeyPrefix("accounts").withFailureRetryAfter(5.seconds)
  val limiter: Limiter[IO] = Limiter.inMemory[IO](config)
```

Keep this value for the life of the service. A new in-memory limiter starts with fresh counters.
Use a [shared store](stores.md) if requests can reach several processes.

## Count only failed sign-ins

Charge the limit before running the password check. A wrong password has spent its unit. A correct password
clears the counter. A refusal leaves the password check unevaluated.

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

Here the eleventh consecutive failure is blocked before the password check, also when all eleven arrive at
once. The sliding counter is an [estimate](limits-and-algorithms.md#sliding-window).

Do not replace the first `attempt` with `peek` and a charge after a wrong password. A preview reserves nothing,
so every guess that arrives before the first charge passes it. The number of passwords checked is then bounded
by the attacker's concurrency and not by the limit. Use `peek` to show a balance, or where going over is harmless.

## Choose an outage policy

The default `OnStoreFailure.Allow` keeps the service available. A returned `Decision.Allowed` with
`storeUnavailable = true` means the store could not confirm the debit. A limit with `OnStoreFailure.Refuse`
returns `Decision.Refused` with `RefusalReason.StoreUnavailable`, even if the other checks allow on failure.
All balances and recovery times are then `None` in either decision.

The default retry hint is one second. The configuration above changes it to five seconds for a closed outage.
The hint is independent of client timeouts.

A refusal with `StoreUnavailable` is not charged later, even when the server
[freezes and comes back](stores.md#a-server-that-freezes) with the command in its queue. The exception is a command
that ran in time while its reply was lost.

A failed `reset` fails the effect because the counter may still exist.
Decide how your sign-in flow handles that failure.
