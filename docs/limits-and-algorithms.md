# Limits and algorithms

[Guides](README.md) · [Stores](stores.md) · [Arithmetic](../DESIGN.md#arithmetic-and-time)

## Names, keys and costs

A `Limit` has a stable name, an algorithm and a store failure policy. Names accept 1 to 128 ASCII letters,
digits, dots, underscores or hyphens. Names appear in HTTP fields and metrics. Put identities in `forKey`.
A cost defaults to one and must be between one and the quota, inclusive.

A prefix, name and key identify a counter. Use the same parameters everywhere that shares it.
Changing algorithm parameters starts a fresh counter at the next successful charge. Changing only the failure
policy preserves the balance. Give different policies different names.

This matters during a rolling deploy. While copies with the old and the new parameters both serve requests,
each charge from one version clears the count the other one kept, and the limit does not hold until the
rollout ends. Give the changed limit a new name when it has to hold throughout: both versions then keep
counters of their own, and a caller gets at most the two quotas together.

## Token bucket

A full bucket allows a burst up to `capacity`. Credit returns continuously at `refill` units per `per`.
Fractional credit carries over. A reader can spend 120 units immediately in this example. The site can spend
6,000 across all readers. Each charge must fit both buckets.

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

Use the same shared store and prefix on every server. The common `"all"` key gives the site one balance.
Both checks allow on store failure.

## Sliding window

`Limit.slidingWindow` counts this window and a fraction of the preceding one. Halfway through a window,
five previous requests contribute three units because the estimate rounds up. The estimate can overcount
or undercount a burst. Its absolute error is at most the previous count. Use it when a smooth transition
matters more than exact request timestamps. [Sign-in](getting-started.md) uses this policy.

Windows are aligned to multiples of `per` since the Unix epoch. A caller who spends the whole quota at the
start of a window waits longer than one period: until the next window begins and the previous count has faded
enough for one more unit. The longest wait for a unit is about `per + per / max`.

## Fixed window

`Limit.fixedWindow` resets at multiples of `per` since the Unix epoch. Bursts on either side of a boundary
can spend almost two quotas in a short interval. Here a batch of writes spends one unit per record.
The separate IP limit is a coarse guard on sign-in, before looking up the account.

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object AccountWrites:
  private val writes = Limit.fixedWindow("writes", 30, 1.minute)
  private val ip     = Limit.fixedWindow("sign-in-ip", 120, 1.minute).onStoreFailure(OnStoreFailure.Refuse)

  def write(limiter: Limiter[IO], accountId: String, records: Int): IO[Decision] =
    limiter.attempt(writes.forKey(accountId, cost = records))

  def beforeSignIn(limiter: Limiter[IO], clientAddress: String): IO[Decision] =
    limiter.attempt(ip.forKey(clientAddress))
```

Validate the batch size before constructing a check. All periods use whole milliseconds and must include at
least one. The time to refill the entire bucket or clear both sliding windows must fit in `FiniteDuration`.
Invalid limits, costs and configurations throw at construction.

## Coming from a counter with an expiry

A common hand-written limiter increments a key and gives it an expiry on the first hit. Its window starts with
the caller's first request. No algorithm here does the same. Suppose five letters an hour are allowed and all
five are sent together. The sixth has to wait:

| Sent | Counter with an expiry | `fixedWindow` | `slidingWindow` | `tokenBucket`, refill 5 |
| --- | --- | --- | --- | --- |
| at the start of an hour | 60 min | 60 min | 72 min | 12 min |
| 59 minutes into the hour | 60 min | 1 min | 13 min | 12 min |

- `fixedWindow` never makes a caller wait longer than the period. It allows two quotas close together around
  a boundary.
- `slidingWindow` lets the previous window fade instead of dropping it at the boundary. In return it can hold
  a caller for longer than the period.
- `tokenBucket` gives units back one by one. A caller can spend almost two quotas within one period.

A test that waits exactly one period and expects the quota back passes with `fixedWindow` and `tokenBucket`.
Counters start from zero after a migration because the keys are different.

## Read a decision

`attempt(first, others*)` reports states in input order. One refusal prevents every debit. The longest
`retryAfter` determines the reported blocker. Input order breaks ties. `peek` tests the same costs and reports
the current state, including on success. `remaining` counts available units. `resetAfter` measures the time
until the whole quota returns if there are no more charges. It can exceed the delay for a smaller retry.

Use each name and key pair only once per call. Combine duplicate costs first. A duplicate check fails inside
the effect with `IllegalArgumentException`.

## Checks decided at run time

`attemptAll`, `peekAll` and `awaitAll` take the checks as a collection. Use them when a check applies only
to some requests, such as a limit per caller when the caller may be unknown.

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object OptionalCaller:
  private val addressLimit = Limit.slidingWindow("letters-per-address", 5, 1.hour)
  private val callerLimit  = Limit.slidingWindow("letters-per-caller", 30, 1.hour)

  def check(limiter: Limiter[IO], address: String, caller: Option[String]): IO[Decision] =
    limiter.attemptAll(addressLimit.forKey(address) :: caller.map(callerLimit.forKey(_)).toList)
```

The collection is decided exactly as the same checks passed one by one would be. An empty collection is
allowed with no states and without a call to the store, because no limit applies.
