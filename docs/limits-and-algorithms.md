# Limits and algorithms

[Guides](README.md) · [Stores](stores.md) · [Arithmetic](../DESIGN.md#arithmetic-and-time)

## Names, keys and costs

A `Limit` has a stable name, an algorithm and a store failure policy. Names accept 1 to 128 ASCII letters,
digits, dots, underscores or hyphens. Names appear in HTTP fields and metrics. Put identities in `forKey`.
A cost defaults to one and must be between one and the quota, inclusive.

A counter belongs to a prefix, a name, a key and the way the limit counts: the algorithm, its period and, for a token
bucket, its refill. The quota and the failure policy are not part of it. Give different policies different names.

## Change a limit

During a rolling deploy, copies with the old and the new parameters serve requests side by side. The limit holds
throughout:

| What changes | What happens to the count | The most a caller gets while both run |
| --- | --- | --- |
| the quota: `max` or `capacity` | it is kept, and both versions draw from it | the larger of the two quotas |
| the period, the refill or the algorithm | each version keeps its own, and the new one starts empty | the two quotas together |
| the failure policy | it is kept | the quota |

With a smaller quota, a caller who has already spent more than it allows is refused until enough of the old charges
have aged. `reset` clears the counter of the version that calls it.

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

Validate the batch size before constructing a check. A period must be a whole number of milliseconds, at least
one, so `1.second / 3` is rejected. The time to refill the entire bucket or clear both sliding windows must fit in `FiniteDuration`.
Invalid limits, costs and configurations throw at construction.

## Window from the first hit

`Limit.firstHitWindow` starts a window with the caller's first charge and forgets everything when `per` has passed.
Each key has its own window. It is the counter with an expiry that many services write by hand, `INCR` and `EXPIRE`,
so a limit can move here and let callers in again at the same times.

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import limits4s.*

object LoginCodes:
  private val codes = Limit.firstHitWindow("login-codes", 5, 1.hour).onStoreFailure(OnStoreFailure.Refuse)

  def request(limiter: Limiter[IO], phone: String): IO[Decision] =
    limiter.attempt(codes.forKey(phone))
```

A refused attempt neither extends the window nor starts one. Like the fixed window, it allows nearly two quotas close
together: one at the end of a window and one at the start of the next.

## How long a caller waits

Suppose five letters an hour are allowed and all five are sent together. The sixth has to wait:

| Sent | `firstHitWindow` | `fixedWindow` | `slidingWindow` | `tokenBucket`, refill 5 |
| --- | --- | --- | --- | --- |
| at the start of an hour | 60 min | 60 min | 72 min | 12 min |
| 59 minutes into the hour | 60 min | 1 min | 13 min | 12 min |

- `firstHitWindow` and `fixedWindow` never make a caller wait longer than the period.
- `slidingWindow` lets the previous window fade instead of dropping it at the boundary. In return it can hold
  a caller for longer than the period.
- `tokenBucket` gives units back one by one. A caller can spend almost two quotas within one period.

A test that waits exactly one period and expects the quota back passes with all but `slidingWindow`.
Counters start from zero after a migration because the keys are different.

## Read a decision

`attempt(first, others*)` reports states in input order. One refusal prevents every debit. The longest
`retryAfter` determines `blocker`, the state of the check that refused, with its limit, key and cost. Input order
breaks ties. `peek` tests the same costs and reports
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
