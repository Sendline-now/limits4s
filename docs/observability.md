# Observability

[Guides](README.md) · [Testing](testing.md)

## Register metrics

Add `limits4s-metrics4s` and supply your application's `Metrics[F]`. Register once with the limits you use.
Attach the resulting observer when creating the limiter. When the limits are already in a collection,
pass it to `LimitMetrics.all`.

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

| Definition | Labels | Recorded value |
| --- | --- | --- |
| `limits_decisions` | `limit`, `operation`, `outcome` | One decision for a named limit |
| `limits_store_errors` | `limit`, `operation` | One error for each affected name |
| `limits_store_duration_seconds` | `operation` | One duration per store call, including failures |

While a limiter [leaves its store alone](stores.md#a-store-that-keeps-timing-out), the store is not called, so there is no
error and no duration to record. The decisions are still counted, as `allowed_on_failure` or `refused_on_failure`. Build
an alert for an outage on these outcomes, not on the rate of `limits_store_errors`.

The names of the limits you pass become the values of the `limit` label. A limit that was not passed is
counted under `limit="unregistered"` by both counters, whatever its name. A series with that value means
a limit is missing from the registration. Duration covers
the entire store operation even when several checks share it. The adapter never uses keys or error text
as labels.

Operations are `attempt`, `peek` and `reset`. A reset is not a decision, so `limits_decisions` has only the
first two. Filter for `operation="attempt"` and `outcome="allowed"`
to count confirmed charges. A preview only moves the `peek` series. `await` can produce multiple attempts.
An allowance produces an event per distinct name. A refusal only counts the blocker.
The other outcomes are `refused`, `allowed_on_failure` and `refused_on_failure`.

`LimitMetricDefinitions(limits)` gives the three definitions, `decisions`, `errors` and `duration`, and all of them as a
list in `all`. Use them for a table of metrics, for alerts or for panels of your own.

## Put them on a dashboard

`limits4s-metrics4s-grafana` has the panels for `metrics4s-grafana`: which limits refuse, how much each one allows, what
was decided without the store, store failures and the time a call takes. Add the rows to the dashboard of your service:

```scala
import metrics4s.grafana.{Dashboard, ServiceFilter}

import limits4s.grafana.LimitDashboard

object ServiceDashboard:
  val dashboard: Dashboard =
    Dashboard("shop-api", "Shop API", "shop", ServiceFilter.regex("shop-api.*"))(LimitDashboard.rows*)
```

`LimitDashboard.dashboard` is a complete dashboard with the same rows and three totals at the top. Previews
are left out of the allowed and refused panels.

## Use a custom observer

`LimiterObserver.apply` accepts a function from `LimiterEvent` to `F[Unit]`. Each event identifies the operation.
`StoreError` includes a throwable and the affected names. Treat exceptions as sensitive.
A reset produces duration and, on failure, an error. It produces no decision.
The default configuration has no observer. An observer runs inline, so keep its work short.
A thrown exception or failed observer effect leaves the decision unchanged.
