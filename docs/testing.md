# Testing

[Guides](README.md) · [Stores](stores.md) · [Contributing](../CONTRIBUTING.md)

## Control the clock and store

Add `"now.sendline" %% "limits4s-testkit" % "1.1.0" % Test` alongside the runtime module.
`ManualClock` starts at `2026-01-01T00:00:00Z` by default. Move it to a boundary without waiting.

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

`FaultyStore.fail` keeps failing until `recover`. Use `stall` to simulate a delayed timeout.
After three timeouts in a row the limiter [asks the store only once a second](stores.md#a-store-that-keeps-timing-out).
A test that needs every call to reach the store sets `withTimeoutPause(Duration.Zero)`.
The manual clock controls the counters. Runtime sleeps and monotonic time still belong to the runtime.

## Verify a store

Give `StoreConformance` a fresh store and the same manual clock used to construct the store.
For a script client, set `ScriptConfig.default.withClock(clock)`. Run `.run` and assert that the returned
list of failure descriptions is empty. The table checks charges, refusals, allowed previews,
weighted windows, refill and clock rollback. Also test resets and multi-key atomicity with your own client.

The integration suites exercise real servers separately. See [contributing](../CONTRIBUTING.md#tests)
for both Lettuce classpaths.
