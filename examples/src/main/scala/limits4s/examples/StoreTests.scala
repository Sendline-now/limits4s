package limits4s.examples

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
