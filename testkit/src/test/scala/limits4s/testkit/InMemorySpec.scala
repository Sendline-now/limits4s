package limits4s.testkit

import scala.util.{Failure, Try}
import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import limits4s.*
import limits4s.internal.InMemoryStoreImpl

import limits4s.Immediate.given

final class InMemorySpec extends AnyWordSpec, Matchers:
  "The in-memory store" should {
    "pass the store conformance table" in {
      val clock = ManualClock()
      new StoreConformance(Store.inMemory[Try](clock), clock).run.get shouldBe empty
    }

    "evict a million distinct expired keys after the clock moves" in {
      val clock = ManualClock()
      val store = new InMemoryStoreImpl[Try](clock, KeyEncoding.Plain)
      val limit = Limit.fixedWindow("visit", 1, 1.second)
      var n     = 0
      while n < 1000000 do
        store.evaluate("test", Vector(limit.forKey(n.toString)), consume = true).get: Unit
        n += 1
      store.size shouldBe 1000000
      clock.advance(1.second)
      store.size shouldBe 0
    }

    "drop only expired keys as deadlines cross branches and keys are overwritten or reset" in {
      val clock   = ManualClock()
      val store   = new InMemoryStoreImpl[Try](clock, KeyEncoding.Sha256)
      val limiter = Limiter(store)
      val checks  = Vector(1, 2, 3, 63, 64, 65, 4096, 1000000).map { n =>
        Limit.tokenBucket("bucket", 2, 1, n.millis).forKey(n.toString)
      }
      checks.foreach { c => limiter.attempt(c).get: Unit }
      limiter.reset(checks.head).get
      limiter.attempt(checks(1)).get: Unit
      clock.advance(3.millis)
      store.size shouldBe 6
      clock.advance(61.millis)
      store.size shouldBe 3
      clock.advance(1.day)
      store.size shouldBe 0
    }

    "choose the longest refusal and leave every other balance intact" in {
      val limiter = Limiter.inMemory[Try](ManualClock())
      val short   = Limit.fixedWindow("a", 1, 1.minute).forKey("k")
      val b       = Limit.fixedWindow("b", 1, 2.minutes).forKey("k")
      val c       = Limit.fixedWindow("c", 1, 1.minute).forKey("k")
      limiter.attempt(short, b).get shouldBe a[Decision.Allowed]
      limiter.attempt(short, b, c).get match
        case Decision.Refused(states, blocker, wait, reason) =>
          blocker shouldBe b.limit
          wait shouldBe 2.minutes
          reason shouldBe RefusalReason.OverLimit
          states.map(_.remaining) shouldBe Vector(Some(0), Some(0), Some(1))
        case other                                           => fail(other.toString)
      limiter.attempt(c).get shouldBe a[Decision.Allowed]
    }

    "take the checks as a collection, decide them together and allow an empty one without calling the store" in {
      val store   = new FaultyStore(Store.inMemory[Try](ManualClock()))
      val limiter = Limiter(store)
      val address = Limit.fixedWindow("address", 1, 1.minute).forKey("a")
      val caller  = Limit.fixedWindow("caller", 1, 1.minute).forKey("c")
      val nobody  = Option.empty[Check]
      limiter.attemptAll(address :: nobody.toList).get.states.map(_.remaining) shouldBe Vector(Some(0))
      limiter.peekAll(List(address, caller)).get shouldBe a[Decision.Refused]
      limiter.awaitAll(Duration.Zero)(Vector(address, caller)).get shouldBe a[Decision.Refused]
      limiter.attemptAll(List(caller)).get.states.map(_.remaining) shouldBe Vector(Some(0))
      limiter.attemptAll(List(caller, caller)).failed.get shouldBe a[IllegalArgumentException]
      store.fail(new IllegalStateException("offline"))
      limiter.attempt(address).get shouldBe Decision.Allowed(Vector(LimitState(address.limit, "a", None, None)), storeUnavailable = true)
      limiter.attemptAll(Nil).get shouldBe Decision.Allowed(Vector.empty, storeUnavailable = false)
      limiter.peekAll(nobody.toList).get shouldBe Decision.Allowed(Vector.empty, storeUnavailable = false)
      limiter.awaitAll(1.second)(Vector.empty).get shouldBe Decision.Allowed(Vector.empty, storeUnavailable = false)
      limiter.awaitAll((-1).second)(Nil).failed.get shouldBe a[IllegalArgumentException]
    }

    "reject duplicate checks before they can overwrite a debit and isolate prefixes" in {
      val store = Store.inMemory[Try](ManualClock())
      val check = Limit.fixedWindow("check", 1, 1.second).forKey("k")
      val one   = Limiter(store, LimiterConfig.default[Try].withKeyPrefix("a"))
      val two   = Limiter(store, LimiterConfig.default[Try].withKeyPrefix("b"))
      one.attempt(check, check).failed.get shouldBe a[IllegalArgumentException]
      one.attempt(check).get shouldBe a[Decision.Allowed]
      two.attempt(check).get shouldBe a[Decision.Allowed]
      one.attempt(check).get shouldBe a[Decision.Refused]
    }

    "emit one duration and decision per single check even when the observer throws or fails" in {
      val events  = scala.collection.mutable.ListBuffer.empty[LimiterEvent]
      val store   = FaultyStore(Store.inMemory[Try](ManualClock()))
      val limiter = Limiter(
        store,
        LimiterConfig
          .default[Try]
          .withObserver(LimiterObserver[Try] { event =>
            events += event
            event match
              case _: LimiterEvent.StoreDuration => throw IllegalStateException("observer")
              case _                             => Failure(IllegalStateException("observer"))
          })
      )
      val limit   = Limit.fixedWindow("one", 1, 1.minute)
      limiter.attempt(limit.forKey("k")).get shouldBe a[Decision.Allowed]
      limiter.attempt(limit.forKey("k")).get shouldBe a[Decision.Refused]
      val error   = IllegalStateException("store")
      store.fail(error)
      limiter.attempt(limit.forKey("k")).get shouldBe a[Decision.Allowed]
      limiter.attempt(limit.onStoreFailure(OnStoreFailure.Refuse).forKey("k")).get shouldBe a[Decision.Refused]
      limiter.reset(limit.forKey("k")) shouldBe Failure(error)
      events.count(_.isInstanceOf[LimiterEvent.StoreDuration]) shouldBe 5
      events.collect { case LimiterEvent.StoreError(op, Vector("one"), `error`) => op }.toList shouldBe List(Operation.Attempt, Operation.Attempt, Operation.Reset)
      events.collect { case event if !event.isInstanceOf[LimiterEvent.StoreDuration] && !event.isInstanceOf[LimiterEvent.StoreError] => event }.toList shouldBe List(
        LimiterEvent.Allowed(Operation.Attempt, "one"),
        LimiterEvent.Refused(Operation.Attempt, "one"),
        LimiterEvent.AllowedOnFailure(Operation.Attempt, "one"),
        LimiterEvent.RefusedOnFailure(Operation.Attempt, "one"),
      )
    }
  }
