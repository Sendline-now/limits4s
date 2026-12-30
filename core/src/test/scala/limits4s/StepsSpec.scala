package limits4s

import java.time.Instant

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import limits4s.internal.Steps

final class StepsSpec extends AnyWordSpec, Matchers:
  "A limit" should {
    "reject unsafe names and invalid parameters at construction" in {
      val valid   = Limit.tokenBucket("a.b_C-5", 3, 2, 1.millis)
      val invalid = List[(String, () => Any)](
        "name"     -> (() => Limit.fixedWindow("", 1, 1.second)),
        "name"     -> (() => Limit.fixedWindow("a:b", 1, 1.second)),
        "name"     -> (() => Limit.fixedWindow("a\r\nb", 1, 1.second)),
        "capacity" -> (() => Limit.tokenBucket("t", 0, 1, 1.second)),
        "refill"   -> (() => Limit.tokenBucket("t", 1, -1, 1.second)),
        "per"      -> (() => Limit.tokenBucket("t", 3, 1, 100000.days)),
        "per"      -> (() => Limit.fixedWindow("f", 1, 999.micros)),
        "per"      -> (() => Limit.fixedWindow("f", 1, 1500.micros)),
        "per"      -> (() => Limit.tokenBucket("t", 1, 1, 1.second / 3)),
        "max"      -> (() => Limit.slidingWindow("s", -1, 1.second)),
        "max"      -> (() => Limit.fixedWindow("f", 0, 1.second)),
        "max"      -> (() => Limit.firstHitWindow("h", 0, 1.second)),
        "per"      -> (() => Limit.firstHitWindow("h", 1, 999.micros)),
        "cost"     -> (() => valid.forKey("k", 0)),
        "cost"     -> (() => valid.forKey("k", -1)),
        "cost"     -> (() => valid.forKey("k", 4)),
      )
      invalid.foreach { (parameter, build) =>
        val error = intercept[IllegalArgumentException](build())
        error.getMessage should include(parameter)
      }
      valid.forKey("k", 3).cost shouldBe 3
    }
  }

  "Every step function" should {
    "refuse one millisecond before the first possible retry and admit at the reported time" in {
      val limits = List(
        Limit.fixedWindow("fixed", 7, 37.millis),
        Limit.slidingWindow("sliding", 7, 37.millis),
        Limit.tokenBucket("tokens", 7, 3, 37.millis),
        Limit.firstHitWindow("first", 7, 37.millis)
      )
      for
        limit   <- limits
        initial <- 1 to 7
        elapsed <- 0 to 80
        cost    <- 1 to 7
      do
        val state  = Some(Steps(None, 10, limit.forKey("key", initial)).next)
        val check  = limit.forKey("key", cost)
        val now    = 10L + elapsed
        val before = Steps(state, now, check).before
        before.remaining should (be >= 0 and be <= 7)
        if before.remaining < cost
        then
          val first = now + before.retryAfter.toMillis
          first should be > now
          Steps(state, first - 1, check).before.retryAfter shouldBe 1.millis
          Steps(state, first, check).before.retryAfter shouldBe Duration.Zero
        else before.retryAfter shouldBe Duration.Zero
    }

    "handle maximum costs and long periods without overflowing products" in {
      val n      = Int.MaxValue
      val window = Limit.slidingWindow("large", n, 50000.days)
      val check  = window.forKey("k", n)
      val state  = Steps(None, 0, check).next
      Steps(Some(state), 50000.days.toMillis, check).before shouldBe Store.Result(0, 50000.days, 50000.days)
      Steps(Some(state), 100000.days.toMillis - 1, check).before.retryAfter shouldBe 1.millis
      Steps.millis(Instant.MIN) shouldBe 0L
      Steps.millis(Instant.MAX) should be > 0L
    }

    "keep fractional refill credit across a successful request" in {
      val check  = Limit.tokenBucket("tokens", 1, 3, 10.millis).forKey("k")
      val state  = Steps(None, 0, check).next
      Steps(Some(state), 3, check).before.retryAfter shouldBe 1.millis
      Steps(Some(state), 4, check).after.resetAfter shouldBe 4.millis
      val larger = Limit.tokenBucket("two", 2, 3, 10.millis)
      val empty  = Steps(None, 0, larger.forKey("k", 2)).next
      Steps(Some(empty), 4, larger.forKey("k")).after.resetAfter shouldBe 6.millis
    }

    "make a caller who spent five units at once wait as long as the guide says" in {
      val fixed                                       = Limit.fixedWindow("fixed", 5, 1.hour)
      val sliding                                     = Limit.slidingWindow("sliding", 5, 1.hour)
      val tokens                                      = Limit.tokenBucket("tokens", 5, 5, 1.hour)
      val first                                       = Limit.firstHitWindow("first", 5, 1.hour)
      def wait(limit: Limit, spentAt: FiniteDuration) =
        val now = spentAt.toMillis
        Steps(Some(Steps(None, now, limit.forKey("k", 5)).next), now, limit.forKey("k")).before.retryAfter
      List(first, fixed, sliding, tokens).map(wait(_, Duration.Zero)) shouldBe List(60.minutes, 60.minutes, 72.minutes, 12.minutes)
      List(first, fixed, sliding, tokens).map(wait(_, 59.minutes)) shouldBe List(60.minutes, 1.minute, 13.minutes, 12.minutes)
    }

    "keep what was spent when only the quota changes, in either direction" in {
      val families = List[Int => Limit](
        Limit.fixedWindow("f", _, 1.day),
        Limit.slidingWindow("s", _, 1.day),
        Limit.firstHitWindow("h", _, 1.day),
        Limit.tokenBucket("t", _, 1, 1.day),
      )
      families.foreach { limit =>
        val five              = Some(Steps(None, 0, limit(5).forKey("k", 4)).next)
        def after(quota: Int) = Steps(five, 0, limit(quota).forKey("k")).before
        List(10, 5, 4, 2).map(after(_).remaining) shouldBe List(6, 1, 0, 0)
        val short             = after(2)
        short.retryAfter should be > Duration.Zero
        short.retryAfter should be <= short.resetAfter
        Steps(five, short.retryAfter.toMillis - 1, limit(2).forKey("k")).before.retryAfter shouldBe 1.millis
        Steps(five, short.retryAfter.toMillis, limit(2).forKey("k")).before.remaining should be >= 1
      }
    }
  }
