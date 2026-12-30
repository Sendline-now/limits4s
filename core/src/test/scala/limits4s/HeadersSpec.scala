package limits4s

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

final class HeadersSpec extends AnyWordSpec, Matchers:
  private val hourly = Limit.fixedWindow("hour", 1000, 1.hour)
  private val daily  = Limit.fixedWindow("day", 5000, 1.day)
  private val states = Vector(LimitState(hourly, "secret", 1, Some(900), Some(1.hour)), LimitState(daily, "secret", 1, Some(100), Some(10.hours)))

  "The header fields" should {
    "expose the closest quota and list the policies without exposing partition keys" in {
      val allowed = Decision.Allowed(states, false)
      RateLimitHeaders.of(allowed).toMap shouldBe Map("RateLimit-Limit" -> "5000", "RateLimit-Remaining" -> "100", "RateLimit-Reset" -> "36000")
      RateLimitHeaders.of(allowed, HeaderStyle.Structured).toMap shouldBe Map(
        "RateLimit"        -> """"day";a=100;w=36000""",
        "RateLimit-Policy" -> """"day";q=5000;w=86400, "hour";q=1000;w=3600""",
      )
    }

    "round the retry up in both styles and report the actual blocker" in {
      val blocker = states.head.copy(remaining = Some(0))
      val refused = Decision.Refused(states.updated(0, blocker), blocker, 1001.millis, RefusalReason.OverLimit)
      HeaderStyle.values.foreach(style => RateLimitHeaders.of(refused, style).toMap.apply("Retry-After") shouldBe "2")
      RateLimitHeaders.of(refused, HeaderStyle.Structured).toMap.apply("RateLimit") shouldBe """"hour";a=0;w=2"""
    }

    "avoid repeating case-insensitive policy names" in {
      val other    = Limit.fixedWindow("DAY", 1, 1.second)
      val decision = Decision.Allowed(states :+ LimitState(other, "another", 1, Some(0), Some(1.millis)), false)
      RateLimitHeaders.of(decision, HeaderStyle.Structured).toMap.apply("RateLimit-Policy") shouldBe """"DAY";q=1;w=1, "hour";q=1000;w=3600"""
    }

    "keep the caller's key out of the printed form of a state and of a decision" in {
      val refused = Decision.Refused(states, states.head, 1.second, RefusalReason.OverLimit)
      states.head.key shouldBe "secret"
      states.head.toString should include("hour")
      List(states.head.toString, Decision.Allowed(states, false).toString, refused.toString).foreach(_ should not include "secret")
    }

    "omit unknown counters when the store is down" in {
      val unknown = Vector(LimitState(hourly, "key", 1, None, None))
      RateLimitHeaders.of(Decision.Allowed(unknown, true)) shouldBe empty
      RateLimitHeaders.of(Decision.Refused(unknown, unknown.head, 1.millis, RefusalReason.StoreUnavailable)) shouldBe List("Retry-After" -> "1")
    }
  }
