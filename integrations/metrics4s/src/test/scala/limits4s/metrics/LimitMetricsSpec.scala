package limits4s.metrics

import scala.concurrent.duration.*

import cats.effect.IO
import metrics4s.Metrics
import metrics4s.testkit.MetricsTestkit
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec

import limits4s.*
import limits4s.testkit.{FaultyStore, ManualClock}

import metrics4s.runtime.cats.CatsInstances.given

final class LimitMetricsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private val limit = Limit.fixedWindow("events", 1, 1.minute)
  private val check = limit.forKey("private-key")

  "LimitMetrics" should {
    "keep previews, charges and resets separate, gather limits it was not given under one label and never export a key or an error message" in {
      val kit                                                      = MetricsTestkit()
      given Metrics[IO]                                            = kit.metrics[IO]
      val closed                                                   = Limit.fixedWindow("auth", 1, 1.minute).onStoreFailure(OnStoreFailure.Refuse)
      val store                                                    = new FaultyStore(Store.inMemory[IO](ManualClock()))
      val defs                                                     = LimitMetricDefinitions(List(limit, closed))
      def count(name: String, op: Operation, result: LimitOutcome) =
        kit.value(defs.decisions, (limit = name, operation = op, outcome = result)).getOrElse(0.0)
      def errors(name: String, op: Operation)                      =
        kit.value(defs.errors, (limit = name, operation = op)).getOrElse(0.0)
      def calls(op: Operation)                                     = kit.histogram(defs.duration, (operation = op)).map(_.count)

      for
        observer <- LimitMetrics[IO](limit, closed)
        limiter   = Limiter(store, LimiterConfig.default[IO].withObserver(observer))
        _        <- limiter.peek(check)
        _        <- limiter.attempt(check)
        _        <- limiter.attempt(check)
        _        <- limiter.reset(check)
        _        <- IO(store.fail(new RuntimeException("private-error")))
        _        <- limiter.attempt(check)
        _        <- limiter.peek(check, closed.forKey("another-key"))
        _        <- limiter.reset(check).attempt
        _        <- observer.onEvent(LimiterEvent.Allowed(Operation.Attempt, "forgotten"))
        _        <- observer.onEvent(LimiterEvent.StoreError(Operation.Peek, Vector("forgotten", "overlooked"), new RuntimeException("private-error")))
      yield
        count("events", Operation.Peek, LimitOutcome.Allowed) shouldBe 1.0
        count("events", Operation.Attempt, LimitOutcome.Allowed) shouldBe 1.0
        count("events", Operation.Attempt, LimitOutcome.Refused) shouldBe 1.0
        count("events", Operation.Attempt, LimitOutcome.AllowedOnFailure) shouldBe 1.0
        count("auth", Operation.Peek, LimitOutcome.RefusedOnFailure) shouldBe 1.0
        count("events", Operation.Peek, LimitOutcome.RefusedOnFailure) shouldBe 0.0
        errors("events", Operation.Attempt) shouldBe 1.0
        errors("events", Operation.Reset) shouldBe 1.0
        errors("events", Operation.Peek) shouldBe 1.0
        errors("auth", Operation.Peek) shouldBe 1.0
        errors("auth", Operation.Attempt) shouldBe 0.0
        calls(Operation.Attempt) shouldBe Some(3L)
        calls(Operation.Peek) shouldBe Some(2L)
        calls(Operation.Reset) shouldBe Some(2L)
        val series    = kit.text.linesIterator.toList
        val decisions = series.filter(_.startsWith("limits_decisions"))
        decisions.exists(_.contains("operation=\"peek\"")) shouldBe true
        decisions.exists(_.contains("operation=\"reset\"")) shouldBe false
        series.exists(line => line.startsWith("limits_store_errors") && line.contains("operation=\"reset\"")) shouldBe true
        kit.text should not include "private-key"
        kit.text should not include "another-key"
        count("unregistered", Operation.Attempt, LimitOutcome.Allowed) shouldBe 1.0
        errors("unregistered", Operation.Peek) shouldBe 1.0
        kit.text should not include "forgotten"
        kit.text should not include "overlooked"
        kit.text should not include "private-error"
        series.filter(_.startsWith("# TYPE")).map(_.split(' ')(2).stripSuffix("_total")) should contain theSameElementsAs defs.all.map(_.name.value)
    }

    "take the limits as a collection, repeated names and an empty one included" in {
      val named                                         = List(limit, Limit.fixedWindow("auth", 1, 1.minute), Limit.tokenBucket("events", 5, 5, 1.minute))
      def seriesOf(limits: Iterable[Limit]): IO[String] =
        val kit           = MetricsTestkit()
        given Metrics[IO] = kit.metrics[IO]
        LimitMetrics.all[IO](limits).flatMap { observer =>
          val limiter = Limiter(Store.inMemory[IO](ManualClock()), LimiterConfig.default[IO].withObserver(observer))
          limiter.attempt(check).map(_ => kit.text)
        }
      for
        some <- seriesOf(named)
        none <- seriesOf(Set.empty)
      yield
        some should include("""limit="events"""")
        some should include("""limit="auth"""")
        none should include("""limit="unregistered"""")
        none should not include """limit="events""""
    }

    "keep the decision and the debit when the observer throws or returns a failed effect" in {
      val observer = LimiterObserver[IO] {
        case _: LimiterEvent.StoreDuration => throw new IllegalStateException("thrown")
        case _                             => IO.raiseError(new IllegalStateException("failed"))
      }
      val limiter  = Limiter(Store.inMemory[IO](ManualClock()), LimiterConfig.default[IO].withObserver(observer))
      for
        allowed <- limiter.attempt(check)
        refused <- limiter.attempt(check)
      yield
        allowed.states.head.remaining shouldBe Some(0)
        refused shouldBe a[Decision.Refused]
        refused.states.head.remaining shouldBe Some(0)
    }
  }
