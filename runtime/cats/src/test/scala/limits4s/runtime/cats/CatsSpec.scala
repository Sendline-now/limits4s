package limits4s.runtime.cats

import scala.concurrent.Future
import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import limits4s.Decision
import limits4s.testkit.RuntimeBehavior

import limits4s.runtime.cats.CatsInstances.given

final class CatsSpec extends RuntimeBehavior[IO]:
  protected def execute[A](value: IO[A]): Future[A] = value.unsafeToFuture()

  protected def cancel(value: IO[Decision], started: IO[Unit]): IO[Unit] =
    value.start.flatMap(fiber => started *> fiber.cancel *> fiber.join.flatMap(outcome => IO(assert(outcome.isCanceled): Unit)))

  "Concurrent callers" should {
    "consume exactly the available permits across many fibers" in {
      val limiter = limits4s.Limiter.inMemory[IO](limits4s.testkit.ManualClock())
      val check   = limits4s.Limit.fixedWindow("hot", 100, 1.minute).forKey("k")
      execute(IO.parSequenceN(64)(List.fill(1000)(limiter.attempt(check)))).map { results =>
        results.count(_.isInstanceOf[Decision.Allowed]) shouldBe 100
        results.count {
          case Decision.Refused(_, _, _, limits4s.RefusalReason.OverLimit) => true
          case _                                                           => false
        } shouldBe 900
      }
    }
  }
