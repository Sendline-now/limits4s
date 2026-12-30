package limits4s.it

import scala.concurrent.duration.*

import ox.supervised
import cats.effect.IO
import org.scalatest.Assertion
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import testkit4s.testcontainers.ValkeyContainer
import cats.effect.testing.scalatest.AsyncIOSpec
import kyo.{AllowUnsafe, Duration, KyoApp, Sync}
import testkit4s.framework.scalatest.ServiceSuite

import limits4s.*
import limits4s.runtime.kyo.KIO
import limits4s.runtime.ox.Direct
import limits4s.lettuce.{LettuceConfig, LettuceStore}
import limits4s.testkit.{ManualClock, StoreConformance}

import limits4s.runtime.ox.OxInstances.given
import limits4s.runtime.zio.ZioInstances.given
import limits4s.runtime.kyo.KyoInstances.given
import limits4s.runtime.rapid.RapidInstances.given

final class RuntimeStoreSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, ServiceSuite:
  private val server                = service(ValkeyContainer.default)
  private given unsafe: AllowUnsafe = AllowUnsafe.embrace.danger

  private def verify[F[*]: Effect](prefix: String)(run: [A] => F[A] => IO[A]): IO[Assertion] =
    Servers.connect(server()).use { conn =>
      val clock   = ManualClock()
      val store   = LettuceStore[F](conn.async(), LettuceConfig.default.withClock(clock).withTimeout(5.seconds))
      val limiter = Limiter(store, LimiterConfig.default[F].withKeyPrefix(prefix))
      val check   = Limit.fixedWindow("concurrent", 25, 1.minute).forKey("k")
      for
        failures <- run(new StoreConformance(store, clock).run)
        replies  <- IO.parSequenceN(16)(List.fill(125)(run(limiter.attempt(check))))
      yield
        failures shouldBe empty
        replies.collect { case Decision.Allowed(states, false) => states.head.remaining.get }.sorted shouldBe (0 until 25).toList
        replies.count {
          case Decision.Refused(_, _, _, RefusalReason.OverLimit) => true
          case _                                                  => false
        } shouldBe 100
    }

  "Lettuce on Valkey" should {
    "pass the contract and enforce a shared quota under ZIO" in verify[zio.Task]("zio")([A] => (task: zio.Task[A]) => Servers.run(task))
    "pass the contract and enforce a shared quota under rapid" in verify[rapid.Task]("rapid")([A] => (task: rapid.Task[A]) => IO.fromFuture(IO(task.toFuture)))
    "pass the contract and enforce a shared quota under ox" in verify[Direct]("ox")([A] => (task: Direct[A]) => IO.blocking(supervised(task)))
    "pass the contract and enforce a shared quota under Kyo" in {
      verify[KIO]("kyo")([A] => (task: KIO[A]) => IO.blocking(Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(10.seconds))(task))))
    }
  }
