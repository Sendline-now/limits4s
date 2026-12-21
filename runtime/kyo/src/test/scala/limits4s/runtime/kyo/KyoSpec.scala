package limits4s.runtime.kyo

import scala.concurrent.Future
import scala.concurrent.duration.*

import kyo.{AllowUnsafe, Duration, Fiber, KyoApp, Sync}

import limits4s.Decision
import limits4s.testkit.RuntimeBehavior

import limits4s.runtime.kyo.KyoInstances.given

final class KyoSpec extends RuntimeBehavior[KIO]:
  private given unsafe: AllowUnsafe = AllowUnsafe.embrace.danger

  protected def execute[A](value: KIO[A]): Future[A] =
    Future(Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(10.seconds))(value)))

  protected def cancel(value: KIO[Decision], started: KIO[Unit]): KIO[Unit] =
    Fiber.initUnscoped[Throwable, Decision, Any, Any](value).map { fiber =>
      started.map(_ => fiber.interruptAwait.unit)
    }
