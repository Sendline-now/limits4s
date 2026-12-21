package limits4s.runtime.zio

import scala.concurrent.Future

import zio.{Runtime, Task, Unsafe}

import limits4s.Decision
import limits4s.testkit.RuntimeBehavior

import limits4s.runtime.zio.ZioInstances.given

final class ZioSpec extends RuntimeBehavior[Task]:
  protected def execute[A](value: Task[A]): Future[A] =
    Unsafe.unsafe { unsafe ?=> Runtime.default.unsafe.runToFuture(value) }

  protected def cancel(value: Task[Decision], started: Task[Unit]): Task[Unit] =
    value.fork.flatMap(fiber => started *> fiber.interrupt.flatMap(exit => zio.ZIO.attempt(assert(exit.isInterrupted): Unit)))
