package limits4s.runtime.rapid

import scala.concurrent.Future

import rapid.Task

import limits4s.Decision
import limits4s.testkit.RuntimeBehavior

import limits4s.runtime.rapid.RapidInstances.given

final class RapidSpec extends RuntimeBehavior[Task]:
  protected def execute[A](value: Task[A]): Future[A] = value.toFuture

  protected def cancel(value: Task[Decision], started: Task[Unit]): Task[Unit] =
    value.start.flatMap { fiber =>
      started.flatMap(_ => fiber.cancel).flatMap(_ => fiber.join.attempt.map(result => assert(result.isFailure): Unit))
    }
