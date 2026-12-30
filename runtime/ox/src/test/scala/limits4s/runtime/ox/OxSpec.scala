package limits4s.runtime.ox

import scala.util.Try
import scala.concurrent.{Future, Promise}

import ox.{forkCancellable, supervised}

import limits4s.Decision
import limits4s.testkit.RuntimeBehavior

import limits4s.runtime.ox.OxInstances.given

final class OxSpec extends RuntimeBehavior[Direct]:
  protected def execute[A](value: Direct[A]): Future[A] =
    val result = Promise[A]()
    Thread(() => result.complete(Try(supervised(value))): Unit).start()
    result.future

  protected def cancel(value: Direct[Decision], started: Direct[Unit]): Direct[Unit] =
    val fork = forkCancellable(value)
    started
    assert(fork.cancel().isLeft): Unit
