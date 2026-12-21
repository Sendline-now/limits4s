package limits4s.runtime.rapid

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

import rapid.Task

import limits4s.{Effect, FutureFailure}

object RapidInstances:
  given rapidEffect: Effect[Task] = new Effect[Task]:
    def pure[A](a: A): Task[A]                                             = Task.pure(a)
    def delay[A](a: => A): Task[A]                                         = Task(a)
    def map[A, B](fa: Task[A])(f: A => B): Task[B]                         = fa.map(f)
    def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B]               = fa.flatMap(f)
    def raiseError[A](error: Throwable): Task[A]                           = Task.error(error)
    def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A]  = fa.handleError {
      case interrupted: InterruptedException => Task.error(interrupted)
      case error                             => f(error)
    }
    def suspend[A](fa: => Task[A]): Task[A]                                = Task.defer(fa)
    def sleep(duration: FiniteDuration): Task[Unit]                        = Task.sleep(duration)
    def fromCompletableFuture[A](future: => CompletableFuture[A]): Task[A] = Task.defer {
      val result = Task.completable[A]
      future.whenComplete { (value, error) =>
        Option(error) match
          case Some(cause) => result.failure(FutureFailure.cause(cause))
          case None        => result.success(value)
      }: Unit
      result
    }
